use super::materialize::unique_child_with_instance;
use super::{
    CursorFrame, CursorRetryAction, CursorState, EngineV2Error, InstanceId, NodeTemplate, Program,
    SpawnFrameState,
};

impl CursorState {
    pub(crate) fn retry_current_operation(
        &mut self,
        program: &Program,
        instance: InstanceId,
        max_attempts: u32,
    ) -> Result<CursorRetryAction, EngineV2Error> {
        let before = self.clone();
        match self.retry_current_operation_inner(program, instance, max_attempts) {
            Ok(Some(action)) => Ok(action),
            Ok(None) => {
                *self = before;
                Err(not_active(instance))
            }
            Err(error) => {
                *self = before;
                Err(error)
            }
        }
    }

    pub(crate) fn retry_segment(
        &mut self,
        program: &Program,
        instance: InstanceId,
    ) -> Result<CursorRetryAction, EngineV2Error> {
        let before = self.clone();
        match self.retry_segment_inner(program, instance) {
            Ok(Some(action)) => Ok(action),
            Ok(None) => {
                *self = before;
                Err(EngineV2Error::ModelValidation(format!(
                    "instance {} has no enclosing retry segment",
                    instance.0
                )))
            }
            Err(error) => {
                *self = before;
                Err(error)
            }
        }
    }

    pub(crate) fn retry_job(
        &mut self,
        program: &Program,
        max_attempts: u32,
    ) -> Result<CursorRetryAction, EngineV2Error> {
        let before = self.clone();
        match self.retry_job_inner(program, max_attempts) {
            Ok(action) => Ok(action),
            Err(error) => {
                *self = before;
                Err(error)
            }
        }
    }

    fn retry_current_operation_inner(
        &mut self,
        program: &Program,
        instance: InstanceId,
        max_attempts: u32,
    ) -> Result<Option<CursorRetryAction>, EngineV2Error> {
        if !self.contains_active_instance(instance) {
            return Ok(None);
        }
        if let Some(action) =
            self.retry_matching_child(program, instance, |child, program, instance| {
                child.retry_current_operation_inner(program, instance, max_attempts)
            })?
        {
            return Ok(Some(action));
        }

        let Some(CursorFrame::Leaf {
            template,
            instance: active,
        }) = self.frames.last().cloned()
        else {
            return Err(retry_invariant(
                "active operation is not represented by a scalar cursor leaf",
            ));
        };
        if active != instance {
            return Err(not_active(instance));
        }
        program.template(template)?;
        let attempt = checked_next_attempt(self.retry_attempt().unwrap_or(0), max_attempts)?;
        self.frames.pop();
        if matches!(
            self.frames.last(),
            Some(CursorFrame::Retry {
                template: retry_template,
                body,
                ..
            }) if *retry_template == template && *body == template
        ) {
            self.frames.pop();
        }
        self.frames.push(CursorFrame::Retry {
            template,
            body: template,
            attempt,
            max_attempts,
        });
        self.frames.push(CursorFrame::Node { template });
        self.completed = false;
        Ok(Some(CursorRetryAction {
            cancelled: vec![instance],
            attempt,
        }))
    }

    fn retry_segment_inner(
        &mut self,
        program: &Program,
        instance: InstanceId,
    ) -> Result<Option<CursorRetryAction>, EngineV2Error> {
        if !self.contains_active_instance(instance) {
            return Ok(None);
        }
        if let Some(action) =
            self.retry_matching_child(program, instance, CursorState::retry_segment_inner)?
        {
            return Ok(Some(action));
        }

        let retry_index =
            self.frames
                .iter()
                .enumerate()
                .rev()
                .find_map(|(index, frame)| match frame {
                    CursorFrame::Retry {
                        template,
                        body,
                        max_attempts,
                        ..
                    } if matches!(
                        program.template(*template),
                        Ok(NodeTemplate::Retry(retry))
                            if retry.body == *body && retry.max_attempts == *max_attempts
                    ) =>
                    {
                        Some(index)
                    }
                    _ => None,
                });
        let Some(retry_index) = retry_index else {
            return Ok(None);
        };
        let (template, body, max_attempts) = match self.frames[retry_index] {
            CursorFrame::Retry {
                template,
                body,
                max_attempts,
                ..
            } => (template, body, max_attempts),
            _ => unreachable!("retry index was selected from retry frames"),
        };
        let attempt =
            checked_next_attempt(self.highest_retry_attempt().unwrap_or(0), max_attempts)?;
        let cancelled = self.active_instance_ids()?;
        self.frames.truncate(retry_index);
        self.frames.push(CursorFrame::Retry {
            template,
            body,
            attempt,
            max_attempts,
        });
        self.frames.push(CursorFrame::Node { template: body });
        self.completed = false;
        Ok(Some(CursorRetryAction { cancelled, attempt }))
    }

    fn retry_job_inner(
        &mut self,
        program: &Program,
        max_attempts: u32,
    ) -> Result<CursorRetryAction, EngineV2Error> {
        let cancelled = self.active_instance_ids()?;
        if cancelled.is_empty() {
            return Err(EngineV2Error::ModelValidation(
                "cannot retry a job with no live scalar instances".to_string(),
            ));
        }
        let attempt =
            checked_next_attempt(self.highest_retry_attempt().unwrap_or(0), max_attempts)?;
        let (template, body, limit) = match program.template(self.root)? {
            NodeTemplate::Retry(retry) => {
                (self.root, retry.body, retry.max_attempts.min(max_attempts))
            }
            _ => (self.root, self.root, max_attempts),
        };
        if attempt >= limit {
            return Err(retry_exhausted(attempt, limit));
        }
        self.frames.clear();
        self.frames.push(CursorFrame::Retry {
            template,
            body,
            attempt,
            max_attempts: limit,
        });
        self.frames.push(CursorFrame::Node { template: body });
        self.completed = false;
        Ok(CursorRetryAction { cancelled, attempt })
    }

    fn retry_matching_child<F>(
        &mut self,
        program: &Program,
        instance: InstanceId,
        retry: F,
    ) -> Result<Option<CursorRetryAction>, EngineV2Error>
    where
        F: FnOnce(
            &mut CursorState,
            &Program,
            InstanceId,
        ) -> Result<Option<CursorRetryAction>, EngineV2Error>,
    {
        let index = match self.frames.last() {
            Some(CursorFrame::Fork { children, .. }) => {
                unique_child_with_instance(children, instance, "fork retry")?
            }
            Some(CursorFrame::Window { children, .. }) => {
                unique_child_with_instance(children, instance, "window retry")?
            }
            Some(CursorFrame::Spawn {
                state: SpawnFrameState::CuttingFragments { children, .. },
                ..
            }) => unique_child_with_instance(children, instance, "spawn retry")?,
            _ => None,
        };
        let Some(index) = index else {
            return Ok(None);
        };
        let child = match self.frames.last_mut() {
            Some(CursorFrame::Fork { children, .. })
            | Some(CursorFrame::Window { children, .. }) => &mut children[index],
            Some(CursorFrame::Spawn {
                state: SpawnFrameState::CuttingFragments { children, .. },
                ..
            }) => &mut children[index],
            _ => unreachable!("retry child index requires a child-owning frame"),
        };
        retry(child, program, instance)
    }

    fn active_instance_ids(&self) -> Result<Vec<InstanceId>, EngineV2Error> {
        let mut instances = Vec::new();
        self.append_active_instance_ids(&mut instances)?;
        Ok(instances)
    }

    fn append_active_instance_ids(
        &self,
        instances: &mut Vec<InstanceId>,
    ) -> Result<(), EngineV2Error> {
        match self.frames.last() {
            Some(CursorFrame::Leaf { instance, .. }) => instances.push(*instance),
            Some(CursorFrame::Fork { children, .. })
            | Some(CursorFrame::Window { children, .. }) => {
                for child in children {
                    child.append_active_instance_ids(instances)?;
                }
            }
            Some(CursorFrame::Spawn {
                state: SpawnFrameState::CuttingFragments { children, .. },
                ..
            }) => {
                for child in children {
                    child.append_active_instance_ids(instances)?;
                }
            }
            Some(CursorFrame::Spawn {
                state:
                    SpawnFrameState::CompactFamily {
                        authority: Some(_), ..
                    },
                ..
            }) => {
                return Err(retry_invariant(
                    "retry requires structural-family deoptimization before cursor reset",
                ));
            }
            _ => {}
        }
        Ok(())
    }

    fn highest_retry_attempt(&self) -> Option<u32> {
        let mut highest = self.retry_attempt();
        let children = match self.frames.last() {
            Some(CursorFrame::Fork { children, .. })
            | Some(CursorFrame::Window { children, .. }) => Some(children.as_slice()),
            Some(CursorFrame::Spawn {
                state: SpawnFrameState::CuttingFragments { children, .. },
                ..
            }) => Some(children.as_slice()),
            _ => None,
        };
        if let Some(children) = children {
            for child in children {
                highest = highest.max(child.highest_retry_attempt());
            }
        }
        highest
    }
}

fn checked_next_attempt(current: u32, max_attempts: u32) -> Result<u32, EngineV2Error> {
    let next = current
        .checked_add(1)
        .ok_or(EngineV2Error::IdentityOverflow("retry attempt"))?;
    if next >= max_attempts {
        return Err(retry_exhausted(next, max_attempts));
    }
    Ok(next)
}

fn retry_exhausted(attempt: u32, max_attempts: u32) -> EngineV2Error {
    EngineV2Error::ModelValidation(format!(
        "retry attempt {attempt} exhausts the configured {max_attempts}-attempt budget"
    ))
}

fn not_active(instance: InstanceId) -> EngineV2Error {
    EngineV2Error::ModelValidation(format!(
        "instance {} is not an active scalar cursor leaf",
        instance.0
    ))
}

fn retry_invariant(message: &'static str) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "retry",
        message: message.to_string(),
    }
}
