use super::{
    ControlCoordinate, CursorFrame, CursorState, EngineV2Error, ExecutionPath, InstanceIdAllocator,
    JobId, MaterializationAction, MaterializationBlock, MaterializationMode, NodeTemplate, Program,
    SpawnFrameState, StructuralFallbackReason, TemplateId,
};

impl CursorState {
    pub(super) fn materialize_fork<A: InstanceIdAllocator>(
        &mut self,
        program: &Program,
        job: JobId,
        ids: &mut A,
        mode: MaterializationMode,
        action: &mut MaterializationAction,
    ) -> Result<(), EngineV2Error> {
        self.initialize_fork_children(program)?;
        let chunk_start = action.chunks.len();
        let mut aggregate_blocked = None;

        loop {
            let (template, finished) = match self.frames.last() {
                Some(CursorFrame::Fork {
                    template, children, ..
                }) => (*template, children.iter().all(CursorState::is_complete)),
                _ => {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "materialization",
                        message: "fork materializer has no fork frame".to_string(),
                    })
                }
            };
            if finished {
                self.frames.pop();
                self.advance_completed_path()?;
                action.blocked = None;
                self.materialize_ready_composed_into(program, job, ids, mode, action)?;
                if let Some(blocked) = action.blocked.take() {
                    aggregate_blocked = Some(blocked);
                }
                action.blocked = aggregate_blocked;
                return Ok(());
            }

            let Some(CursorFrame::Fork { children, .. }) = self.frames.last_mut() else {
                unreachable!("fork frame was checked")
            };
            let mut completed_during_materialization = false;
            let mut deferred_structural_block = None;
            for child in children.iter_mut() {
                let was_complete = child.is_complete();
                action.blocked = None;
                child.materialize_ready_composed_into(program, job, ids, mode, action)?;
                match action.blocked.take() {
                    Some(MaterializationBlock::ActiveInstance(_)) => {}
                    Some(block @ MaterializationBlock::Structural(_)) => {
                        deferred_structural_block.get_or_insert(block);
                    }
                    None => {}
                    Some(other) => {
                        aggregate_blocked = Some(other);
                        break;
                    }
                }
                completed_during_materialization |= !was_complete && child.is_complete();
            }

            if completed_during_materialization {
                continue;
            }
            if action.chunks.len() > chunk_start || aggregate_blocked.is_some() {
                action.blocked = aggregate_blocked;
                return Ok(());
            }
            if let Some(block) = deferred_structural_block {
                action.blocked = Some(block);
                return Ok(());
            }
            action.blocked = Some(MaterializationBlock::Structural(template));
            return Ok(());
        }
    }

    fn initialize_fork_children(&mut self, program: &Program) -> Result<(), EngineV2Error> {
        let (fork, path_root, path_base, rejection) = self.fork_child_prefix_base()?;
        let Some(CursorFrame::Fork {
            join,
            child_templates,
            initialized,
            children,
            ..
        }) = self.frames.last_mut()
        else {
            return Err(EngineV2Error::KernelInvariant {
                phase: "materialization",
                message: "fork initialization has no fork frame".to_string(),
            });
        };
        let NodeTemplate::Join(join_template) = program.template(*join)? else {
            return Err(EngineV2Error::ModelValidation(format!(
                "fork template {} references a non-join template {}",
                fork.0, join.0
            )));
        };
        let expected = u32::try_from(child_templates.len())
            .map_err(|_| EngineV2Error::IdentityOverflow("fork child count"))?;
        if join_template.expected_children != expected {
            return Err(EngineV2Error::ModelValidation(format!(
                "fork template {} and join template {} disagree on child count",
                fork.0, join.0
            )));
        }
        if *initialized {
            return Ok(());
        }
        children.reserve(child_templates.len());
        for (index, child) in child_templates.iter().copied().enumerate() {
            let index = u32::try_from(index)
                .map_err(|_| EngineV2Error::IdentityOverflow("fork child index"))?;
            let mut coordinates = path_base.clone();
            coordinates.push(ControlCoordinate::ForkChild {
                template: fork,
                index,
            });
            children.push(CursorState::with_path_prefix(
                child,
                ExecutionPath::new(path_root, coordinates),
                rejection,
            ));
        }
        *initialized = true;
        Ok(())
    }

    fn fork_child_prefix_base(
        &self,
    ) -> Result<
        (
            TemplateId,
            TemplateId,
            Vec<ControlCoordinate>,
            Option<StructuralFallbackReason>,
        ),
        EngineV2Error,
    > {
        let Some(CursorFrame::Fork { template: fork, .. }) = self.frames.last() else {
            return Err(EngineV2Error::KernelInvariant {
                phase: "materialization",
                message: "fork child prefix requires a fork cursor frame".to_string(),
            });
        };
        let mut coordinates = self.path_prefix.coordinates().to_vec();
        let mut rejection = self.compact_prefix_rejection;
        for frame in &self.frames[..self.frames.len() - 1] {
            match frame {
                CursorFrame::Node { .. } => {}
                CursorFrame::Sequence {
                    template, index, ..
                } => coordinates.push(ControlCoordinate::Sequence {
                    template: *template,
                    index: u64::try_from(*index)
                        .map_err(|_| EngineV2Error::IdentityOverflow("sequence index"))?,
                }),
                CursorFrame::Loop {
                    template,
                    iteration,
                    iterations,
                    ..
                } => {
                    coordinates.push(ControlCoordinate::Loop {
                        template: *template,
                        iteration: *iteration,
                    });
                    if iterations.is_none() && rejection.is_none() {
                        rejection = Some(StructuralFallbackReason::UnsupportedControlFrame);
                    }
                }
                CursorFrame::Conditional {
                    template,
                    choice: Some(choice),
                    binding_hints,
                    ..
                } => {
                    coordinates.push(ControlCoordinate::Conditional {
                        template: *template,
                        choice: *choice,
                    });
                    if !binding_hints.is_empty() && rejection.is_none() {
                        rejection = Some(StructuralFallbackReason::BindingHints);
                    }
                }
                CursorFrame::Retry {
                    template, attempt, ..
                } => coordinates.push(ControlCoordinate::Retry {
                    template: *template,
                    attempt: *attempt,
                }),
                CursorFrame::Spawn {
                    template,
                    state: SpawnFrameState::Structural { generation },
                } => coordinates.push(ControlCoordinate::Spawn {
                    template: *template,
                    generation: *generation,
                }),
                CursorFrame::Leaf { .. }
                | CursorFrame::Fork { .. }
                | CursorFrame::Join { .. }
                | CursorFrame::Conditional { choice: None, .. }
                | CursorFrame::Spawn { .. }
                | CursorFrame::Barrier { .. }
                | CursorFrame::Window { .. } => {
                    if rejection.is_none() {
                        rejection = Some(StructuralFallbackReason::UnsupportedControlFrame);
                    }
                }
            }
        }
        Ok((*fork, self.path_prefix.root(), coordinates, rejection))
    }
}
