use super::{
    ControlCoordinate, CursorFrame, CursorState, EngineV2Error, ExecutionPath, InstanceIdAllocator,
    JobId, MaterializationAction, MaterializationBlock, MaterializationMode, Program,
    SpawnFrameState, StructuralFallbackReason, TemplateId,
};

impl CursorState {
    pub(super) fn materialize_window<A: InstanceIdAllocator>(
        &mut self,
        program: &Program,
        job: JobId,
        ids: &mut A,
        mode: MaterializationMode,
        action: &mut MaterializationAction,
    ) -> Result<(), EngineV2Error> {
        let (prefix_window, child_path_base, compact_prefix_rejection) =
            self.window_child_prefix_base()?;
        let child_path_root = self.path_prefix.root();
        let chunk_start = action.chunks.len();
        let mut aggregate_blocked = None;

        loop {
            let (template, finished) = {
                let Some(CursorFrame::Window {
                    template,
                    body,
                    count,
                    next_generation,
                    max_in_flight,
                    children,
                }) = self.frames.last_mut()
                else {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "materialization",
                        message: "window materializer has no window frame".to_string(),
                    });
                };
                if *template != prefix_window {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "materialization",
                        message: "window path prefix names the wrong window template".to_string(),
                    });
                }

                children.retain(|cursor| !cursor.is_complete());
                let live_bound = usize::try_from(*max_in_flight)
                    .map_err(|_| EngineV2Error::IdentityOverflow("window in-flight bound"))?;
                while children.len() < live_bound && *next_generation < *count {
                    let generation = *next_generation;
                    let mut child_coordinates = child_path_base.clone();
                    child_coordinates.push(ControlCoordinate::Window {
                        template: *template,
                        generation,
                    });
                    children.push(CursorState::with_path_prefix(
                        *body,
                        ExecutionPath::new(child_path_root, child_coordinates),
                        compact_prefix_rejection,
                    ));
                    *next_generation = next_generation
                        .checked_add(1)
                        .ok_or(EngineV2Error::IdentityOverflow("window generation"))?;
                }
                (*template, children.is_empty() && *next_generation == *count)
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

            let mut completed_during_materialization = false;
            let Some(CursorFrame::Window { children, .. }) = self.frames.last_mut() else {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "materialization",
                    message: "window frame changed during materialization".to_string(),
                });
            };
            for child in children.iter_mut() {
                action.blocked = None;
                child.materialize_ready_composed_into(program, job, ids, mode, action)?;
                match action.blocked.take() {
                    Some(MaterializationBlock::ActiveInstance(_)) => {}
                    None => {}
                    Some(other) => {
                        aggregate_blocked = Some(other);
                        break;
                    }
                }
                completed_during_materialization |= child.is_complete();
            }

            if completed_during_materialization {
                continue;
            }
            if action.chunks.len() > chunk_start || aggregate_blocked.is_some() {
                action.blocked = aggregate_blocked;
                return Ok(());
            }
            action.blocked = Some(MaterializationBlock::Structural(template));
            return Ok(());
        }
    }

    fn window_child_prefix_base(
        &self,
    ) -> Result<
        (
            TemplateId,
            Vec<ControlCoordinate>,
            Option<StructuralFallbackReason>,
        ),
        EngineV2Error,
    > {
        let Some(CursorFrame::Window {
            template: window, ..
        }) = self.frames.last()
        else {
            return Err(EngineV2Error::KernelInvariant {
                phase: "materialization",
                message: "window child prefix requires a window cursor frame".to_string(),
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
        Ok((*window, coordinates, rejection))
    }
}
