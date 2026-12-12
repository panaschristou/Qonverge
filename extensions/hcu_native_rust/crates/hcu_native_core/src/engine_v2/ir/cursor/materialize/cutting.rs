use super::{
    constant_structural_coordinate, ConstructionContext, ControlCoordinate, CursorFrame,
    CursorState, EngineV2Error, ExecutionPath, InstanceIdAllocator, JobId, MaterializationAction,
    MaterializationBlock, MaterializationLimits, MaterializationMode, NodeTemplate, Program,
    ResourceBindingFormula, ResourceClass, SelectorFormula, SpawnFamilyPlan, SpawnFrameState,
    StructuralCoordinateFormula, StructuralDomain, StructuralFallbackReason, StructuralLeafFormula,
    StructuralPathFormula, StructuralProgramAuthority, TemplateId,
};

impl CursorState {
    pub(super) fn materialize_cutting_spawn<A: InstanceIdAllocator>(
        &mut self,
        program: &Program,
        job: JobId,
        ids: &mut A,
        mode: MaterializationMode,
        action: &mut MaterializationAction,
    ) -> Result<(), EngineV2Error> {
        let chunk_start = action.chunks.len();
        let mut aggregate_blocked = None;
        if mode == MaterializationMode::Compact {
            match self.certify_current_cutting_spawn(program, job)? {
                Ok(plan) => {
                    let (child, count, max_in_flight) = match self.frames.last() {
                        Some(CursorFrame::Spawn {
                            state:
                                SpawnFrameState::CuttingFragments {
                                    child,
                                    count,
                                    max_in_flight,
                                    ..
                                },
                            ..
                        }) => (*child, *count, *max_in_flight),
                        _ => {
                            return Err(EngineV2Error::KernelInvariant {
                                phase: "materialization",
                                message:
                                    "certified cutting spawn disappeared before cursor binding"
                                        .to_string(),
                            });
                        }
                    };
                    let Some(CursorFrame::Spawn { state, .. }) = self.frames.last_mut() else {
                        return Err(EngineV2Error::KernelInvariant {
                            phase: "materialization",
                            message: "certified cutting spawn disappeared before cursor binding"
                                .to_string(),
                        });
                    };
                    *state = SpawnFrameState::CompactFamily {
                        child,
                        count,
                        max_in_flight,
                        authority: None,
                    };
                    action.push_family(plan);
                    return Ok(());
                }
                Err(reason) => action.exact_fallbacks.push(reason),
            }
        }
        let (prefix_spawn, child_path_base, compact_prefix_rejection) =
            self.cutting_child_prefix_base()?;
        let child_path_root = self.path_prefix.root();
        loop {
            let (template, finished) = {
                let Some(CursorFrame::Spawn {
                    template,
                    state:
                        SpawnFrameState::CuttingFragments {
                            child,
                            count,
                            next_generation,
                            max_in_flight,
                            children,
                        },
                }) = self.frames.last_mut()
                else {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "materialization",
                        message: "cutting-spawn materializer has no cutting spawn frame"
                            .to_string(),
                    });
                };
                if *template != prefix_spawn {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "materialization",
                        message: "cutting-spawn path prefix names the wrong spawn template"
                            .to_string(),
                    });
                }

                children.retain(|cursor| !cursor.is_complete());
                let live_bound = usize::try_from(*max_in_flight)
                    .map_err(|_| EngineV2Error::IdentityOverflow("spawn in-flight bound"))?;
                while children.len() < live_bound && *next_generation < *count {
                    let generation = *next_generation;
                    let mut child_coordinates = child_path_base.clone();
                    child_coordinates.push(ControlCoordinate::Spawn {
                        template: *template,
                        generation,
                    });
                    children.push(CursorState::with_path_prefix(
                        *child,
                        ExecutionPath::new(child_path_root, child_coordinates),
                        compact_prefix_rejection,
                    ));
                    *next_generation = next_generation
                        .checked_add(1)
                        .ok_or(EngineV2Error::IdentityOverflow("spawn generation"))?;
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
            let Some(CursorFrame::Spawn {
                state: SpawnFrameState::CuttingFragments { children, .. },
                ..
            }) = self.frames.last_mut()
            else {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "materialization",
                    message: "cutting-spawn frame changed during materialization".to_string(),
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

    pub(super) fn cutting_child_prefix_base(
        &self,
    ) -> Result<
        (
            TemplateId,
            Vec<ControlCoordinate>,
            Option<StructuralFallbackReason>,
        ),
        EngineV2Error,
    > {
        let Some(CursorFrame::Spawn {
            template: spawn,
            state: SpawnFrameState::CuttingFragments { .. },
        }) = self.frames.last()
        else {
            return Err(EngineV2Error::KernelInvariant {
                phase: "materialization",
                message: "cutting child prefix requires a cutting-spawn cursor frame".to_string(),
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
        Ok((*spawn, coordinates, rejection))
    }

    pub(super) fn certify_current_cutting_spawn(
        &self,
        program: &Program,
        job: JobId,
    ) -> Result<Result<SpawnFamilyPlan, StructuralFallbackReason>, EngineV2Error> {
        if self.path_prefix.root() != program.root(job)? {
            return Ok(Err(StructuralFallbackReason::NestedCursorRoot));
        }
        if let Some(reason) = self.compact_prefix_rejection {
            return Ok(Err(reason));
        }
        let Some(CursorFrame::Spawn {
            template: spawn,
            state:
                SpawnFrameState::CuttingFragments {
                    child,
                    count,
                    next_generation,
                    max_in_flight,
                    children,
                },
        }) = self.frames.last()
        else {
            return Err(EngineV2Error::KernelInvariant {
                phase: "materialization",
                message: "compact certification requires a cutting-spawn cursor frame".to_string(),
            });
        };
        if *next_generation != 0 || !children.is_empty() {
            return Ok(Err(StructuralFallbackReason::PartiallyMaterializedSpawn));
        }

        let public_source = match program.template(*child)? {
            NodeTemplate::Operation(operation)
                if operation.scheduling.resource == ResourceClass::Dqc
                    && operation.scheduling.demands.is_empty() =>
            {
                if *max_in_flight != 2
                    || !self
                        .current_spawn_has_dominating_retained_ownership(program, *spawn, *child)?
                {
                    return Ok(Err(StructuralFallbackReason::DynamicOwnership));
                }
                None
            }
            NodeTemplate::Operation(_) | NodeTemplate::Transfer(_) => Some(*child),
            NodeTemplate::Acquire(_) | NodeTemplate::Release(_) => {
                return Ok(Err(StructuralFallbackReason::DynamicOwnership));
            }
            _ => return Ok(Err(StructuralFallbackReason::HeterogeneousChild)),
        };

        let limits = MaterializationLimits::default();
        let context = ConstructionContext::new(&limits)?;
        let domain = StructuralDomain::new(0, *count, &context)?;
        let mut coordinates = Vec::with_capacity(
            self.path_prefix
                .coordinates()
                .len()
                .saturating_add(self.frames.len()),
        );
        coordinates.extend(
            self.path_prefix
                .coordinates()
                .iter()
                .copied()
                .map(constant_structural_coordinate),
        );
        for (index, frame) in self.frames.iter().enumerate() {
            let final_frame = index + 1 == self.frames.len();
            match frame {
                CursorFrame::Sequence {
                    template, index, ..
                } => coordinates.push(StructuralCoordinateFormula::Sequence {
                    template: *template,
                    index: SelectorFormula::constant(u64::try_from(*index).map_err(|_| {
                        EngineV2Error::IdentityOverflow("structural sequence index")
                    })?),
                }),
                CursorFrame::Loop {
                    template,
                    iteration,
                    iterations: Some(_),
                    ..
                } => coordinates.push(StructuralCoordinateFormula::Loop {
                    template: *template,
                    iteration: SelectorFormula::constant(*iteration),
                }),
                CursorFrame::Conditional {
                    template,
                    choice: Some(choice),
                    binding_hints,
                    ..
                } => {
                    if !binding_hints.is_empty() {
                        return Ok(Err(StructuralFallbackReason::BindingHints));
                    }
                    coordinates.push(StructuralCoordinateFormula::Conditional {
                        template: *template,
                        choice: SelectorFormula::constant(u64::from(*choice)),
                    });
                }
                CursorFrame::Retry {
                    template, attempt, ..
                } => coordinates.push(StructuralCoordinateFormula::Retry {
                    template: *template,
                    attempt: SelectorFormula::constant(u64::from(*attempt)),
                }),
                CursorFrame::Spawn {
                    template,
                    state: SpawnFrameState::CuttingFragments { .. },
                } if final_frame && template == spawn => {
                    coordinates.push(StructuralCoordinateFormula::Spawn {
                        template: *template,
                        generation: SelectorFormula::affine(0, 1),
                    });
                }
                CursorFrame::Node { .. }
                | CursorFrame::Leaf { .. }
                | CursorFrame::Fork { .. }
                | CursorFrame::Join { .. }
                | CursorFrame::Loop {
                    iterations: None, ..
                }
                | CursorFrame::Conditional { choice: None, .. }
                | CursorFrame::Spawn { .. }
                | CursorFrame::Barrier { .. }
                | CursorFrame::Window { .. } => {
                    return Ok(Err(StructuralFallbackReason::UnsupportedControlFrame));
                }
            }
        }

        let path =
            StructuralPathFormula::new(self.path_prefix.root(), domain, coordinates, &context)?;
        let iteration = match program.template(*child)? {
            NodeTemplate::Operation(operation) if operation.iteration_partition.is_some() => {
                SelectorFormula::affine(0, 1)
            }
            _ => SelectorFormula::constant(0),
        };
        let leaf = StructuralLeafFormula::new(
            *child,
            path,
            iteration,
            SelectorFormula::constant(0),
            SelectorFormula::constant(0),
            &context,
        )?;
        let authority = StructuralProgramAuthority::new(program, job, &context)?;
        let binding = ResourceBindingFormula::from_program(program, &authority, *child, &context)?;
        Ok(Ok(SpawnFamilyPlan {
            spawn: *spawn,
            max_in_flight: *max_in_flight,
            authority,
            leaf,
            binding,
            public_source,
        }))
    }

    pub(super) fn current_spawn_has_dominating_retained_ownership(
        &self,
        program: &Program,
        spawn: TemplateId,
        service: TemplateId,
    ) -> Result<bool, EngineV2Error> {
        let lifecycle = program.dqc_lifecycle(service)?;
        if lifecycle.services.as_slice() != [service] {
            return Ok(false);
        }
        let Some(CursorFrame::Sequence {
            children, index, ..
        }) = self.frames.iter().rev().nth(1)
        else {
            return Ok(false);
        };
        Ok(children.get(*index) == Some(&spawn)
            && index.checked_sub(1).and_then(|offset| children.get(offset))
                == Some(&lifecycle.acquire)
            && index.checked_add(1).and_then(|offset| children.get(offset))
                == Some(&lifecycle.release))
    }
}
