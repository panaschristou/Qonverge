use super::{
    BTreeMap, BranchChoice, ControlCoordinate, CursorFrame, CursorState, DecisionIdentity,
    EngineV2Error, ExecutionPath, ExecutionScope, InstanceId, JobId, Program, ResourceId,
    SpawnFrameState, StructuralFallbackReason, TemplateId,
};

impl CursorState {
    pub(super) fn with_path_prefix(
        root: TemplateId,
        path_prefix: ExecutionPath,
        compact_prefix_rejection: Option<StructuralFallbackReason>,
    ) -> Self {
        let scope =
            path_prefix
                .coordinates()
                .iter()
                .fold(
                    ExecutionScope::root(),
                    |scope, coordinate| match coordinate {
                        ControlCoordinate::Spawn {
                            template,
                            generation,
                        } => scope.child(*template, *generation),
                        _ => scope,
                    },
                );
        Self {
            root,
            scope,
            path_prefix,
            compact_prefix_rejection,
            frames: vec![CursorFrame::Node { template: root }].into(),
            completed: false,
        }
    }

    pub fn root(&self) -> TemplateId {
        self.root
    }

    pub fn scope(&self) -> &ExecutionScope {
        &self.scope
    }

    pub fn is_complete(&self) -> bool {
        self.completed
    }

    pub fn loop_iteration(&self) -> Option<u64> {
        self.frames.iter().rev().find_map(|frame| match frame {
            CursorFrame::Loop { iteration, .. } => Some(*iteration),
            _ => None,
        })
    }

    pub fn retry_attempt(&self) -> Option<u32> {
        self.path_prefix
            .coordinates()
            .iter()
            .filter_map(|coordinate| match coordinate {
                ControlCoordinate::Retry { attempt, .. } => Some(*attempt),
                _ => None,
            })
            .chain(self.frames.iter().filter_map(|frame| match frame {
                CursorFrame::Retry { attempt, .. } => Some(*attempt),
                _ => None,
            }))
            .max()
    }

    pub fn decision_identity(
        &self,
        job: JobId,
        site: TemplateId,
    ) -> Result<DecisionIdentity, EngineV2Error> {
        let current = self.current_decision_site().ok_or_else(|| {
            EngineV2Error::ModelValidation(
                "cursor is not waiting at an unresolved decision boundary".to_string(),
            )
        })?;
        if current != site {
            return Err(EngineV2Error::ModelValidation(format!(
                "template {} is not the cursor's current decision site {}",
                site.0, current.0
            )));
        }

        let mut coordinates = Vec::with_capacity(
            self.path_prefix
                .coordinates()
                .len()
                .saturating_add(self.frames.len()),
        );
        coordinates.extend_from_slice(self.path_prefix.coordinates());
        self.append_current_decision_path(&mut coordinates)?;

        Ok(DecisionIdentity {
            job,
            site,
            path: ExecutionPath::new(self.path_prefix.root(), coordinates),
        })
    }

    pub fn current_decision_execution_context(
        &self,
    ) -> Result<(&ExecutionScope, u64), EngineV2Error> {
        let cursor = self.current_unresolved_decision_cursor().ok_or_else(|| {
            EngineV2Error::ModelValidation(
                "cursor is not waiting at an unresolved decision boundary".to_string(),
            )
        })?;
        Ok((&cursor.scope, cursor.logical_iteration()))
    }

    pub(super) fn current_unresolved_decision_cursor(&self) -> Option<&CursorState> {
        match self.frames.last()? {
            CursorFrame::Conditional { choice: None, .. } => Some(self),
            CursorFrame::Spawn {
                state: SpawnFrameState::CuttingFragments { children, .. },
                ..
            } => children
                .iter()
                .find_map(CursorState::current_unresolved_decision_cursor),
            CursorFrame::Fork { children, .. } => children
                .iter()
                .find_map(CursorState::current_unresolved_decision_cursor),
            CursorFrame::Window { children, .. } => children
                .iter()
                .find_map(CursorState::current_unresolved_decision_cursor),
            _ => None,
        }
    }

    pub(super) fn append_current_decision_path(
        &self,
        coordinates: &mut Vec<ControlCoordinate>,
    ) -> Result<(), EngineV2Error> {
        for frame in &self.frames {
            match frame {
                CursorFrame::Sequence {
                    template, index, ..
                } => coordinates.push(ControlCoordinate::Sequence {
                    template: *template,
                    index: u64::try_from(*index)
                        .map_err(|_| EngineV2Error::IdentityOverflow("sequence index"))?,
                }),
                CursorFrame::Fork {
                    template, children, ..
                } => {
                    let Some(child) = children
                        .iter()
                        .find(|child| child.current_decision_site().is_some())
                    else {
                        continue;
                    };
                    let Some(ControlCoordinate::ForkChild {
                        template: child_template,
                        index,
                    }) = child.path_prefix.coordinates().last()
                    else {
                        return Err(EngineV2Error::KernelInvariant {
                            phase: "materialization",
                            message: "fork child cursor has no terminal fork coordinate"
                                .to_string(),
                        });
                    };
                    if child_template != template {
                        return Err(EngineV2Error::KernelInvariant {
                            phase: "materialization",
                            message: "fork child cursor names the wrong fork template".to_string(),
                        });
                    }
                    coordinates.push(ControlCoordinate::ForkChild {
                        template: *child_template,
                        index: *index,
                    });
                    child.append_current_decision_path(coordinates)?;
                    return Ok(());
                }
                CursorFrame::Loop {
                    template,
                    iteration,
                    ..
                } => coordinates.push(ControlCoordinate::Loop {
                    template: *template,
                    iteration: *iteration,
                }),
                CursorFrame::Conditional {
                    template,
                    choice: Some(choice),
                    ..
                } => coordinates.push(ControlCoordinate::Conditional {
                    template: *template,
                    choice: *choice,
                }),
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
                CursorFrame::Spawn {
                    template,
                    state: SpawnFrameState::CuttingFragments { children, .. },
                } => {
                    let Some(child) = children
                        .iter()
                        .find(|child| child.current_decision_site().is_some())
                    else {
                        continue;
                    };
                    let Some(scope) = child.scope.coordinates().last() else {
                        return Err(EngineV2Error::KernelInvariant {
                            phase: "materialization",
                            message: "spawned child cursor has no execution-scope coordinate"
                                .to_string(),
                        });
                    };
                    if scope.spawn != *template {
                        return Err(EngineV2Error::KernelInvariant {
                            phase: "materialization",
                            message: "spawned child cursor scope names the wrong spawn template"
                                .to_string(),
                        });
                    }
                    coordinates.push(ControlCoordinate::Spawn {
                        template: scope.spawn,
                        generation: scope.generation,
                    });
                    child.append_current_decision_path(coordinates)?;
                    return Ok(());
                }
                CursorFrame::Window {
                    template, children, ..
                } => {
                    let Some(child) = children
                        .iter()
                        .find(|child| child.current_decision_site().is_some())
                    else {
                        continue;
                    };
                    let Some(ControlCoordinate::Window {
                        template: child_template,
                        generation,
                    }) = child.path_prefix.coordinates().last()
                    else {
                        return Err(EngineV2Error::KernelInvariant {
                            phase: "materialization",
                            message: "window child cursor has no terminal window coordinate"
                                .to_string(),
                        });
                    };
                    if child_template != template {
                        return Err(EngineV2Error::KernelInvariant {
                            phase: "materialization",
                            message: "window child cursor names the wrong window template"
                                .to_string(),
                        });
                    }
                    coordinates.push(ControlCoordinate::Window {
                        template: *child_template,
                        generation: *generation,
                    });
                    child.append_current_decision_path(coordinates)?;
                    return Ok(());
                }
                CursorFrame::Node { .. }
                | CursorFrame::Leaf { .. }
                | CursorFrame::Join { .. }
                | CursorFrame::Conditional { choice: None, .. }
                | CursorFrame::Spawn {
                    state: SpawnFrameState::CompactFamily { .. },
                    ..
                }
                | CursorFrame::Barrier { .. } => {}
            }
        }
        Ok(())
    }

    pub fn resolve_branch(&mut self, choice: BranchChoice) -> Result<(), EngineV2Error> {
        self.resolve_branch_unchecked(choice, BTreeMap::new())
    }

    pub fn resolve_branch_with_bindings(
        &mut self,
        program: &Program,
        choice: BranchChoice,
        binding_hints: BTreeMap<TemplateId, ResourceId>,
    ) -> Result<(), EngineV2Error> {
        let BranchChoice::Index(index) = choice;
        let Some(branches) = self.current_unresolved_branch() else {
            return Err(EngineV2Error::ModelValidation(
                "cursor is not waiting for a branch choice".to_string(),
            ));
        };
        let branch = branches.get(index as usize).copied().ok_or_else(|| {
            EngineV2Error::ModelValidation(format!("branch index {index} is out of range"))
        })?;
        program.validate_branch_binding_hints(branch, &binding_hints)?;
        self.resolve_branch_unchecked(choice, binding_hints)
    }

    pub(super) fn resolve_branch_unchecked(
        &mut self,
        choice: BranchChoice,
        binding_hints: BTreeMap<TemplateId, ResourceId>,
    ) -> Result<(), EngineV2Error> {
        let BranchChoice::Index(index) = choice;
        if let Some(CursorFrame::Conditional {
            branches,
            choice: selected,
            binding_hints: stored_hints,
            ..
        }) = self.frames.last_mut()
        {
            if selected.is_some() {
                return Err(EngineV2Error::ModelValidation(
                    "branch choice is already resolved".to_string(),
                ));
            }
            let branch = branches.get(index as usize).copied().ok_or_else(|| {
                EngineV2Error::ModelValidation(format!("branch index {index} is out of range"))
            })?;
            *selected = Some(index);
            *stored_hints = binding_hints;
            self.frames.push(CursorFrame::Node { template: branch });
            return Ok(());
        }

        if let Some(CursorFrame::Spawn {
            state: SpawnFrameState::CuttingFragments { children, .. },
            ..
        }) = self.frames.last_mut()
        {
            for child in children {
                if child.current_decision_site().is_some() {
                    return child.resolve_branch_unchecked(choice, binding_hints);
                }
            }
        }

        if let Some(CursorFrame::Fork { children, .. }) = self.frames.last_mut() {
            for child in children {
                if child.current_decision_site().is_some() {
                    return child.resolve_branch_unchecked(choice, binding_hints);
                }
            }
        }

        if let Some(CursorFrame::Window { children, .. }) = self.frames.last_mut() {
            for child in children {
                if child.current_decision_site().is_some() {
                    return child.resolve_branch_unchecked(choice, binding_hints);
                }
            }
        }

        Err(EngineV2Error::ModelValidation(
            "cursor is not waiting for a branch choice".to_string(),
        ))
    }

    pub(super) fn current_unresolved_branch(&self) -> Option<&[TemplateId]> {
        match self.frames.last()? {
            CursorFrame::Conditional {
                branches,
                choice: None,
                ..
            } => Some(branches),
            CursorFrame::Spawn {
                state: SpawnFrameState::CuttingFragments { children, .. },
                ..
            } => {
                for child in children {
                    if child.current_decision_site().is_some() {
                        return child.current_unresolved_branch();
                    }
                }
                None
            }
            CursorFrame::Fork { children, .. } => {
                for child in children {
                    if child.current_decision_site().is_some() {
                        return child.current_unresolved_branch();
                    }
                }
                None
            }
            CursorFrame::Window { children, .. } => {
                for child in children {
                    if child.current_decision_site().is_some() {
                        return child.current_unresolved_branch();
                    }
                }
                None
            }
            _ => None,
        }
    }

    pub fn binding_hint(&self, template: TemplateId) -> Option<ResourceId> {
        self.frames.iter().rev().find_map(|frame| match frame {
            CursorFrame::Conditional { binding_hints, .. } => binding_hints.get(&template).copied(),
            _ => None,
        })
    }

    pub fn binding_hint_for_instance(
        &self,
        instance: InstanceId,
        template: TemplateId,
    ) -> Option<ResourceId> {
        let inherited = self.binding_hint(template);
        match self.frames.last() {
            Some(CursorFrame::Leaf {
                instance: active, ..
            }) if *active == instance => inherited,
            Some(CursorFrame::Spawn {
                state: SpawnFrameState::CuttingFragments { children, .. },
                ..
            }) => children
                .iter()
                .find(|child| child.contains_active_instance(instance))
                .and_then(|child| child.binding_hint_for_instance(instance, template))
                .or(inherited),
            Some(CursorFrame::Fork { children, .. }) => children
                .iter()
                .find(|child| child.contains_active_instance(instance))
                .and_then(|child| child.binding_hint_for_instance(instance, template))
                .or(inherited),
            Some(CursorFrame::Window { children, .. }) => children
                .iter()
                .find(|child| child.contains_active_instance(instance))
                .and_then(|child| child.binding_hint_for_instance(instance, template))
                .or(inherited),
            _ => None,
        }
    }
}
