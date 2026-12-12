use super::{
    unique_child_with_instance, ControlCoordinate, CursorFrame, CursorState, EngineV2Error,
    InstanceId, InstanceIdAllocator, InstanceStatus, JobId, LogicalOpId, MaterializationAction,
    MaterializationBlock, OperationTemplate, RuntimeInstance, SpawnFrameState, TemplateId,
    WorkAmount,
};

impl CursorState {
    pub(super) fn operation_iteration(&self, operation: &OperationTemplate) -> u64 {
        if operation.iteration_partition.is_some() {
            if let Some(coordinate) = self.scope.coordinates().last() {
                return coordinate.generation;
            }
        }
        self.logical_iteration()
    }

    pub(super) fn logical_iteration(&self) -> u64 {
        if let Some(iteration) = self.loop_iteration() {
            return iteration;
        }
        self.path_prefix
            .coordinates()
            .iter()
            .rev()
            .find_map(|coordinate| match coordinate {
                ControlCoordinate::Window { generation, .. } => Some(*generation),
                _ => None,
            })
            .unwrap_or(0)
    }

    pub fn complete_instance(&mut self, instance: InstanceId) -> Result<(), EngineV2Error> {
        if matches!(
            self.frames.last(),
            Some(CursorFrame::Leaf {
                instance: active,
                ..
            }) if *active == instance
        ) {
            self.frames.pop();
            return self.advance_completed_path();
        }

        let matching_child = match self.frames.last() {
            Some(CursorFrame::Spawn {
                state: SpawnFrameState::CuttingFragments { children, .. },
                ..
            }) => {
                let mut matches = children
                    .iter()
                    .enumerate()
                    .filter(|(_, child)| child.contains_active_instance(instance));
                let first = matches.next().map(|(index, _)| index);
                if matches.next().is_some() {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "materialization",
                        message: format!(
                            "instance {} belongs to multiple spawned child cursors",
                            instance.0
                        ),
                    });
                }
                first
            }
            _ => None,
        };
        if let Some(index) = matching_child {
            let Some(CursorFrame::Spawn {
                state: SpawnFrameState::CuttingFragments { children, .. },
                ..
            }) = self.frames.last_mut()
            else {
                unreachable!("matching child requires a cutting spawn frame")
            };
            return children[index].complete_instance(instance);
        }

        let matching_fork_child = match self.frames.last() {
            Some(CursorFrame::Fork { children, .. }) => {
                unique_child_with_instance(children, instance, "fork")?
            }
            _ => None,
        };
        if let Some(index) = matching_fork_child {
            let Some(CursorFrame::Fork { children, .. }) = self.frames.last_mut() else {
                unreachable!("matching child requires a fork frame")
            };
            return children[index].complete_instance(instance);
        }

        let matching_window_child = match self.frames.last() {
            Some(CursorFrame::Window { children, .. }) => {
                let mut matches = children
                    .iter()
                    .enumerate()
                    .filter(|(_, child)| child.contains_active_instance(instance));
                let first = matches.next().map(|(index, _)| index);
                if matches.next().is_some() {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "materialization",
                        message: format!(
                            "instance {} belongs to multiple window child cursors",
                            instance.0
                        ),
                    });
                }
                first
            }
            _ => None,
        };
        if let Some(index) = matching_window_child {
            let Some(CursorFrame::Window { children, .. }) = self.frames.last_mut() else {
                unreachable!("matching child requires a window frame")
            };
            return children[index].complete_instance(instance);
        }

        Err(EngineV2Error::ModelValidation(format!(
            "instance {} is not the cursor's active leaf",
            instance.0
        )))
    }

    pub(in crate::engine_v2) fn contains_active_instance(&self, instance: InstanceId) -> bool {
        match self.frames.last() {
            Some(CursorFrame::Leaf {
                instance: active, ..
            }) => *active == instance,
            Some(CursorFrame::Spawn {
                state: SpawnFrameState::CuttingFragments { children, .. },
                ..
            }) => children
                .iter()
                .any(|child| child.contains_active_instance(instance)),
            Some(CursorFrame::Fork { children, .. }) => children
                .iter()
                .any(|child| child.contains_active_instance(instance)),
            Some(CursorFrame::Window { children, .. }) => children
                .iter()
                .any(|child| child.contains_active_instance(instance)),
            _ => false,
        }
    }

    pub(in crate::engine_v2) fn visit_active_instances(&self, visit: &mut impl FnMut(InstanceId)) {
        match self.frames.last() {
            Some(CursorFrame::Leaf { instance, .. }) => visit(*instance),
            Some(CursorFrame::Spawn {
                state: SpawnFrameState::CuttingFragments { children, .. },
                ..
            }) => {
                for child in children {
                    child.visit_active_instances(visit);
                }
            }
            Some(CursorFrame::Fork { children, .. })
            | Some(CursorFrame::Window { children, .. }) => {
                for child in children {
                    child.visit_active_instances(visit);
                }
            }
            _ => {}
        }
    }

    pub(super) fn materialize_leaf<A: InstanceIdAllocator>(
        &mut self,
        job: JobId,
        template: TemplateId,
        iteration: u64,
        work: WorkAmount,
        ids: &mut A,
        action: &mut MaterializationAction,
    ) -> Result<(), EngineV2Error> {
        let id = match ids.allocate_instance() {
            Ok(id) => id,
            Err(error) => {
                self.frames.push(CursorFrame::Node { template });
                return Err(error);
            }
        };
        let identity = LogicalOpId::new(
            job,
            template,
            iteration,
            self.branch_index().unwrap_or(0),
            self.retry_attempt().unwrap_or(0),
            id.0,
        )
        .with_scope(self.scope.clone());
        self.frames.push(CursorFrame::Leaf {
            template,
            instance: id,
        });
        action.push_scalar(RuntimeInstance {
            id,
            identity,
            template,
            status: InstanceStatus::Ready,
            remaining_work: work,
        });
        Ok(())
    }

    pub(super) fn branch_index(&self) -> Option<u32> {
        self.frames.iter().rev().find_map(|frame| match frame {
            CursorFrame::Conditional { choice, .. } => *choice,
            _ => None,
        })
    }

    pub(super) fn current_block(&self) -> Result<Option<MaterializationBlock>, EngineV2Error> {
        let blocked = match self.frames.last() {
            Some(CursorFrame::Conditional {
                template,
                choice: None,
                ..
            }) => MaterializationBlock::BranchChoice(*template),
            Some(CursorFrame::Loop {
                template,
                iterations: None,
                ..
            }) => MaterializationBlock::RuntimeLoop(*template),
            Some(CursorFrame::Leaf { instance, .. }) => {
                MaterializationBlock::ActiveInstance(*instance)
            }
            Some(CursorFrame::Fork { template, .. })
            | Some(CursorFrame::Join { template, .. })
            | Some(CursorFrame::Spawn { template, .. })
            | Some(CursorFrame::Barrier { template }) => {
                MaterializationBlock::Structural(*template)
            }
            Some(_) => {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "materialization",
                    message: "cursor stopped on a nonblocking frame".to_string(),
                });
            }
            None => {
                return Ok(None);
            }
        };
        Ok(Some(blocked))
    }

    pub(super) fn current_decision_site(&self) -> Option<TemplateId> {
        match self.frames.last()? {
            CursorFrame::Conditional {
                template,
                choice: None,
                ..
            }
            | CursorFrame::Loop {
                template,
                iterations: None,
                ..
            }
            | CursorFrame::Join { template, .. }
            | CursorFrame::Spawn {
                template,
                state: SpawnFrameState::Structural { .. },
            }
            | CursorFrame::Spawn {
                template,
                state: SpawnFrameState::CompactFamily { .. },
            }
            | CursorFrame::Barrier { template } => Some(*template),
            CursorFrame::Spawn {
                state: SpawnFrameState::CuttingFragments { children, .. },
                ..
            } => children
                .iter()
                .find_map(|child| child.current_decision_site()),
            CursorFrame::Fork { children, .. } => children
                .iter()
                .find_map(|child| child.current_decision_site()),
            CursorFrame::Window { children, .. } => children
                .iter()
                .find_map(|child| child.current_decision_site()),
            _ => None,
        }
    }

    pub(super) fn advance_completed_path(&mut self) -> Result<(), EngineV2Error> {
        loop {
            let Some(frame) = self.frames.pop() else {
                self.completed = true;
                return Ok(());
            };
            match frame {
                CursorFrame::Sequence {
                    template,
                    children,
                    index,
                } => {
                    let next_index = index + 1;
                    if let Some(next) = children.get(next_index).copied() {
                        self.frames.push(CursorFrame::Sequence {
                            template,
                            children,
                            index: next_index,
                        });
                        self.frames.push(CursorFrame::Node { template: next });
                        return Ok(());
                    }
                }
                CursorFrame::Loop {
                    template,
                    body,
                    iteration,
                    iterations: Some(iterations),
                } => {
                    let next = iteration
                        .checked_add(1)
                        .ok_or(EngineV2Error::IdentityOverflow("loop iteration"))?;
                    if next < iterations {
                        self.frames.push(CursorFrame::Loop {
                            template,
                            body,
                            iteration: next,
                            iterations: Some(iterations),
                        });
                        self.frames.push(CursorFrame::Node { template: body });
                        return Ok(());
                    }
                }
                CursorFrame::Conditional { .. }
                | CursorFrame::Retry { .. }
                | CursorFrame::Window { .. } => {}
                other => {
                    self.frames.push(other);
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "materialization",
                        message: "completion reached an unsupported cursor frame".to_string(),
                    });
                }
            }
        }
    }
}
