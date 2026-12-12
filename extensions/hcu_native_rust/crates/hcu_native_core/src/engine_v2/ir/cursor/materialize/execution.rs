use super::{
    BTreeMap, CursorFrame, CursorState, EngineV2Error, InstanceIdAllocator, JobId, LoopBound,
    MaterializationAction, MaterializationBlock, MaterializationMode, NodeTemplate, Program,
    SpawnFrameState, SpawnSpec, WorkAmount,
};

#[cfg(test)]
use crate::engine_v2::foundation::performance_instrumentation::record_performance_footprint;

#[cfg(test)]
pub(in crate::engine_v2) fn set_legacy_operation_projection_control_for_test(enabled: bool) {
    super::OperationTemplate::set_legacy_scalar_projection_control_for_test(enabled);
}

#[cfg(test)]
thread_local! {
    static LEGACY_RECURSIVE_ACTION_CONTROL: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(in crate::engine_v2) fn set_legacy_recursive_action_control_for_test(enabled: bool) {
    LEGACY_RECURSIVE_ACTION_CONTROL.with(|control| control.set(enabled));
}

#[cfg(test)]
fn legacy_operation_materialization_control_enabled() -> bool {
    super::OperationTemplate::legacy_scalar_projection_control_enabled_for_test()
}

#[cfg(test)]
fn legacy_recursive_action_control_enabled() -> bool {
    LEGACY_RECURSIVE_ACTION_CONTROL.with(std::cell::Cell::get)
}

impl CursorState {
    pub(super) fn clone_materialization_transaction(&self) -> Self {
        #[cfg(test)]
        record_performance_footprint(|footprint| {
            footprint.materialization_transaction_clones += 1;
        });
        self.clone()
    }

    pub fn materialize_ready<A: InstanceIdAllocator>(
        &mut self,
        program: &Program,
        job: JobId,
        ids: &mut A,
    ) -> Result<MaterializationAction, EngineV2Error> {
        self.materialize_ready_with_mode(program, job, ids, MaterializationMode::Scalar)
    }

    /// Materializes into caller-owned working state without taking a rollback snapshot.
    ///
    /// The caller must discard the cursor and every derived value if this returns an error.
    pub(crate) fn materialize_ready_ordered_in_place<A: InstanceIdAllocator>(
        &mut self,
        program: &Program,
        job: JobId,
        ids: &mut A,
        action: &mut MaterializationAction,
    ) -> Result<(), EngineV2Error> {
        action.blocked = None;
        self.materialize_ready_composed_into(
            program,
            job,
            ids,
            MaterializationMode::Compact,
            action,
        )
    }

    pub(super) fn materialize_ready_with_mode<A: InstanceIdAllocator>(
        &mut self,
        program: &Program,
        job: JobId,
        ids: &mut A,
        mode: MaterializationMode,
    ) -> Result<MaterializationAction, EngineV2Error> {
        let before = self.clone_materialization_transaction();
        let mut action = MaterializationAction::default();
        match self.materialize_ready_composed_into(program, job, ids, mode, &mut action) {
            Ok(()) => Ok(action),
            Err(error) => {
                *self = before;
                Err(error)
            }
        }
    }

    pub(super) fn materialize_ready_composed_into<A: InstanceIdAllocator>(
        &mut self,
        program: &Program,
        job: JobId,
        ids: &mut A,
        mode: MaterializationMode,
        action: &mut MaterializationAction,
    ) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        if legacy_recursive_action_control_enabled() {
            let mut nested = MaterializationAction::default();
            self.materialize_ready_inner_into(program, job, ids, mode, &mut nested)?;
            return action.append(nested);
        }
        self.materialize_ready_inner_into(program, job, ids, mode, action)
    }

    pub(super) fn materialize_ready_inner_into<A: InstanceIdAllocator>(
        &mut self,
        program: &Program,
        job: JobId,
        ids: &mut A,
        mode: MaterializationMode,
        action: &mut MaterializationAction,
    ) -> Result<(), EngineV2Error> {
        action.blocked = None;
        if self.completed {
            return Ok(());
        }
        if let Some(CursorFrame::Leaf { instance, .. }) = self.frames.last() {
            action.blocked = Some(MaterializationBlock::ActiveInstance(*instance));
            return Ok(());
        }

        loop {
            if matches!(
                self.frames.last(),
                Some(CursorFrame::Spawn {
                    state: SpawnFrameState::CuttingFragments { .. },
                    ..
                })
            ) {
                return self.materialize_cutting_spawn(program, job, ids, mode, action);
            }
            if matches!(self.frames.last(), Some(CursorFrame::Window { .. })) {
                return self.materialize_window(program, job, ids, mode, action);
            }
            if matches!(self.frames.last(), Some(CursorFrame::Fork { .. })) {
                return self.materialize_fork(program, job, ids, mode, action);
            }
            let Some(frame) = self.frames.pop() else {
                self.completed = true;
                return Ok(());
            };
            let CursorFrame::Node { template } = frame else {
                self.frames.push(frame);
                action.blocked = self.current_block()?;
                return Ok(());
            };
            let node = program.template(template)?;
            if let NodeTemplate::Operation(operation) = node {
                let iteration = self.operation_iteration(operation);
                #[cfg(test)]
                let work = if legacy_operation_materialization_control_enabled() {
                    operation.clone().effective_at(iteration)?.work
                } else {
                    operation.effective_scalars_at(iteration)?.0
                };
                #[cfg(not(test))]
                let work = operation.effective_scalars_at(iteration)?.0;
                return self.materialize_leaf(job, template, iteration, work, ids, action);
            }
            let node = node.clone();

            match node {
                NodeTemplate::Operation(_) => {
                    unreachable!("operation handled through borrowed path")
                }
                NodeTemplate::Sequence(sequence) => {
                    if sequence.children.is_empty() {
                        self.advance_completed_path()?;
                    } else {
                        let first = sequence.children[0];
                        self.frames.push(CursorFrame::Sequence {
                            template,
                            children: sequence.children,
                            index: 0,
                        });
                        self.frames.push(CursorFrame::Node { template: first });
                    }
                }
                NodeTemplate::Loop(loop_template) => match loop_template.bound {
                    LoopBound::Count(0) => self.advance_completed_path()?,
                    LoopBound::Count(iterations) => {
                        self.frames.push(CursorFrame::Loop {
                            template,
                            body: loop_template.body,
                            iteration: 0,
                            iterations: Some(iterations),
                        });
                        self.frames.push(CursorFrame::Node {
                            template: loop_template.body,
                        });
                    }
                    LoopBound::Runtime => {
                        self.frames.push(CursorFrame::Loop {
                            template,
                            body: loop_template.body,
                            iteration: 0,
                            iterations: None,
                        });
                        action.blocked = self.current_block()?;
                        return Ok(());
                    }
                },
                NodeTemplate::Conditional(conditional) => {
                    self.frames.push(CursorFrame::Conditional {
                        template,
                        branches: conditional.branches,
                        choice: None,
                        binding_hints: BTreeMap::new(),
                    });
                    action.blocked = self.current_block()?;
                    return Ok(());
                }
                NodeTemplate::Retry(retry) => {
                    if retry.max_attempts == 0 {
                        self.frames.push(CursorFrame::Node { template });
                        return Err(EngineV2Error::ModelValidation(format!(
                            "retry template {} must permit at least one attempt",
                            template.0
                        )));
                    }
                    let attempt = self.retry_attempt().unwrap_or(0);
                    self.frames.push(CursorFrame::Retry {
                        template,
                        body: retry.body,
                        attempt,
                        max_attempts: retry.max_attempts,
                    });
                    self.frames.push(CursorFrame::Node {
                        template: retry.body,
                    });
                }
                NodeTemplate::Window(window) => {
                    self.frames.push(CursorFrame::Window {
                        template,
                        body: window.body,
                        count: window.count,
                        next_generation: 0,
                        max_in_flight: window.max_in_flight,
                        children: Vec::new(),
                    });
                }
                NodeTemplate::Transfer(transfer) => {
                    return self.materialize_leaf(
                        job,
                        template,
                        self.logical_iteration(),
                        WorkAmount::new(u128::from(transfer.payload_bytes)),
                        ids,
                        action,
                    );
                }
                NodeTemplate::Acquire(_) | NodeTemplate::Release(_) => {
                    return self.materialize_leaf(
                        job,
                        template,
                        self.logical_iteration(),
                        WorkAmount::ZERO,
                        ids,
                        action,
                    );
                }
                NodeTemplate::Fork(fork) => {
                    self.frames.push(CursorFrame::Fork {
                        template,
                        join: fork.join,
                        child_templates: fork.children,
                        initialized: false,
                        children: Vec::new(),
                    });
                }
                NodeTemplate::Join(join) => {
                    self.frames.push(CursorFrame::Join {
                        template,
                        completed: 0,
                        expected: join.expected_children,
                    });
                    action.blocked = self.current_block()?;
                    return Ok(());
                }
                NodeTemplate::Spawn(spawn) => match spawn.spec {
                    Some(SpawnSpec::CuttingFragments {
                        count,
                        max_in_flight,
                    }) => {
                        self.frames.push(CursorFrame::Spawn {
                            template,
                            state: SpawnFrameState::CuttingFragments {
                                child: spawn.child,
                                count,
                                next_generation: 0,
                                max_in_flight,
                                children: Vec::new(),
                            },
                        });
                    }
                    None => {
                        self.frames.push(CursorFrame::Spawn {
                            template,
                            state: SpawnFrameState::Structural { generation: 0 },
                        });
                        action.blocked = self.current_block()?;
                        return Ok(());
                    }
                },
                NodeTemplate::Barrier(_) => {
                    self.frames.push(CursorFrame::Barrier { template });
                    action.blocked = self.current_block()?;
                    return Ok(());
                }
            }
        }
    }
}
