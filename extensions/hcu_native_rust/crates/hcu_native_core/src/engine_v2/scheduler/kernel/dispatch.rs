mod structural;
#[cfg(test)]
mod test_support;

use structural::{append_structural_start, structural_binding_provenance};

#[cfg(test)]
pub(super) use test_support::{
    prepare_single_batch_admission_for_test, prepare_single_scalar_admission_for_test,
};

#[cfg(test)]
use super::super::state::{
    begin_compact_admission_phase_profile, finish_compact_admission_phase_profile,
    record_scheduler_preflight_footprint, CompactAdmissionProfilePhase,
};
use super::super::{
    Allocation, BoundaryReason, EngineV2Error, InstanceEdit, InstanceId, InstanceStatus,
    NodeTemplate, OwnershipEdit, OwnershipKey, OwnershipRecord, ReadyEdit, ReadyEntry,
    ResourceClass, RunningEdit, RunningEntry, ScheduledEvent, SequenceId, StartedAllocation,
    StructuralBindingProvenance, StructuralLifecycleEdit, TransitionDelta, ValueChange,
};
use super::reusable::{
    apply_admission_and_append as apply_reusable_admission_and_append,
    apply_completion_and_append as apply_reusable_completion_and_append,
};
use super::{
    action_delta, action_delta_into, admission, admission::AdmissionLifecycle, apply_and_append,
    apply_completion_and_append, completion, materialization, phases, rollback_error,
    BoundaryJournal, CompactScalarAdmissionTransaction, PreparedAdmissionResource,
    ReusableKernelExecution,
};
use crate::engine_v2::qec::PreparedQecProcessEdit;

#[cfg(test)]
thread_local! {
    static COMPACT_ADMISSION_EAGER_PREPARATION_CONTROL: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    static COMPACT_QEC_ADMISSION_AUTHORITY_CONTROL: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(in crate::engine_v2) fn set_compact_admission_eager_preparation_control_for_test(
    enabled: bool,
) {
    COMPACT_ADMISSION_EAGER_PREPARATION_CONTROL.set(enabled);
}

#[cfg(test)]
pub(in crate::engine_v2) fn set_compact_qec_admission_authority_control_for_test(enabled: bool) {
    COMPACT_QEC_ADMISSION_AUTHORITY_CONTROL.set(enabled);
}

#[cfg(test)]
fn compact_admission_eager_preparation_control_enabled() -> bool {
    COMPACT_ADMISSION_EAGER_PREPARATION_CONTROL.get()
}

#[cfg(test)]
pub(in crate::engine_v2) fn compact_qec_admission_authority_control_enabled() -> bool {
    COMPACT_QEC_ADMISSION_AUTHORITY_CONTROL.get()
}

pub(super) fn run(
    state: &mut super::super::SchedulerState,
) -> Result<TransitionDelta, EngineV2Error> {
    run_with_strategy(state, false)
}

#[cfg(test)]
pub(super) fn run_with_parallel_domains(
    state: &mut super::super::SchedulerState,
) -> Result<TransitionDelta, EngineV2Error> {
    run_with_strategy(state, true)
}

fn run_with_strategy(
    state: &mut super::super::SchedulerState,
    parallel_domains: bool,
) -> Result<TransitionDelta, EngineV2Error> {
    let mut total = None;
    let result = {
        let mut journal = BoundaryJournal::merged(&mut total);
        run_with_strategy_into(state, parallel_domains, None, &mut journal)
    };
    match result {
        Ok(()) => Ok(total.unwrap_or_default()),
        Err(error) => match total.as_ref() {
            Some(applied) => Err(rollback_error(
                state,
                applied,
                error,
                "dispatch-fixed-point",
            )),
            None => Err(error),
        },
    }
}

/// Appends dispatch subtransactions directly into a caller-owned journal.
///
/// The caller owns failure rollback for the complete journal. Standalone
/// dispatch continues to use `run_with_strategy`, which preserves its original
/// `dispatch-fixed-point` rollback scope.
pub(super) fn run_into_boundary_journal(
    state: &mut super::super::SchedulerState,
    parallel_domains: bool,
    execution: Option<&mut ReusableKernelExecution>,
    journal: &mut BoundaryJournal<'_>,
) -> Result<(), EngineV2Error> {
    run_with_strategy_into(state, parallel_domains, execution, journal)
}

fn run_with_strategy_into(
    state: &mut super::super::SchedulerState,
    parallel_domains: bool,
    mut execution: Option<&mut ReusableKernelExecution>,
    journal: &mut BoundaryJournal<'_>,
) -> Result<(), EngineV2Error> {
    #[cfg(test)]
    let dispatch_setup_timer =
        phases::begin_boundary_execution_phase(phases::BoundaryExecutionPhase::DispatchSetup);
    if let Some(execution) = execution.as_deref_mut() {
        execution.admission_intents.retain_ready(state);
    }
    let order_storage = execution
        .as_deref_mut()
        .map(|execution| std::mem::take(&mut execution.admission_order))
        .unwrap_or_default();
    let mut order = admission::AdmissionOrder::new_reusing(state, order_storage)?;
    let mut parallel = admission::ParallelAdmissionCache::default();
    #[cfg(test)]
    phases::finish_boundary_execution_phase(dispatch_setup_timer);
    let result = (|| {
        loop {
            if parallel_domains && parallel.is_empty() {
                parallel = order.evaluate_disjoint_admissions(state);
            }
            #[cfg(test)]
            let dispatch_selection_timer = phases::begin_boundary_execution_phase(
                phases::BoundaryExecutionPhase::DispatchSelection,
            );
            let compact_resource_planning = journal.supports_compact_transactions();
            let selected = if let Some(execution) = execution.as_deref_mut() {
                if compact_resource_planning {
                    order.select_reusing_compact_resource_storage(
                        state,
                        parallel_domains.then_some(&mut parallel),
                        Some(&mut execution.admission_intents),
                        &mut execution.compact_resource_admissions,
                    )?
                } else {
                    order.select(
                        state,
                        parallel_domains.then_some(&mut parallel),
                        Some(&mut execution.admission_intents),
                    )?
                }
            } else if parallel_domains {
                order.select(state, Some(&mut parallel), None)?
            } else {
                order.select(state, None, None)?
            };
            #[cfg(test)]
            phases::finish_boundary_execution_phase(dispatch_selection_timer);
            let Some((candidate, mut plan)) = selected else {
                drain_due_boundaries(state, journal, execution.as_deref_mut())?;
                break;
            };

            #[cfg(test)]
            let mut dispatch_selected_operands_timer = phases::begin_boundary_execution_phase(
                phases::BoundaryExecutionPhase::DispatchSelectedOperands,
            );
            let instance_id = admission::instance(&candidate);
            let runtime = state
                .instances
                .0
                .get(&instance_id)
                .ok_or(EngineV2Error::UnknownInstance(instance_id.0))?;
            if plan.action == admission::AdmissionAction::Resume {
                #[cfg(test)]
                phases::finish_boundary_execution_phase(dispatch_selected_operands_timer.take());
                if runtime.status != InstanceStatus::Running {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "dispatch",
                        message: format!("resume candidate {} is not running", instance_id.0),
                    });
                }
                let running = state.running.0.get(&instance_id).cloned().ok_or_else(|| {
                    EngineV2Error::KernelInvariant {
                        phase: "dispatch",
                        message: format!(
                            "resume candidate {} has no running ownership",
                            instance_id.0
                        ),
                    }
                })?;
                if plan.operation.allocations() != running.allocations {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "dispatch",
                        message: "resume operation does not cover the canonical allocation bundle"
                            .to_string(),
                    });
                }
                let mut resumed_running = running.clone();
                resumed_running.resume_at(state.now)?;
                let mut delta = action_delta(BoundaryReason::PolicyDecision);
                delta.resource_operations.push(plan.operation.into_rich()?);
                delta.ready.push(ReadyEdit {
                    instance: instance_id,
                    before: Some(candidate.ready.clone()),
                    after: None,
                });
                delta.running.push(RunningEdit {
                    instance: instance_id,
                    before: Some(running),
                    after: Some(resumed_running),
                });
                apply_and_append(state, journal, delta)?;
                if plan.internally_timed && !plan.defer_internal_boundary {
                    drain_due_boundaries(state, journal, execution.as_deref_mut())?;
                }
                order.rebuild(state)?;
                parallel.clear();
                continue;
            }
            if runtime.status != InstanceStatus::Queued {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "dispatch",
                    message: format!("candidate {} is not queued", instance_id.0),
                });
            }
            let template = runtime.template;
            let running_allocations = if matches!(plan.lifecycle, AdmissionLifecycle::Acquire(_)) {
                Vec::new()
            } else {
                plan.operation.allocations().to_vec()
            };
            let decoder_lane =
                qec_decoder_lane(state, &runtime.identity, plan.operation.allocations())?;
            let qec_process_edit =
                state
                    .qec
                    .plan_phase_admission(&state.program, &runtime.identity, decoder_lane)?;
            let batch_timeouts = plan.receipt.as_ref().map_or_else(Vec::new, |receipt| {
                receipt.newly_issued_batch_timeouts().to_vec()
            });
            let mut sequence = state.next_sequence;
            let event = if plan.internally_timed {
                None
            } else {
                let completion_at = state.now.checked_add(plan.duration)?;
                let event = ScheduledEvent::new(
                    completion_at,
                    sequence,
                    super::super::EventPayload::Complete(instance_id),
                );
                sequence = SequenceId(
                    sequence
                        .0
                        .checked_add(1)
                        .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
                );
                Some(event)
            };
            for _ in &batch_timeouts {
                sequence = SequenceId(
                    sequence
                        .0
                        .checked_add(1)
                        .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
                );
            }
            let mut running = RunningEntry::new(instance_id, running_allocations);
            running.public_queue = candidate.ready.public_queue;
            if !plan.defer_internal_boundary {
                running.service_started_at = Some(state.now);
                running.active_since = Some(state.now);
            }
            let protected_service_ownership =
                if matches!(plan.lifecycle, AdmissionLifecycle::Service)
                    && matches!(
                        state.program.template(template)?,
                        NodeTemplate::Operation(operation)
                            if operation.scheduling.resource == ResourceClass::Dqc
                                && operation.scheduling.demands.is_empty()
                    )
                {
                    let lifecycle = state.program.dqc_lifecycle(template)?;
                    let before = plan
                        .guard
                        .ownership
                        .as_ref()
                        .and_then(|guard| guard.expected.as_ref())
                        .ok_or_else(|| EngineV2Error::KernelInvariant {
                            phase: "dispatch",
                            message: "protected service omitted its prepared ownership guard"
                                .to_string(),
                        })?;
                    if !before.key.authorizes_service_identity(&runtime.identity)
                        || before.acquire_template != lifecycle.acquire
                        || before.service_templates != lifecycle.services
                        || before.release_template != lifecycle.release
                    {
                        return Err(EngineV2Error::KernelInvariant {
                            phase: "dispatch",
                            message: "protected service ownership guard is noncanonical"
                                .to_string(),
                        });
                    }
                    let queue = before
                        .service_queues
                        .get(&template)
                        .copied()
                        .or(candidate.ready.public_queue)
                        .ok_or_else(|| EngineV2Error::KernelInvariant {
                            phase: "dispatch",
                            message: "protected DQC service has no source queue identity"
                                .to_string(),
                        })?;
                    running.public_queue = Some(queue);
                    if before.service_queues.contains_key(&template) {
                        None
                    } else {
                        let mut after = before.clone();
                        after.service_queues.insert(template, queue);
                        Some(OwnershipEdit {
                            key: after.key.clone(),
                            before: Some(before.clone()),
                            after: Some(after),
                        })
                    }
                } else {
                    None
                };

            let compact_scalar_candidate = journal.supports_compact_transactions()
                && matches!(plan.action, admission::AdmissionAction::Admit)
                && matches!(plan.lifecycle, AdmissionLifecycle::Service)
                && plan
                    .receipt
                    .as_ref()
                    .is_some_and(|receipt| receipt.supports_compact_scalar())
                && batch_timeouts.is_empty()
                && !plan.defer_internal_boundary;
            #[cfg(test)]
            let structural_start = if compact_scalar_candidate
                && compact_admission_eager_preparation_control_enabled()
            {
                let legacy_before = runtime.clone();
                let mut legacy_after = legacy_before.clone();
                legacy_after.status = InstanceStatus::Running;
                let legacy_identity = legacy_before.identity.clone();
                let legacy_scope = legacy_before.identity.scope.clone();
                let legacy_allocations = plan.operation.allocations().to_vec();
                let legacy_binding = structural_binding_provenance(
                    state,
                    instance_id,
                    &plan.lifecycle,
                    &plan.guard,
                    &legacy_allocations,
                    &running.allocations,
                )?;
                std::hint::black_box((
                    legacy_before,
                    legacy_after,
                    legacy_identity,
                    legacy_scope,
                    legacy_allocations,
                    &legacy_binding,
                ));
                record_scheduler_preflight_footprint(|footprint| {
                    footprint.compact_scalar_admission_eager_instance_endpoint_clones += 2;
                    footprint.compact_scalar_admission_eager_allocation_bundle_clones += 1;
                    footprint.compact_scalar_admission_eager_structural_binding_projections += 1;
                });
                legacy_binding.is_some()
            } else {
                state.structural_recurrence.lifecycle(instance_id).is_some()
            };
            #[cfg(not(test))]
            let structural_start = state.structural_recurrence.lifecycle(instance_id).is_some();

            let compact_scalar_admission = compact_scalar_candidate && !structural_start;
            #[cfg(test)]
            record_scheduler_preflight_footprint(|footprint| {
                let receipt_unsupported = !plan
                    .receipt
                    .as_ref()
                    .is_some_and(|receipt| receipt.supports_compact_scalar());
                footprint.compact_scalar_admission_candidates += 1;
                footprint.compact_scalar_admission_internally_timed +=
                    usize::from(plan.internally_timed);
                footprint.compact_scalar_admission_zero_duration +=
                    usize::from(plan.duration.raw() == 0);
                footprint.compact_scalar_admission_non_admit +=
                    usize::from(!matches!(plan.action, admission::AdmissionAction::Admit));
                footprint.compact_scalar_admission_non_service +=
                    usize::from(!matches!(plan.lifecycle, AdmissionLifecycle::Service));
                footprint.compact_scalar_admission_ownership_guarded +=
                    usize::from(plan.guard.ownership.is_some());
                footprint.compact_scalar_admission_batch_timeouts +=
                    usize::from(!batch_timeouts.is_empty());
                footprint.compact_scalar_admission_qec_edits +=
                    usize::from(qec_process_edit.is_some());
                footprint.compact_scalar_admission_structural_starts +=
                    usize::from(structural_start);
                footprint.compact_scalar_admission_deferred_boundaries +=
                    usize::from(plan.defer_internal_boundary);
                footprint.compact_scalar_admission_receipt_unsupported +=
                    usize::from(receipt_unsupported);
                let shape_mask = usize::from(plan.internally_timed)
                    | (usize::from(plan.duration.raw() == 0) << 1)
                    | (usize::from(plan.guard.ownership.is_some()) << 2)
                    | (usize::from(qec_process_edit.is_some()) << 3)
                    | (usize::from(receipt_unsupported) << 4);
                footprint.compact_scalar_admission_shape_masks[shape_mask] += 1;
            });
            #[cfg(test)]
            phases::finish_boundary_execution_phase(dispatch_selected_operands_timer.take());
            if compact_scalar_admission {
                #[cfg(test)]
                let phase_started = begin_compact_admission_phase_profile();
                let receipt = plan
                    .receipt
                    .take()
                    .expect("compact scalar admission requires its prepared receipt");
                let immediate_completion_event =
                    (!plan.internally_timed && plan.duration.raw() == 0).then(|| {
                        event
                            .as_ref()
                            .expect("zero-duration admission schedules one completion")
                            .clone()
                    });
                let sequence_change = event
                    .as_ref()
                    .map(|_| ValueChange::new(state.next_sequence, sequence));
                #[cfg(test)]
                finish_compact_admission_phase_profile(
                    phase_started,
                    CompactAdmissionProfilePhase::OperandFormation,
                );
                #[cfg(test)]
                let phase_started = begin_compact_admission_phase_profile();
                let qec_buffer_prefix = qec_process_edit
                    .as_ref()
                    .map(|edit| super::qec::plan_reclaimable_buffer_prefix(state, edit))
                    .transpose()?
                    .flatten();
                #[cfg(test)]
                finish_compact_admission_phase_profile(
                    phase_started,
                    CompactAdmissionProfilePhase::QecPrefixFormation,
                );
                #[cfg(test)]
                let phase_started = begin_compact_admission_phase_profile();
                let resource = match plan.operation {
                    admission::AdmissionResourcePlan::Rich(operation) => {
                        let authority = state
                            .resources
                            .prepare_resource_admission_authority(&operation)?;
                        PreparedAdmissionResource::Rich {
                            authority,
                            operation,
                        }
                    }
                    admission::AdmissionResourcePlan::Compact(operation) => {
                        PreparedAdmissionResource::Compact(operation)
                    }
                };
                #[cfg(test)]
                finish_compact_admission_phase_profile(
                    phase_started,
                    CompactAdmissionProfilePhase::ResourceAuthorityFormation,
                );
                #[cfg(test)]
                let phase_started = begin_compact_admission_phase_profile();
                let qec_process_edit = qec_process_edit.map(|edit| {
                    PreparedQecProcessEdit::from_canonical_plan(edit, state.program.revision())
                });
                #[cfg(test)]
                let admission_epoch_continuation_enabled =
                    !admission::admission_order_continuation_control_enabled();
                #[cfg(not(test))]
                let admission_epoch_continuation_enabled = true;
                let admission_epoch_checkpoint = (admission_epoch_continuation_enabled
                    && (plan.internally_timed || plan.duration.raw() == 0))
                    .then(|| journal.admission_epoch_checkpoint(state))
                    .flatten();
                let transaction = CompactScalarAdmissionTransaction::new(
                    receipt,
                    resource,
                    candidate.ready.clone(),
                    running,
                    event,
                    sequence_change,
                    qec_process_edit,
                    qec_buffer_prefix,
                    protected_service_ownership,
                )?;
                #[cfg(test)]
                finish_compact_admission_phase_profile(
                    phase_started,
                    CompactAdmissionProfilePhase::TransactionFormation,
                );
                #[cfg(test)]
                let dispatch_compact_commit_timer = phases::begin_boundary_execution_phase(
                    phases::BoundaryExecutionPhase::DispatchCompactCommit,
                );
                journal.apply_compact_scalar_admission(state, transaction)?;
                #[cfg(test)]
                phases::finish_boundary_execution_phase(dispatch_compact_commit_timer);

                if plan.internally_timed {
                    if !plan.defer_internal_boundary {
                        drain_due_boundaries(state, journal, execution.as_deref_mut())?;
                    }
                } else if let Some(event) = immediate_completion_event {
                    #[cfg(test)]
                    let dispatch_immediate_completion_timer =
                        phases::begin_boundary_execution_phase(
                            phases::BoundaryExecutionPhase::DispatchImmediateCompletion,
                        );
                    if let Some(execution) = execution.as_deref_mut() {
                        phases::apply_completion_event_into_compact_accounting(
                            state,
                            event,
                            &mut execution.completion,
                            &mut execution.completion_instance,
                            &mut execution.completion_running,
                            &mut execution.completion_accounting,
                            &mut execution.completion_qec_process,
                        )?;
                        apply_reusable_completion_and_append(
                            state,
                            journal,
                            &mut execution.completion,
                            &mut execution.completion_instance,
                            &mut execution.completion_running,
                            &mut execution.completion_accounting,
                            &mut execution.completion_qec_process,
                            &mut execution.compact_completion,
                        )?;
                    } else {
                        let mut completed = completion::complete(state, instance_id)?;
                        completed.consumed.push(event);
                        completed.boundary =
                            BoundaryReason::Event(super::super::EventPhase::Completion);
                        completed.diagnostic_boundaries = vec![completed.boundary.clone()];
                        apply_completion_and_append(state, journal, completed)?;
                    }
                    #[cfg(test)]
                    phases::finish_boundary_execution_phase(dispatch_immediate_completion_timer);
                }

                #[cfg(test)]
                let dispatch_continuation_timer = phases::begin_boundary_execution_phase(
                    phases::BoundaryExecutionPhase::DispatchContinuation,
                );
                if !plan.internally_timed && plan.duration.raw() != 0 {
                    if !order.record_committed_start(state, &candidate)? {
                        #[cfg(test)]
                        if admission::admission_order_transition_profile_tracking_enabled() {
                            let next_order = admission::AdmissionOrder::new(state)?;
                            admission::record_admission_order_rebuild_for_test(
                                &order,
                                &next_order,
                                &candidate,
                                false,
                                false,
                            );
                            order = next_order;
                        } else {
                            order.rebuild(state)?;
                        }
                        #[cfg(not(test))]
                        order.rebuild(state)?;
                        parallel.clear();
                    } else {
                        parallel.retain_live(&order);
                    }
                } else {
                    let continuation_proof = admission_epoch_checkpoint.and_then(|checkpoint| {
                        journal.certify_admission_epoch_continuation(
                            checkpoint,
                            state,
                            candidate.candidate.instance,
                        )
                    });
                    let retained = admission_epoch_continuation_enabled
                        && order.try_record_quiescent_start(
                            state,
                            &candidate,
                            continuation_proof.as_ref(),
                        )?;
                    #[cfg(test)]
                    admission::record_admission_order_continuation_for_test(retained);
                    if retained {
                        parallel.retain_live(&order);
                    } else {
                        #[cfg(test)]
                        if admission::admission_order_transition_profile_tracking_enabled() {
                            let next_order = admission::AdmissionOrder::new(state)?;
                            admission::record_admission_order_rebuild_for_test(
                                &order,
                                &next_order,
                                &candidate,
                                plan.internally_timed,
                                plan.duration.raw() == 0,
                            );
                            order = next_order;
                        } else {
                            order.rebuild(state)?;
                        }
                        #[cfg(not(test))]
                        order.rebuild(state)?;
                        parallel.clear();
                    }
                }
                #[cfg(test)]
                phases::finish_boundary_execution_phase(dispatch_continuation_timer);
                continue;
            }

            let before = runtime.clone();
            let mut after = before.clone();
            after.status = InstanceStatus::Running;
            let job = before.identity.job;
            let scope = before.identity.scope.clone();
            let allocations = plan.operation.allocations().to_vec();
            let structural_binding = structural_binding_provenance(
                state,
                instance_id,
                &plan.lifecycle,
                &plan.guard,
                &allocations,
                &running.allocations,
            )?;
            debug_assert_eq!(structural_binding.is_some(), structural_start);
            let reusing_admission = execution.is_some() && plan.receipt.is_some();
            let mut owned_delta;
            let delta = if reusing_admission {
                let execution = execution
                    .as_deref_mut()
                    .expect("reusable admission requires caller-owned execution");
                action_delta_into(&mut execution.admission, BoundaryReason::PolicyDecision);
                &mut execution.admission
            } else {
                owned_delta = action_delta(BoundaryReason::PolicyDecision);
                &mut owned_delta
            };
            if let Some(event) = event.as_ref() {
                delta.scheduled.push(event.clone());
            }
            let mut timeout_sequence = match event.as_ref() {
                Some(_) => SequenceId(
                    state
                        .next_sequence
                        .0
                        .checked_add(1)
                        .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
                ),
                None => state.next_sequence,
            };
            for timeout in batch_timeouts {
                delta.scheduled.push(ScheduledEvent::new(
                    timeout.at,
                    timeout_sequence,
                    super::super::EventPayload::BatchTimeout(timeout),
                ));
                timeout_sequence = SequenceId(
                    timeout_sequence
                        .0
                        .checked_add(1)
                        .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
                );
            }
            debug_assert_eq!(timeout_sequence, sequence);
            let admission_guard = plan.guard.clone();
            if let Some(edit) = qec_process_edit.as_ref() {
                super::qec::append_reclaimable_buffer_prefix(state, edit, delta)?;
            }
            let admission_operation_index = u64::try_from(delta.resource_operations.len())
                .map_err(|_| EngineV2Error::IdentityOverflow("resource operation index"))?;
            delta.resource_operations.push(plan.operation.into_rich()?);
            delta.started.push(StartedAllocation {
                instance: instance_id,
                operation_index: admission_operation_index,
            });
            if let Some(edit) = qec_process_edit.as_ref() {
                delta.qec_processes.push(edit.clone());
            }
            delta.instances.push(InstanceEdit {
                instance: instance_id,
                before: Some(before),
                after: Some(after),
            });
            delta.ready.push(ReadyEdit {
                instance: instance_id,
                before: Some(candidate.ready.clone()),
                after: None,
            });
            if let AdmissionLifecycle::Acquire(ownership) = &plan.lifecycle {
                let lifecycle = state.program.dqc_lifecycle(template)?;
                let source_queue =
                    candidate
                        .ready
                        .public_queue
                        .ok_or_else(|| EngineV2Error::KernelInvariant {
                            phase: "dispatch",
                            message: "DQC acquire has no source queue identity".to_string(),
                        })?;
                let key = OwnershipKey::in_scope(job, scope.clone(), ownership.device());
                let ownership_guard = admission_guard.ownership.as_ref().ok_or_else(|| {
                    EngineV2Error::KernelInvariant {
                        phase: "dispatch",
                        message: "DQC acquire omitted its prepared ownership guard".to_string(),
                    }
                })?;
                if ownership_guard.key != key || ownership_guard.expected.is_some() {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "dispatch",
                        message: "DQC acquire ownership guard is noncanonical".to_string(),
                    });
                }
                let public_lane = if let Some(lane) =
                    allocations.first().and_then(|allocation| allocation.lane)
                {
                    lane
                } else {
                    state.next_public_ownership_lane(key.device)?
                };
                delta.ownerships.push(OwnershipEdit {
                    key: key.clone(),
                    before: None,
                    after: Some(OwnershipRecord {
                        key,
                        owner_instance: instance_id,
                        acquire_template: lifecycle.acquire,
                        service_templates: lifecycle.services.clone(),
                        release_template: lifecycle.release,
                        template: ownership.clone(),
                        allocations,
                        public_lane,
                        service_queues: std::collections::BTreeMap::from([(
                            lifecycle.services[0],
                            source_queue,
                        )]),
                    }),
                });
            } else if let Some(edit) = protected_service_ownership {
                delta.ownerships.push(edit);
            }
            delta.running.push(RunningEdit {
                instance: instance_id,
                before: None,
                after: Some(running),
            });
            if let admission::AdmissionAction::Preempt { victims } = &plan.action {
                for victim in victims {
                    let victim_running = state.running.0.get(victim).cloned().ok_or_else(|| {
                        EngineV2Error::KernelInvariant {
                            phase: "dispatch",
                            message: format!(
                                "preemption victim {} has no running ownership",
                                victim.0
                            ),
                        }
                    })?;
                    let mut paused_running = victim_running.clone();
                    paused_running.pause_at(state.now)?;
                    delta.ready.push(ReadyEdit {
                        instance: *victim,
                        before: None,
                        after: Some(ReadyEntry::new(*victim, state.now, sequence)),
                    });
                    delta.running.push(RunningEdit {
                        instance: *victim,
                        before: Some(victim_running),
                        after: Some(paused_running),
                    });
                    sequence = SequenceId(
                        sequence
                            .0
                            .checked_add(1)
                            .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
                    );
                }
            }
            if sequence != state.next_sequence {
                delta.sequence = Some(ValueChange::new(state.next_sequence, sequence));
            }
            append_structural_start(state, delta, instance_id, structural_binding)?;
            let retain_admission_order = matches!(plan.lifecycle, AdmissionLifecycle::Service)
                && matches!(&plan.action, admission::AdmissionAction::Admit)
                && !plan.internally_timed
                && plan.duration.raw() != 0
                && !plan.defer_internal_boundary
                && qec_process_edit.is_none()
                && delta.ownerships.is_empty()
                && !structural_start;
            match plan.receipt {
                Some(receipt) if reusing_admission => {
                    apply_reusable_admission_and_append(state, journal, delta, receipt)?;
                }
                Some(receipt) => {
                    let prepared = receipt.seal(std::mem::take(delta))?;
                    super::apply_prepared_and_append(state, journal, prepared)?;
                }
                None if matches!(plan.action, admission::AdmissionAction::Preempt { .. }) => {
                    apply_and_append(state, journal, std::mem::take(delta))?;
                }
                None => {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "dispatch",
                        message: "non-preemptive admission omitted its prepared receipt"
                            .to_string(),
                    });
                }
            }
            if structural_start {
                if let Some(successor) =
                    materialization::promote_structural_ready_head(state, instance_id)?
                {
                    apply_and_append(state, journal, successor)?;
                }
            }

            if plan.internally_timed {
                if !plan.defer_internal_boundary {
                    drain_due_boundaries(state, journal, execution.as_deref_mut())?;
                }
            } else if plan.duration.raw() == 0 {
                let event = event.expect("fixed-duration admission always schedules completion");
                if let Some(execution) = execution.as_deref_mut() {
                    phases::apply_completion_event_into_compact_accounting(
                        state,
                        event,
                        &mut execution.completion,
                        &mut execution.completion_instance,
                        &mut execution.completion_running,
                        &mut execution.completion_accounting,
                        &mut execution.completion_qec_process,
                    )?;
                    apply_reusable_completion_and_append(
                        state,
                        journal,
                        &mut execution.completion,
                        &mut execution.completion_instance,
                        &mut execution.completion_running,
                        &mut execution.completion_accounting,
                        &mut execution.completion_qec_process,
                        &mut execution.compact_completion,
                    )?;
                } else {
                    let mut completed = completion::complete(state, instance_id)?;
                    completed.consumed.push(event);
                    completed.boundary =
                        BoundaryReason::Event(super::super::EventPhase::Completion);
                    completed.diagnostic_boundaries = vec![completed.boundary.clone()];
                    apply_completion_and_append(state, journal, completed)?;
                }
            }
            if retain_admission_order {
                if !order.record_committed_start(state, &candidate)? {
                    order.rebuild(state)?;
                    parallel.clear();
                } else {
                    parallel.retain_live(&order);
                }
            } else {
                order.rebuild(state)?;
                parallel.clear();
            }
        }
        Ok(())
    })();
    if let Some(execution) = execution.as_deref_mut() {
        execution.admission_order = order.into_storage();
    }
    result
}

pub(super) fn qec_decoder_lane(
    state: &super::super::SchedulerState,
    identity: &super::super::LogicalOpId,
    allocations: &[Allocation],
) -> Result<Option<super::super::LaneId>, EngineV2Error> {
    let Some((process, super::super::QecPhase::Decode)) =
        state.program.qec_phase(identity.template)
    else {
        return Ok(None);
    };
    let decoder = state
        .program
        .qec_process(process)
        .ok_or_else(|| EngineV2Error::KernelInvariant {
            phase: "dispatch",
            message: "QEC decode has no immutable process authority".to_string(),
        })?
        .profile
        .binding
        .decoder;
    let mut matches = allocations
        .iter()
        .filter(|allocation| allocation.resource == decoder);
    let allocation = matches
        .next()
        .ok_or_else(|| EngineV2Error::KernelInvariant {
            phase: "dispatch",
            message: "QEC decode omitted its decoder allocation".to_string(),
        })?;
    if matches.next().is_some() {
        return Err(EngineV2Error::KernelInvariant {
            phase: "dispatch",
            message: "QEC decode duplicated its decoder allocation".to_string(),
        });
    }
    allocation.lane.map_or_else(
        || {
            state
                .qec
                .available_decoder_lane(&state.program, identity)
                .map(Some)
        },
        |lane| Ok(Some(lane)),
    )
}

fn drain_due_boundaries(
    state: &mut super::super::SchedulerState,
    journal: &mut BoundaryJournal<'_>,
    mut execution: Option<&mut ReusableKernelExecution>,
) -> Result<(), EngineV2Error> {
    for _ in 0..16 {
        if !phases::apply_due_resource_boundary(state, journal, execution.as_deref_mut())? {
            return Ok(());
        }
    }
    Err(EngineV2Error::KernelInvariant {
        phase: "dispatch",
        message: "same-tick resource boundaries did not quiesce".to_string(),
    })
}
