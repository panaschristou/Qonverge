use super::super::{
    AccountingDelta, Allocation, AllocationId, BatchCompletionAnchorEdit,
    BatchCompletionIssuanceEdit, BatchFormationEdit, BoundaryReason, CompletedAllocation, CursorId,
    EngineV2Error, EventPayload, InstanceBindingEdit, InstanceEdit, InstanceId, InstanceStatus,
    NodeTemplate, OwnershipEdit, ResourceId, RunningEdit, ScheduledEvent, SequenceId,
    StructuralAuthoritySource, StructuralFallbackEdit, StructuralFamilyEdit, TokenId, TraceRecord,
    TransitionDelta, ValueChange, WorkAmount,
};
use super::{
    action_delta_into, CompactCompletionInstanceEndpoint, CompactCompletionRunningEndpoint,
};
use crate::engine_v2::accounting::CompletedRecordAccounting;
use crate::engine_v2::qec::PreparedQecProcessEdit;

pub(super) fn complete(
    state: &super::super::SchedulerState,
    instance: InstanceId,
) -> Result<TransitionDelta, EngineV2Error> {
    let mut delta = TransitionDelta::default();
    complete_into(state, instance, &mut delta)?;
    Ok(delta)
}

pub(super) fn complete_into(
    state: &super::super::SchedulerState,
    instance: InstanceId,
    delta: &mut TransitionDelta,
) -> Result<(), EngineV2Error> {
    delta.reset_reusing_storage();
    if let Err(error) = complete_into_inner(state, instance, delta, None, None, None, None) {
        delta.reset_reusing_storage();
        return Err(error);
    }
    Ok(())
}

pub(super) fn complete_into_compact_accounting(
    state: &super::super::SchedulerState,
    instance: InstanceId,
    delta: &mut TransitionDelta,
    instance_endpoint: &mut Option<CompactCompletionInstanceEndpoint>,
    running_endpoint: &mut Option<CompactCompletionRunningEndpoint>,
    completed_record: &mut Option<CompletedRecordAccounting>,
    prepared_qec_process: &mut Option<PreparedQecProcessEdit>,
) -> Result<(), EngineV2Error> {
    delta.reset_reusing_storage();
    *instance_endpoint = None;
    *running_endpoint = None;
    *completed_record = None;
    *prepared_qec_process = None;
    if let Err(error) = complete_into_inner(
        state,
        instance,
        delta,
        Some(instance_endpoint),
        Some(running_endpoint),
        Some(completed_record),
        Some(prepared_qec_process),
    ) {
        delta.reset_reusing_storage();
        *instance_endpoint = None;
        *running_endpoint = None;
        *completed_record = None;
        *prepared_qec_process = None;
        return Err(error);
    }
    Ok(())
}

fn complete_into_inner(
    state: &super::super::SchedulerState,
    instance: InstanceId,
    delta: &mut TransitionDelta,
    instance_endpoint: Option<&mut Option<CompactCompletionInstanceEndpoint>>,
    running_endpoint: Option<&mut Option<CompactCompletionRunningEndpoint>>,
    completed_record: Option<&mut Option<CompletedRecordAccounting>>,
    prepared_qec_process: Option<&mut Option<PreparedQecProcessEdit>>,
) -> Result<(), EngineV2Error> {
    let runtime = state
        .instances
        .0
        .get(&instance)
        .ok_or(EngineV2Error::UnknownInstance(instance.0))?;
    if runtime.status == InstanceStatus::Completed {
        action_delta_into(
            delta,
            BoundaryReason::Event(super::super::EventPhase::Completion),
        );
        return Ok(());
    }
    if runtime.status != InstanceStatus::Running {
        return Err(EngineV2Error::KernelInvariant {
            phase: "completion",
            message: format!("instance {} is not running", instance.0),
        });
    }
    let running = state
        .running
        .0
        .get(&instance)
        .ok_or_else(|| EngineV2Error::KernelInvariant {
            phase: "completion",
            message: format!("instance {} has no running allocation bundle", instance.0),
        })?;
    if let Some(key) = running.batch_formation {
        state.validate_active_batch_formation(key)?;
    }
    let template = state.program.template(runtime.template)?;
    let qec_trace = state
        .program
        .qec_phase(runtime.template)
        .and_then(|(process, phase)| {
            state
                .program
                .qec_process(process)
                .map(|process| (process.profile.source_ordinal, phase))
        });
    let source_stage = qec_trace.map_or_else(
        || match template {
            NodeTemplate::Operation(operation) => operation.name.as_str(),
            NodeTemplate::Transfer(transfer) => transfer.stage.as_str(),
            NodeTemplate::Acquire(_) => "DQC_ACQUIRE",
            NodeTemplate::Release(_) => "DQC_RELEASE",
            _ => "OPERATION",
        },
        |(_, phase)| phase.public_stage(),
    );
    let stage = if running.batch.as_deref() == Some("DQC_BATCH") {
        "DQC_BATCH"
    } else {
        source_stage
    };
    let owned = match template {
        NodeTemplate::Operation(operation)
            if operation.scheduling.resource == super::super::ResourceClass::Dqc
                && operation.scheduling.demands.is_empty() =>
        {
            let lifecycle = state.program.dqc_lifecycle(runtime.template)?;
            state
                .ownership_records_for_service(&runtime.identity, runtime.template)?
                .into_iter()
                .find(|record| {
                    record.key.authorizes_service_identity(&runtime.identity)
                        && record.service_templates == lifecycle.services
                        && record.acquire_template == lifecycle.acquire
                        && record.release_template == lifecycle.release
                })
        }
        _ => None,
    };
    let trace_allocation = running
        .allocations
        .first()
        .or_else(|| owned.and_then(|record| record.allocations.first()));
    let uses_public_trace = matches!(
        template,
        NodeTemplate::Operation(operation) if operation.scheduling.public_trace.is_some()
    );
    let (allocation, resource, started_at, lane, capacity_units, route_path) =
        if let Some(allocation) = trace_allocation {
            let route_path = state
                .resources
                .route_path(allocation.id)
                .unwrap_or_default();
            let physical_capacity = allocation
                .capacity
                .qubits
                .max(allocation.capacity.lanes)
                .max(1);
            let capacity_units = match template {
                NodeTemplate::Operation(operation) => operation
                    .scheduling
                    .public_trace
                    .as_ref()
                    .map_or(u128::from(physical_capacity), |trace| trace.capacity_units),
                _ => u128::from(physical_capacity),
            };
            (
                allocation.id,
                allocation.resource,
                running.service_started_at.unwrap_or(allocation.started_at),
                allocation.lane.or_else(|| {
                    uses_public_trace
                        .then(|| owned.map(|record| record.public_lane))
                        .flatten()
                }),
                capacity_units,
                route_path,
            )
        } else {
            (
                AllocationId(u64::MAX - instance.0),
                ResourceId(0),
                running.service_started_at.unwrap_or(state.now),
                None,
                0,
                Vec::new(),
            )
        };
    let counts_batch = running.batch_leader && running.batch.as_deref() == Some("DQC_BATCH");
    if let Some(trace) = &running.batch_trace {
        let expected_completion = trace.started_at.checked_add(trace.duration)?;
        if expected_completion != state.now {
            return Err(EngineV2Error::KernelInvariant {
                phase: "completion",
                message: "controller batch completed outside its public service interval"
                    .to_string(),
            });
        }
    }
    let public_queue = running
        .batch_trace
        .as_ref()
        .map(|trace| trace.queue)
        .or(running.public_queue);
    let enqueued_at = public_queue.map_or_else(
        || {
            running
                .allocations
                .iter()
                .map(|allocation| allocation.started_at)
                .min()
                .unwrap_or(started_at)
        },
        |queue| queue.enqueued_at,
    );
    let public_sequence = public_queue.map_or(SequenceId(instance.0), |queue| queue.sequence);
    let started_at = running
        .batch_trace
        .as_ref()
        .map_or(started_at, |trace| trace.started_at);
    let capacity_units = running
        .batch_trace
        .as_ref()
        .map_or(capacity_units, |trace| trace.capacity_units);
    let persistent_buffer = persistent_buffer_allocation(template, &running.allocations)?;
    let completion_allocations = persistent_buffer.as_ref().map_or_else(
        || running.allocations.clone(),
        |buffer| {
            running
                .allocations
                .iter()
                .filter(|allocation| allocation.id != buffer.id)
                .cloned()
                .collect()
        },
    );
    if persistent_buffer.is_some() && completion_allocations.is_empty() {
        return Err(EngineV2Error::KernelInvariant {
            phase: "completion",
            message: "persistent transfer has no independently completable service allocation"
                .to_string(),
        });
    }
    let operation = match running.batch_formation {
        Some(key) => state.resources.plan_complete_atomic_for_batch(
            instance,
            &completion_allocations,
            key.resource,
            key.batch,
            state.now,
        )?,
        None => {
            state
                .resources
                .plan_complete_atomic(instance, &completion_allocations, state.now)?
        }
    };
    let ownership_release = match state.program.template(runtime.template)? {
        NodeTemplate::Release(release) => {
            let lifecycle = state.program.dqc_lifecycle(runtime.template)?;
            let matches = state
                .ownership_records_for_identity(&runtime.identity)?
                .into_iter()
                .filter(|record| {
                    record.key.matches_identity(&runtime.identity)
                        && record.acquire_template == lifecycle.acquire
                        && record.service_templates == lifecycle.services
                        && record.release_template == lifecycle.release
                        && release
                            .ownership
                            .same_contract_ignoring_device(&record.template)
                })
                .cloned()
                .collect::<Vec<_>>();
            let [record] = matches.as_slice() else {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "completion",
                    message: format!(
                        "job {} has {} matching DQC ownership records",
                        runtime.identity.job.0,
                        matches.len()
                    ),
                });
            };
            let record = record.clone();
            let key = record.key.clone();
            let release = state.resources.plan_release_ownership(
                record.owner_instance,
                &record.allocations,
                state.now,
            )?;
            Some((key, record, release))
        }
        _ => None,
    };
    let qec_process_edit = state.qec.plan_phase_completion_with_seed(
        &state.program,
        &runtime.identity,
        state.random_seed_authority,
    )?;
    let fault_terminates_trigger = qec_process_edit.as_ref().is_some_and(|edit| {
        matches!(
            edit.resolved_fault_action(),
            Some(super::super::FaultAction::Retry { .. } | super::super::FaultAction::FailJob)
        )
    });
    let job = runtime.identity.job;
    let (completed_status, completed_remaining_work) = if fault_terminates_trigger {
        (InstanceStatus::Failed, runtime.remaining_work)
    } else {
        (InstanceStatus::Completed, WorkAmount::ZERO)
    };
    action_delta_into(
        delta,
        BoundaryReason::Event(super::super::EventPhase::Completion),
    );
    if let Some(allocation) = persistent_buffer.as_ref() {
        delta
            .qec_buffer_tokens
            .push(state.qec.plan_buffer_token_handoff(
                &state.program,
                &runtime.identity,
                TokenId(runtime.identity.instance),
                allocation.clone(),
            )?);
    }
    let mut structural_continuation = false;
    let mut structural_lifecycle_retired = false;
    let mut structural_terminal_retirement = false;
    if !fault_terminates_trigger {
        if let Some(retirement) = state.structural_recurrence.plan_retire_lifecycle(
            instance,
            &state.structural_families,
            &state.structural_fallbacks,
            &state.program,
        )? {
            structural_lifecycle_retired = true;
            delta
                .structural_recurrences
                .extend(retirement.recurrence_edits);
            delta.structural_lifecycles.push(retirement.lifecycle_edit);
            if let Some(continuation) = retirement.continuation_edit {
                structural_continuation = true;
                delta.structural_continuations.push(continuation);
            }
            if let Some(table) = retirement.completion_table_edit {
                delta.structural_completion_tables.push(table);
            }
            if let Some((family, source)) = retirement.terminal_source {
                structural_terminal_retirement = true;
                let descriptor = match source {
                    StructuralAuthoritySource::Certified => state.structural_families.get(&family),
                    StructuralAuthoritySource::Fallback => state.structural_fallbacks.get(&family),
                }
                .cloned()
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "completion",
                    message: "terminal structural retirement has no family authority".to_string(),
                })?;
                match source {
                    StructuralAuthoritySource::Certified => delta
                        .structural_families
                        .push(StructuralFamilyEdit::remove(descriptor)),
                    StructuralAuthoritySource::Fallback => delta
                        .structural_fallbacks
                        .push(StructuralFallbackEdit::remove(descriptor)),
                }
            }
        }
    }
    delta.resource_operations.push(operation);
    delta.completed.push(CompletedAllocation {
        instance,
        operation_index: 0,
    });
    if let Some(instance_endpoint) = instance_endpoint {
        *instance_endpoint = Some(CompactCompletionInstanceEndpoint::planned(
            runtime,
            completed_status,
            completed_remaining_work,
        )?);
    } else {
        let mut completed = runtime.clone();
        completed.status = completed_status;
        completed.remaining_work = completed_remaining_work;
        delta.instances.push(InstanceEdit {
            instance,
            before: Some(runtime.clone()),
            after: Some(completed),
        });
    }
    if let Some(running_endpoint) = running_endpoint {
        *running_endpoint = Some(CompactCompletionRunningEndpoint::planned(instance));
    } else {
        delta.running.push(RunningEdit {
            instance,
            before: Some(running.clone()),
            after: None,
        });
    }
    if let Some(edit) = qec_process_edit.as_ref() {
        super::qec::append_reclaimable_buffer_prefix(state, edit, delta)?;
    }
    if let Some(key) = running.batch_formation {
        let provenance = state.batch_formations.0.get(&key).cloned().ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "completion",
                message: "controller batch member has no formation provenance".to_string(),
            }
        })?;
        if !provenance.members.contains(&instance) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "completion",
                message: "controller batch provenance omits its completing member".to_string(),
            });
        }
        let has_other_active_member = provenance.members.iter().any(|member| {
            *member != instance
                && state
                    .running
                    .0
                    .get(member)
                    .is_some_and(|entry| entry.batch_formation == Some(key))
        });
        if !has_other_active_member {
            let anchor = state
                .batch_completion_anchors
                .0
                .get(&key)
                .cloned()
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "completion",
                    message: "controller batch has no completion anchor".to_string(),
                })?;
            let issuance = state
                .batch_completion_issuances
                .0
                .get(&key)
                .cloned()
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "completion",
                    message: "controller batch has no completion issuance".to_string(),
                })?;
            delta.batch_formations.push(BatchFormationEdit {
                key,
                before: Some(provenance),
                after: None,
            });
            delta
                .batch_completion_anchors
                .push(BatchCompletionAnchorEdit {
                    key,
                    before: Some(anchor),
                    after: None,
                });
            delta
                .batch_completion_issuances
                .push(BatchCompletionIssuanceEdit {
                    key,
                    before: Some(issuance),
                    after: None,
                });
        }
    }
    if let Some((key, record, release)) = ownership_release {
        delta.resource_operations.push(release);
        delta.ownerships.push(OwnershipEdit {
            key,
            before: Some(record),
            after: None,
        });
    }
    if !matches!(
        template,
        NodeTemplate::Acquire(_) | NodeTemplate::Release(_)
    ) && (running.batch.is_none() || running.batch_leader)
    {
        let mut trace = TraceRecord::new(
            allocation,
            instance,
            job,
            resource,
            stage,
            public_sequence,
            enqueued_at,
            started_at,
            state.now,
            capacity_units,
        )?;
        if running.active_service_ticks != super::super::DurationTick::ZERO
            || running.active_since != running.service_started_at
        {
            if let Some(active_service) = running.active_service_duration_at(state.now)? {
                trace = trace.with_active_service_ticks(active_service)?;
            }
        }
        trace.lane = lane;
        trace.route_path = route_path;
        if matches!(template, NodeTemplate::Transfer(transfer) if transfer.stage.starts_with("QEC_"))
        {
            trace.source = "qec".to_string();
        }
        if let NodeTemplate::Operation(operation) = template {
            if let Some(public) = &operation.scheduling.public_trace {
                trace.source = public.source.clone();
                trace.stage_signature = public.stage_signature.clone();
                trace.resource_label = public
                    .resource_labels
                    .get(&resource)
                    .cloned()
                    .unwrap_or_else(|| public.resource_label.clone());
                trace.task_index = Some(public.task_index);
                if let Some(queue_area_ticks) = public.queue_area_ticks {
                    trace = trace.with_queue_area_ticks(queue_area_ticks)?;
                }
                trace = trace.with_capacity_scale(public.capacity_scale)?;
            }
        }
        if let Some((source_ordinal, phase)) = qec_trace {
            trace.source = "qec".to_string();
            trace.stage_signature = phase.public_stage().to_string();
            trace.task_index = Some(source_ordinal);
        }
        if counts_batch {
            let public =
                running
                    .batch_trace
                    .as_ref()
                    .ok_or_else(|| EngineV2Error::KernelInvariant {
                        phase: "completion",
                        message: "public controller batch leader has no trace descriptor"
                            .to_string(),
                    })?;
            trace.source = public.source.clone();
            trace.stage_signature = public.stage_signature.clone();
            trace.resource_label = public.resource_label.clone();
            trace.task_index = None;
            trace = trace.with_queue_area_ticks(public.queue_area_ticks)?;
            trace = trace.with_capacity_scale(1)?;
            trace = trace.with_batch("DQC_BATCH");
        }
        if let Some(completed_record) = completed_record {
            *completed_record = Some(CompletedRecordAccounting::new(trace)?);
        } else {
            delta.accounting = AccountingDelta::from_completed_record(trace)?;
        }
    }
    if let Some(resource) = state.bound_instance_resource(instance) {
        delta.instance_bindings.push(InstanceBindingEdit {
            instance,
            before: Some(resource),
            after: None,
        });
    }
    let mut sequence = state.next_sequence;
    let mut retry_batches = Vec::new();
    if running.batch_leader {
        if let Some(resource) = running.batch_resource {
            retry_batches.extend(state.resources.batch_timeout_event(resource)?);
        }
    }
    for allocation in &running.allocations {
        retry_batches.extend(
            state
                .resources
                .due_controller_batches(allocation.resource, state.now)?,
        );
    }
    retry_batches.sort_unstable();
    retry_batches.dedup();
    for timeout in retry_batches {
        delta.scheduled.push(ScheduledEvent::new(
            timeout.at,
            sequence,
            EventPayload::BatchTimeout(timeout),
        ));
        sequence = SequenceId(
            sequence
                .0
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
        );
    }
    let mut suppress_default_materialization = false;
    if let Some(edit) = qec_process_edit.as_ref() {
        let recovery =
            super::recovery::plan_completion_recovery(state, &runtime, edit, delta, sequence)?;
        sequence = recovery.sequence;
        suppress_default_materialization = recovery.suppress_default_materialization;
    }
    let cursor = CursorId(u64::from_ne_bytes(job.0.to_ne_bytes()));
    if !suppress_default_materialization
        && (structural_continuation
            || state
                .structural_recurrence
                .lifecycle_has_pending_materialization(instance)
            || state.cursors.0.get(&cursor).is_some_and(|cursor| {
                !cursor.is_complete()
                    && (!structural_lifecycle_retired || structural_terminal_retirement)
            }))
    {
        delta.scheduled.push(ScheduledEvent::new(
            state.now,
            sequence,
            EventPayload::Materialize(instance),
        ));
        sequence = SequenceId(
            sequence
                .0
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
        );
    }
    if sequence != state.next_sequence {
        delta.sequence = Some(ValueChange::new(state.next_sequence, sequence));
    }
    if let Some(edit) = qec_process_edit {
        let planner_issued_only = delta.qec_processes.is_empty();
        #[cfg(test)]
        let retain_authority = !super::reusable::qec_completion_authority_control_enabled();
        #[cfg(not(test))]
        let retain_authority = true;
        if planner_issued_only && retain_authority {
            if let Some(output) = prepared_qec_process {
                *output = Some(PreparedQecProcessEdit::from_canonical_plan(
                    edit,
                    state.program.revision(),
                ));
            } else {
                delta.qec_processes.insert(0, edit);
            }
        } else {
            delta.qec_processes.insert(0, edit);
        }
    }
    Ok(())
}

fn persistent_buffer_allocation(
    template: &NodeTemplate,
    allocations: &[Allocation],
) -> Result<Option<Allocation>, EngineV2Error> {
    let NodeTemplate::Transfer(transfer) = template else {
        return Ok(None);
    };
    let Some(resource) = transfer.persistent_output_buffer else {
        return Ok(None);
    };
    let matches = allocations
        .iter()
        .filter(|allocation| allocation.resource == resource)
        .cloned()
        .collect::<Vec<_>>();
    let [allocation] = matches.as_slice() else {
        return Err(EngineV2Error::KernelInvariant {
            phase: "completion",
            message: format!(
                "persistent transfer has {} allocations on buffer {}",
                matches.len(),
                resource.0
            ),
        });
    };
    Ok(Some(allocation.clone()))
}
