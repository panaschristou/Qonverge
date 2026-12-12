#[cfg(test)]
use super::super::{
    begin_generic_delta_preflight_profile, finish_generic_delta_preflight_profile,
    record_scheduler_preflight_footprint,
};
use super::super::{
    delta_invariant, preflight_change, preflight_map_edits, projected_edit_value,
    source_queue_matches_ownership_claim, source_queue_matches_runtime, AllocationId, BTreeMap,
    BTreeSet, DurationTick, EngineV2Error, InstanceId, InstanceStatus, NodeTemplate,
    PreflightedExecutableIndexes, PreflightedScalarState, PreflightedStateDelta,
    PreparedAdmissionReceipt, PreparedKernelCommit, PreparedKernelTransactionKind,
    PublicQueueOrigin, ReadyEntry, RunningEntry, RuntimeInstance, ScheduledEvent, SchedulerState,
    SequenceId, TracePlan, TransitionDelta, ValueChange,
};
use crate::engine_v2::accounting::AccountingDelta;
use crate::engine_v2::scheduler::delta::BoundaryReason;

impl SchedulerState {
    pub(in crate::engine_v2::scheduler) fn prepare_kernel_transaction_commit(
        &self,
        delta: &TransitionDelta,
        kind: PreparedKernelTransactionKind,
    ) -> Result<PreparedKernelCommit, EngineV2Error> {
        let scheduler_choice_authority = self.scheduler_choice_authority_edit(delta, true)?;
        if let Some(change) = &delta.instance_frontier {
            if change.after < change.before {
                return Err(delta_invariant("instance frontier change regresses"));
            }
            preflight_change(&self.next_instance, change, true, "instance frontier")?;
        }
        self.preflight_events(delta, true, false)?;
        self.preflight_sequence(delta, true)?;
        let executable_indexes = self.preflight_executable_indexes(delta, true)?;
        self.preflight_diagnostics(delta, true)?;
        let (trace_plan, running_allocations, ownership_allocations) = match kind {
            PreparedKernelTransactionKind::Completion => {
                self.qec
                    .preflight_edits(&self.program, &delta.qec_processes, true)?;
                self.qec.preflight_buffer_token_edits(
                    &self.program,
                    &delta.qec_buffer_tokens,
                    true,
                )?;
                let running_allocations = self.projected_running_allocation_count(delta, true)?;
                let ownership_allocations =
                    self.projected_ownership_allocation_count(delta, true)?;
                let qec_buffer_allocations = self.qec.projected_buffer_allocation_count(
                    &self.program,
                    &delta.qec_buffer_tokens,
                    true,
                )?;
                let mut resource_allocations = self.resources.allocation_count();
                for operation in &delta.resource_operations {
                    resource_allocations =
                        operation.update_allocation_count(resource_allocations, true)?;
                }
                let runtime_allocations = self.checked_scalar_allocation_count(
                    running_allocations,
                    ownership_allocations,
                    qec_buffer_allocations,
                )?;
                if resource_allocations != runtime_allocations {
                    return Err(delta_invariant(
                        "prepared kernel transaction resource allocations diverge from runtime ownership",
                    ));
                }
                self.accounting
                    .preflight_apply_known_valid(&delta.accounting)?;
                (
                    self.trace.plan_known_valid_delta(&delta.accounting, true)?,
                    running_allocations,
                    ownership_allocations,
                )
            }
            PreparedKernelTransactionKind::Materialization => {
                if !delta.resource_operations.is_empty()
                    || !delta.running.is_empty()
                    || !delta.ownerships.is_empty()
                    || !delta.qec_processes.is_empty()
                    || !delta.qec_buffer_tokens.is_empty()
                    || delta.accounting != AccountingDelta::default()
                {
                    return Err(delta_invariant(
                        "prepared materialization has an unsupported commit prerequisite",
                    ));
                }
                (
                    TracePlan::default(),
                    self.running_allocation_count,
                    self.ownership_allocation_count,
                )
            }
        };
        let preflighted = PreflightedStateDelta::scalar(
            trace_plan,
            PreflightedScalarState::new(
                executable_indexes,
                scheduler_choice_authority,
                running_allocations,
                ownership_allocations,
            ),
            true,
        );
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| match kind {
            PreparedKernelTransactionKind::Completion => {
                footprint.prepared_completion_preflights += 1;
                footprint.prepared_completion_consumed_events += delta.consumed.len();
                footprint.prepared_completion_scheduled_events += delta.scheduled.len();
                footprint.prepared_completion_scheduled_batch_timeouts += delta
                    .scheduled
                    .iter()
                    .filter(|event| {
                        matches!(
                            event.payload,
                            crate::engine_v2::EventPayload::BatchTimeout(_)
                        )
                    })
                    .count();
                footprint.prepared_completion_scheduled_materializations += delta
                    .scheduled
                    .iter()
                    .filter(|event| {
                        matches!(
                            event.payload,
                            crate::engine_v2::EventPayload::Materialize(_)
                        )
                    })
                    .count();
                footprint.prepared_completion_resource_operations +=
                    delta.resource_operations.len();
                footprint.prepared_completion_qec_process_edits += delta.qec_processes.len();
                footprint.prepared_completion_qec_buffer_token_edits +=
                    delta.qec_buffer_tokens.len();
                footprint.prepared_completion_structural_edits += delta
                    .structural_families
                    .len()
                    .saturating_add(delta.structural_fallbacks.len())
                    .saturating_add(delta.structural_completion_tables.len())
                    .saturating_add(delta.structural_recurrences.len())
                    .saturating_add(delta.structural_lifecycles.len())
                    .saturating_add(delta.structural_continuations.len())
                    .saturating_add(delta.structural_sticky_bindings.len());
                footprint.prepared_completion_batch_edits += delta
                    .batch_formations
                    .len()
                    .saturating_add(delta.batch_completion_anchors.len())
                    .saturating_add(delta.batch_completion_issuances.len())
                    .saturating_add(delta.batch_completion_dependencies.len());
                footprint.prepared_completion_ownership_edits += delta.ownerships.len();
                footprint.prepared_completion_instance_binding_edits +=
                    delta.instance_bindings.len();
                footprint.prepared_completion_accounting_trace_spans +=
                    delta.accounting.trace_spans.len();
            }
            PreparedKernelTransactionKind::Materialization => {
                footprint.prepared_materialization_preflights += 1;
            }
        });
        Ok(match kind {
            PreparedKernelTransactionKind::Completion => {
                PreparedKernelCommit::new(self, preflighted)
            }
            PreparedKernelTransactionKind::Materialization => {
                PreparedKernelCommit::sealed_materialization(self, preflighted)
            }
        })
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_preemptive_lifecycle_delta(
        &self,
        delta: &TransitionDelta,
    ) -> Result<(), EngineV2Error> {
        let transition_at = delta.time.as_ref().map_or(self.now, |change| change.after);
        let mut expected_preemptions = BTreeMap::<AllocationId, usize>::new();
        let mut expected_resumes = BTreeMap::<(InstanceId, AllocationId), usize>::new();

        for operation in &delta.resource_operations {
            if operation.is_preemption() {
                for allocation in operation.preempted_allocations() {
                    let count = expected_preemptions.entry(*allocation).or_default();
                    *count = count.checked_add(1).ok_or(EngineV2Error::IdentityOverflow(
                        "preemptive lifecycle count",
                    ))?;
                }
            }
            if operation.is_resume() {
                let instance = operation
                    .instance()
                    .ok_or_else(|| delta_invariant("resume operation has no canonical instance"))?;
                let allocation_ids = operation
                    .allocations()
                    .iter()
                    .map(|allocation| allocation.id)
                    .collect::<Vec<_>>();
                if allocation_ids.as_slice() != operation.resumed_allocations() {
                    return Err(delta_invariant(
                        "resume operation allocation bundle diverges from its outcome",
                    ));
                }
                for allocation in operation.resumed_allocations() {
                    let count = expected_resumes.entry((instance, *allocation)).or_default();
                    *count = count
                        .checked_add(1)
                        .ok_or(EngineV2Error::IdentityOverflow("resume lifecycle count"))?;
                }
            }
        }

        let mut actual_preemptions = BTreeMap::<AllocationId, usize>::new();
        let mut actual_resumes = BTreeMap::<(InstanceId, AllocationId), usize>::new();
        let mut pauses_by_instance = BTreeMap::<InstanceId, usize>::new();
        let mut resumes_by_instance = BTreeMap::<InstanceId, usize>::new();
        let mut admissions_by_instance = BTreeMap::<InstanceId, usize>::new();

        for edit in &delta.running {
            match (&edit.before, &edit.after) {
                (None, Some(_)) => {
                    let count = admissions_by_instance.entry(edit.instance).or_default();
                    *count = count
                        .checked_add(1)
                        .ok_or(EngineV2Error::IdentityOverflow("running admission count"))?;
                }
                (Some(before), Some(after))
                    if before.active_since.is_some() && after.active_since.is_none() =>
                {
                    let mut expected = before.clone();
                    expected.pause_at(transition_at)?;
                    if expected != *after || before.allocations.is_empty() {
                        return Err(delta_invariant(
                            "preemption running edit is not the exact active-time transition",
                        ));
                    }
                    let count = pauses_by_instance.entry(edit.instance).or_default();
                    *count = count
                        .checked_add(1)
                        .ok_or(EngineV2Error::IdentityOverflow("running pause count"))?;
                    for allocation in &before.allocations {
                        let count = actual_preemptions.entry(allocation.id).or_default();
                        *count = count.checked_add(1).ok_or(EngineV2Error::IdentityOverflow(
                            "preempted allocation count",
                        ))?;
                    }
                }
                (Some(before), Some(after))
                    if before.active_since.is_none() && after.active_since.is_some() =>
                {
                    let mut expected = before.clone();
                    expected.resume_at(transition_at)?;
                    if expected != *after || before.allocations.is_empty() {
                        return Err(delta_invariant(
                            "resume running edit is not the exact active-time transition",
                        ));
                    }
                    let count = resumes_by_instance.entry(edit.instance).or_default();
                    *count = count
                        .checked_add(1)
                        .ok_or(EngineV2Error::IdentityOverflow("running resume count"))?;
                    for allocation in &before.allocations {
                        let count = actual_resumes
                            .entry((edit.instance, allocation.id))
                            .or_default();
                        *count = count
                            .checked_add(1)
                            .ok_or(EngineV2Error::IdentityOverflow("resumed allocation count"))?;
                    }
                }
                (Some(before), Some(after))
                    if before.active_since != after.active_since
                        || before.active_service_ticks != after.active_service_ticks =>
                {
                    return Err(delta_invariant(
                        "running active-time journal changed without preempt or resume authority",
                    ));
                }
                _ => {}
            }
        }

        if actual_preemptions != expected_preemptions {
            return Err(delta_invariant(
                "preemption resource outcome diverges from running active-time journals",
            ));
        }
        if actual_resumes != expected_resumes {
            return Err(delta_invariant(
                "resume resource outcome diverges from running active-time journals",
            ));
        }

        let lifecycle_instances = pauses_by_instance
            .keys()
            .chain(resumes_by_instance.keys())
            .copied()
            .collect::<BTreeSet<_>>();
        for instance in lifecycle_instances {
            let ready_additions = delta
                .ready
                .iter()
                .filter(|edit| {
                    edit.instance == instance && edit.before.is_none() && edit.after.is_some()
                })
                .collect::<Vec<_>>();
            if ready_additions.iter().any(|edit| {
                edit.after
                    .as_ref()
                    .is_none_or(|ready| ready.enqueued_at != transition_at)
            }) {
                return Err(delta_invariant(
                    "preemption policy-frontier insertion has the wrong transition tick",
                ));
            }
            let ready_removals = delta
                .ready
                .iter()
                .filter(|edit| {
                    edit.instance == instance && edit.before.is_some() && edit.after.is_none()
                })
                .count();
            let pause_count = pauses_by_instance.get(&instance).copied().unwrap_or(0);
            let resume_count = resumes_by_instance.get(&instance).copied().unwrap_or(0);
            let admission_count = admissions_by_instance.get(&instance).copied().unwrap_or(0);
            let expected_removals = resume_count.checked_add(admission_count).ok_or(
                EngineV2Error::IdentityOverflow("policy-frontier removal count"),
            )?;
            if ready_additions.len() != pause_count || ready_removals != expected_removals {
                return Err(delta_invariant(
                    "preemptive active-time journals diverge from the policy frontier",
                ));
            }
        }
        Ok(())
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_delta(
        &self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<PreflightedStateDelta, EngineV2Error> {
        self.preflight_delta_exhaustive(delta, applying)
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_prepared_admission_delta(
        &self,
        delta: &TransitionDelta,
        receipt: &PreparedAdmissionReceipt,
        operation_index: usize,
    ) -> Result<PreflightedStateDelta, EngineV2Error> {
        delta.validate_canonical_structure()?;
        let scheduler_choice_authority = self.scheduler_choice_authority_edit(delta, true)?;
        self.preflight_structural_family_edits(delta, true)?;
        let [instance_edit] = delta.instances.as_slice() else {
            return Err(delta_invariant(
                "prepared admission requires one instance edit",
            ));
        };
        let [ready_edit] = delta.ready.as_slice() else {
            return Err(delta_invariant(
                "prepared admission requires one ready edit",
            ));
        };
        let [running_edit] = delta.running.as_slice() else {
            return Err(delta_invariant(
                "prepared admission requires one running edit",
            ));
        };
        let [started] = delta.started.as_slice() else {
            return Err(delta_invariant(
                "prepared admission requires one start report",
            ));
        };
        let Some(operation) = delta.resource_operations.get(operation_index) else {
            return Err(delta_invariant(
                "prepared admission requires its resource transaction",
            ));
        };
        if delta
            .resource_operations
            .iter()
            .enumerate()
            .any(|(index, operation)| index != operation_index && !operation.is_buffer_claim())
        {
            return Err(delta_invariant(
                "prepared admission has a non-claim auxiliary resource transaction",
            ));
        }
        let operation_index = u64::try_from(operation_index)
            .map_err(|_| EngineV2Error::IdentityOverflow("resource operation index"))?;
        let instance = receipt.instance();
        let (Some(before), Some(after)) = (&instance_edit.before, &instance_edit.after) else {
            return Err(delta_invariant(
                "prepared admission requires owned instance endpoints",
            ));
        };
        let (Some(ready), None) = (&ready_edit.before, &ready_edit.after) else {
            return Err(delta_invariant(
                "prepared admission must remove one ready endpoint",
            ));
        };
        let (None, Some(running)) = (&running_edit.before, &running_edit.after) else {
            return Err(delta_invariant(
                "prepared admission must create one running endpoint",
            ));
        };
        if instance_edit.instance != instance
            || ready_edit.instance != instance
            || running_edit.instance != instance
            || started.instance != instance
            || started.operation_index != operation_index
            || before.id != instance
            || after.id != instance
            || ready.instance != instance
            || running.instance != instance
            || before.status != InstanceStatus::Queued
            || after.status != InstanceStatus::Running
            || !after.is_canonical_transition_from(before)
            || !operation.matches_admission(instance, operation.allocations())
        {
            return Err(delta_invariant(
                "prepared admission lifecycle endpoints are noncanonical",
            ));
        }
        if (receipt.is_batch() && running.service_started_at.is_some())
            || (!receipt.is_batch() && running.service_started_at != Some(self.now))
            || running.batch.is_some()
            || running.batch_leader
            || running.batch_resource.is_some()
            || running.batch_formation.is_some()
            || running.batch_trace.is_some()
            || running
                .allocations
                .iter()
                .any(|allocation| allocation.instance != instance)
        {
            return Err(delta_invariant(
                "prepared admission running endpoint is noncanonical",
            ));
        }

        preflight_map_edits(
            &self.instances.0,
            &delta.instances,
            true,
            "instance",
            |edit| edit.instance,
            |edit, _| (&edit.before, &edit.after),
        )?;
        preflight_map_edits(
            &self.ready.0,
            &delta.ready,
            true,
            "ready",
            |edit| edit.instance,
            |edit, _| (&edit.before, &edit.after),
        )?;
        preflight_map_edits(
            &self.running.0,
            &delta.running,
            true,
            "running",
            |edit| edit.instance,
            |edit, _| (&edit.before, &edit.after),
        )?;
        preflight_map_edits(
            &self.ownerships.0,
            &delta.ownerships,
            true,
            "ownership",
            |edit| edit.key.clone(),
            |edit, _| (&edit.before, &edit.after),
        )?;
        let executable_indexes =
            self.preflight_prepared_admission_executable_indexes(delta, before, ready, running)?;

        self.validate_runtime_instance(instance, after)?;
        let binding = self.instance_bindings.get(&instance).copied();
        self.validate_instance_binding(after, binding, |identity, base| {
            self.bound_resource_in_scope(identity.job, &identity.scope, base)
        })?;
        self.preflight_prepared_ready_endpoint(before, ready)?;
        self.preflight_prepared_ownership(delta, receipt, before, ready, running, operation)?;
        self.preflight_prepared_events(delta, receipt)?;
        self.events
            .preflight_transition(&delta.scheduled, &delta.consumed, true)?;
        if delta.resource_operations.len() > 1 {
            let resource_operations = delta.resource_operations.iter().collect::<Vec<_>>();
            self.resources
                .preflight_bundle_operation_chain(&resource_operations, false, true)?;
        }

        let running_allocations = self.projected_running_allocation_count(delta, true)?;
        let ownership_allocations = self.projected_ownership_allocation_count(delta, true)?;
        let qec_buffer_allocations = self.qec.projected_buffer_allocation_count(
            &self.program,
            &delta.qec_buffer_tokens,
            true,
        )?;
        let mut resource_allocations = self.resources.allocation_count();
        for operation in &delta.resource_operations {
            resource_allocations = operation.update_allocation_count(resource_allocations, true)?;
        }
        if resource_allocations
            != running_allocations
                .checked_add(ownership_allocations)
                .and_then(|count| count.checked_add(qec_buffer_allocations))
                .ok_or(EngineV2Error::IdentityOverflow(
                    "prepared admission allocation count",
                ))?
        {
            return Err(delta_invariant(
                "prepared admission resource allocations diverge from runtime ownership",
            ));
        }

        self.preflight_diagnostics(delta, true)?;
        self.accounting
            .preflight_apply_known_valid(&delta.accounting)?;
        let trace_plan = self.trace.plan_known_valid_delta(&delta.accounting, true)?;
        Ok(PreflightedStateDelta::scalar(
            trace_plan,
            PreflightedScalarState::new(
                executable_indexes,
                scheduler_choice_authority,
                running_allocations,
                ownership_allocations,
            ),
            true,
        ))
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_prepared_ready_endpoint(
        &self,
        instance: &RuntimeInstance,
        ready: &ReadyEntry,
    ) -> Result<(), EngineV2Error> {
        if ready.enqueued_at > self.now || ready.queue_sequence >= self.next_sequence {
            return Err(delta_invariant(
                "prepared scalar ready endpoint is outside the sequence frontier",
            ));
        }
        let Some(queue) = ready.public_queue else {
            return Ok(());
        };
        if self.next_queue_sequence.0 == 0
            || queue.sequence >= self.next_queue_sequence
            || queue.enqueued_at != ready.enqueued_at
            || !source_queue_matches_runtime(
                queue,
                instance,
                self.public_source_template(instance)?,
            )
        {
            return Err(delta_invariant(
                "prepared scalar public ready endpoint is noncanonical",
            ));
        }
        Ok(())
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_prepared_events(
        &self,
        delta: &TransitionDelta,
        receipt: &PreparedAdmissionReceipt,
    ) -> Result<(), EngineV2Error> {
        if receipt.is_batch() {
            if !receipt.internally_timed() {
                return Err(delta_invariant(
                    "prepared batch admission is not internally timed",
                ));
            }
            let mut sequence = self.next_sequence;
            let mut expected = Vec::with_capacity(receipt.newly_issued_batch_timeouts().len());
            for timeout in receipt.newly_issued_batch_timeouts() {
                if timeout.at < self.now {
                    return Err(delta_invariant(
                        "prepared batch timeout precedes the scheduler frontier",
                    ));
                }
                expected.push(ScheduledEvent::new(
                    timeout.at,
                    sequence,
                    crate::engine_v2::EventPayload::BatchTimeout(*timeout),
                ));
                sequence = SequenceId(
                    sequence
                        .0
                        .checked_add(1)
                        .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
                );
            }
            let expected_sequence = (sequence != self.next_sequence)
                .then(|| ValueChange::new(self.next_sequence, sequence));
            if delta.scheduled != expected
                || delta.sequence != expected_sequence
                || delta
                    .scheduled
                    .iter()
                    .any(|event| self.events.contains(event))
            {
                return Err(delta_invariant(
                    "prepared batch timeout endpoint is noncanonical",
                ));
            }
            return Ok(());
        }
        if receipt.internally_timed() {
            if !delta.scheduled.is_empty() || delta.sequence.is_some() {
                return Err(delta_invariant(
                    "internally timed prepared admission issued a completion event",
                ));
            }
            return Ok(());
        }
        let completion_at = self.now.checked_add(receipt.duration())?;
        let expected = ScheduledEvent::new(
            completion_at,
            self.next_sequence,
            crate::engine_v2::EventPayload::Complete(receipt.instance()),
        );
        let next_sequence = SequenceId(
            self.next_sequence
                .0
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("event sequence"))?,
        );
        if delta.scheduled.as_slice() != std::slice::from_ref(&expected)
            || delta.sequence.as_ref() != Some(&ValueChange::new(self.next_sequence, next_sequence))
            || self.events.contains(&expected)
            || self.events.completion_keys(receipt.instance()).is_some()
        {
            return Err(delta_invariant(
                "prepared scalar completion endpoint is noncanonical",
            ));
        }
        Ok(())
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_prepared_ownership(
        &self,
        delta: &TransitionDelta,
        receipt: &PreparedAdmissionReceipt,
        instance: &RuntimeInstance,
        ready: &ReadyEntry,
        running: &RunningEntry,
        operation: &crate::engine_v2::ResourceTransaction,
    ) -> Result<(), EngineV2Error> {
        self.preflight_prepared_ownership_operands(
            &delta.ownerships,
            &delta.structural_lifecycles,
            receipt,
            instance,
            ready,
            running,
            operation.allocations(),
        )
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_prepared_ownership_operands(
        &self,
        ownerships: &[crate::engine_v2::OwnershipEdit],
        structural_lifecycles: &[crate::engine_v2::StructuralLifecycleEdit],
        receipt: &PreparedAdmissionReceipt,
        instance: &RuntimeInstance,
        ready: &ReadyEntry,
        running: &RunningEntry,
        allocations: &[crate::engine_v2::Allocation],
    ) -> Result<(), EngineV2Error> {
        let guard = receipt.guard().ownership.as_ref();
        match receipt.template_snapshot() {
            NodeTemplate::Acquire(acquire) => {
                let lifecycle = receipt.lifecycle_snapshot().ok_or_else(|| {
                    delta_invariant("prepared acquire omitted lifecycle authority")
                })?;
                let Some(guard) = guard else {
                    return Err(delta_invariant(
                        "prepared acquire omitted ownership authority",
                    ));
                };
                let [edit] = ownerships else {
                    return Err(delta_invariant(
                        "prepared acquire requires one ownership creation",
                    ));
                };
                let (None, Some(record)) = (&edit.before, &edit.after) else {
                    return Err(delta_invariant(
                        "prepared acquire ownership endpoints are noncanonical",
                    ));
                };
                let source_queue = ready.public_queue.ok_or_else(|| {
                    delta_invariant("prepared acquire has no source queue identity")
                })?;
                let expected_queues = BTreeMap::from([(
                    *lifecycle.services.first().ok_or_else(|| {
                        delta_invariant("prepared acquire lifecycle has no service endpoint")
                    })?,
                    source_queue,
                )]);
                if guard.expected.is_some()
                    || edit.key != guard.key
                    || record.key != guard.key
                    || record.owner_instance != receipt.instance()
                    || record.acquire_template != lifecycle.acquire
                    || record.service_templates != lifecycle.services
                    || record.release_template != lifecycle.release
                    || !acquire
                        .ownership
                        .same_contract_ignoring_device(&record.template)
                    || record.template.device() != guard.key.device
                    || record.allocations != allocations
                    || record.service_queues != expected_queues
                    || allocations
                        .first()
                        .and_then(|allocation| allocation.lane)
                        .is_some_and(|lane| lane != record.public_lane)
                    || !running.allocations.is_empty()
                    || running.public_queue != ready.public_queue
                {
                    return Err(delta_invariant(
                        "prepared acquire ownership creation is noncanonical",
                    ));
                }
            }
            NodeTemplate::Operation(template)
                if template.scheduling.resource == crate::engine_v2::ResourceClass::Dqc
                    && template.scheduling.demands.is_empty() =>
            {
                let lifecycle = receipt.lifecycle_snapshot().ok_or_else(|| {
                    delta_invariant("prepared protected service omitted lifecycle authority")
                })?;
                let Some(guard) = guard else {
                    return Err(delta_invariant(
                        "prepared protected service omitted ownership authority",
                    ));
                };
                let expected = guard.expected.as_ref().ok_or_else(|| {
                    delta_invariant("prepared protected service has no ownership endpoint")
                })?;
                if !guard.key.authorizes_service_identity(&instance.identity)
                    || expected.key != guard.key
                    || expected.acquire_template != lifecycle.acquire
                    || expected.service_templates != lifecycle.services
                    || expected.release_template != lifecycle.release
                {
                    return Err(delta_invariant(
                        "prepared protected service ownership authority is noncanonical",
                    ));
                }
                let mut projected_ownership = expected.clone();
                let queue = if let Some(queue) = expected.service_queues.get(&instance.template) {
                    if !ownerships.is_empty() {
                        return Err(delta_invariant(
                            "prepared protected service rewrote an existing queue alias",
                        ));
                    }
                    *queue
                } else {
                    let queue = ready.public_queue.ok_or_else(|| {
                        delta_invariant("prepared protected service has no source queue identity")
                    })?;
                    let [edit] = ownerships else {
                        return Err(delta_invariant(
                            "prepared protected service omitted queue alias creation",
                        ));
                    };
                    projected_ownership
                        .service_queues
                        .insert(instance.template, queue);
                    if edit.key != guard.key
                        || edit.before.as_ref() != Some(expected)
                        || edit.after.as_ref() != Some(&projected_ownership)
                    {
                        return Err(delta_invariant(
                            "prepared protected service queue alias edit is noncanonical",
                        ));
                    }
                    queue
                };
                if running.public_queue != Some(queue) {
                    return Err(delta_invariant(
                        "prepared protected service running queue alias is noncanonical",
                    ));
                }
                if !running.allocations.is_empty() {
                    return Err(delta_invariant(
                        "prepared protected service carried direct allocations",
                    ));
                }
                let PublicQueueOrigin::Source(origin) = queue.origin else {
                    return Err(delta_invariant(
                        "prepared protected service queue has no source origin",
                    ));
                };
                let enqueue_runtime =
                    self.instances
                        .0
                        .get(&origin.enqueue_instance)
                        .ok_or_else(|| {
                            delta_invariant(
                                "prepared protected service queue origin runtime is missing",
                            )
                        })?;
                let structural_coordinate_authority = self
                    .structural_recurrence
                    .projected_lifecycle(structural_lifecycles, instance.id, true)?
                    .is_some();
                if !source_queue_matches_ownership_claim(
                    queue,
                    instance,
                    &projected_ownership,
                    enqueue_runtime,
                    structural_coordinate_authority,
                ) {
                    return Err(delta_invariant(
                        "prepared protected service queue ownership claim is noncanonical",
                    ));
                }
            }
            NodeTemplate::Release(_) => {
                if guard.and_then(|guard| guard.expected.as_ref()).is_none()
                    || !ownerships.is_empty()
                    || running.allocations != allocations
                    || running.public_queue != ready.public_queue
                {
                    return Err(delta_invariant(
                        "prepared release ownership authority is noncanonical",
                    ));
                }
            }
            _ => {
                if guard.is_some()
                    || !ownerships.is_empty()
                    || running.allocations != allocations
                    || running.public_queue != ready.public_queue
                {
                    return Err(delta_invariant(
                        "prepared scalar service ownership endpoints are noncanonical",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_delta_exhaustive(
        &self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<PreflightedStateDelta, EngineV2Error> {
        self.preflight_delta_with_scope(delta, applying, true, true)
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_known_applied_rollback(
        &self,
        delta: &TransitionDelta,
    ) -> Result<PreflightedStateDelta, EngineV2Error> {
        self.preflight_delta_with_scope(delta, false, false, true)
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_known_applied_rollback_with_trace_plan(
        &self,
        delta: &TransitionDelta,
        trace_plan: TracePlan,
    ) -> Result<PreflightedStateDelta, EngineV2Error> {
        self.preflight_delta_with_scope_and_trace_plan(delta, false, false, true, Some(trace_plan))
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_kernel_planned_delta(
        &self,
        delta: &TransitionDelta,
    ) -> Result<PreflightedStateDelta, EngineV2Error> {
        if let Some(preflighted) = self.preflight_compiled_resource_advance(delta)? {
            return Ok(preflighted);
        }
        let preflighted = self.preflight_delta_with_scope(delta, true, false, false)?;
        let (running_allocations, ownership_allocations) =
            preflighted
                .scalar_allocation_counts()
                .ok_or_else(|| delta_invariant("scalar preflight receipt is missing"))?;
        let mut resource_allocations = self.resources.allocation_count();
        for operation in &delta.resource_operations {
            resource_allocations = operation.update_allocation_count(resource_allocations, true)?;
        }
        let qec_buffer_allocations = self.qec.projected_buffer_allocation_count(
            &self.program,
            &delta.qec_buffer_tokens,
            true,
        )?;
        let runtime_allocations = self.checked_scalar_allocation_count(
            running_allocations,
            ownership_allocations,
            qec_buffer_allocations,
        )?;
        if resource_allocations != runtime_allocations {
            return Err(delta_invariant(
                "kernel planned resource allocations diverge from runtime ownership",
            ));
        }
        Ok(preflighted)
    }

    fn preflight_compiled_resource_advance(
        &self,
        delta: &TransitionDelta,
    ) -> Result<Option<PreflightedStateDelta>, EngineV2Error> {
        let TransitionDelta {
            boundary,
            diagnostic_boundaries,
            canonical_lifecycle_spans,
            scheduler_choice_authority: _,
            time,
            instance_frontier,
            sequence,
            queue_sequence,
            topology_epoch,
            scheduled,
            consumed,
            compact_event_sequences,
            resource_operations,
            started,
            completed,
            instances,
            ready,
            running,
            cursors,
            structural_families,
            structural_fallbacks,
            structural_completion_tables,
            structural_recurrences,
            structural_lifecycles,
            structural_continuations,
            structural_sticky_bindings,
            ownerships,
            batch_formations,
            batch_completion_anchors,
            batch_completion_issuances,
            batch_completion_dependencies,
            resource_bindings,
            instance_bindings,
            qec_processes,
            qec_buffer_tokens,
            accounting,
        } = delta;
        let [operation] = resource_operations.as_slice() else {
            return Ok(None);
        };
        if boundary != &BoundaryReason::ResourceInternal || operation.advance_frontier().is_none() {
            return Ok(None);
        }
        if diagnostic_boundaries.as_slice() != [BoundaryReason::ResourceInternal]
            || !canonical_lifecycle_spans.is_empty()
            || instance_frontier.is_some()
            || sequence.is_some()
            || queue_sequence.is_some()
            || topology_epoch.is_some()
            || !scheduled.is_empty()
            || !consumed.is_empty()
            || !compact_event_sequences.is_empty()
            || !started.is_empty()
            || !completed.is_empty()
            || !instances.is_empty()
            || !ready.is_empty()
            || !running.is_empty()
            || !cursors.is_empty()
            || !structural_families.is_empty()
            || !structural_fallbacks.is_empty()
            || !structural_completion_tables.is_empty()
            || !structural_recurrences.is_empty()
            || !structural_lifecycles.is_empty()
            || !structural_continuations.is_empty()
            || !structural_sticky_bindings.is_empty()
            || !ownerships.is_empty()
            || !batch_formations.is_empty()
            || !batch_completion_anchors.is_empty()
            || !batch_completion_issuances.is_empty()
            || !batch_completion_dependencies.is_empty()
            || !resource_bindings.is_empty()
            || !instance_bindings.is_empty()
            || !qec_processes.is_empty()
            || !qec_buffer_tokens.is_empty()
            || delta.scheduler_choice_authority_steps()? != 1
        {
            return Ok(None);
        }

        let (resource_before, resource_after) = operation
            .advance_frontier()
            .expect("advance shape was checked above");
        let elapsed = match time {
            Some(change) => {
                let elapsed = change.after.checked_duration_since(change.before)?;
                preflight_change(&self.now, change, true, "time")?;
                if (resource_before, resource_after) != (change.before, change.after) {
                    return Err(delta_invariant(
                        "resource advance frontier diverges from scheduler time",
                    ));
                }
                elapsed
            }
            None => {
                if (resource_before, resource_after) != (self.now, self.now) {
                    return Err(delta_invariant(
                        "same-tick resource advance diverges from scheduler time",
                    ));
                }
                DurationTick::ZERO
            }
        };
        let active_resources = if elapsed == DurationTick::ZERO {
            Vec::new()
        } else {
            self.resources.active_capacity_resources()?
        };
        let active_resource_wall = if active_resources.is_empty() {
            BTreeMap::new()
        } else {
            BTreeMap::from([(active_resources, elapsed.raw())])
        };
        let expected_accounting = AccountingDelta {
            elapsed,
            active_resource_wall,
            ..AccountingDelta::default()
        };
        if accounting != &expected_accounting {
            return Err(delta_invariant(
                "resource advance accounting diverges from elapsed time and active resources",
            ));
        }

        let scheduler_choice_authority = self.scheduler_choice_authority_edit(delta, true)?;
        self.diagnostics
            .boundary_reasons
            .get(&BoundaryReason::ResourceInternal)
            .copied()
            .unwrap_or_default()
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("diagnostics boundary"))?;
        self.accounting.preflight_apply_known_valid(accounting)?;
        let trace_plan = self.trace.plan_known_valid_delta(accounting, true)?;

        let resource_allocations =
            operation.update_allocation_count(self.resources.allocation_count(), true)?;
        let runtime_allocations = self.checked_scalar_allocation_count(
            self.running_allocation_count,
            self.ownership_allocation_count,
            self.qec.buffer_allocation_count(),
        )?;
        if resource_allocations != runtime_allocations {
            return Err(delta_invariant(
                "kernel planned resource allocations diverge from runtime ownership",
            ));
        }

        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.compiled_resource_advance_preflights += 1;
        });
        Ok(Some(PreflightedStateDelta::scalar(
            trace_plan,
            PreflightedScalarState::new(
                self.preflight_empty_executable_indexes(),
                scheduler_choice_authority,
                self.running_allocation_count,
                self.ownership_allocation_count,
            ),
            true,
        )))
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_delta_with_scope(
        &self,
        delta: &TransitionDelta,
        applying: bool,
        exhaustive: bool,
        preflight_resources: bool,
    ) -> Result<PreflightedStateDelta, EngineV2Error> {
        self.preflight_delta_with_scope_and_trace_plan(
            delta,
            applying,
            exhaustive,
            preflight_resources,
            None,
        )
    }

    fn preflight_delta_with_scope_and_trace_plan(
        &self,
        delta: &TransitionDelta,
        applying: bool,
        exhaustive: bool,
        preflight_resources: bool,
        mut certified_trace_plan: Option<TracePlan>,
    ) -> Result<PreflightedStateDelta, EngineV2Error> {
        let scheduler_choice_authority = self.scheduler_choice_authority_edit(delta, applying)?;
        if let Some(change) = &delta.instance_frontier {
            if change.after < change.before {
                return Err(delta_invariant("instance frontier change regresses"));
            }
            preflight_change(&self.next_instance, change, applying, "instance frontier")?;
        }
        if !delta.structural_families.is_empty() {
            if certified_trace_plan.is_some() {
                return Err(delta_invariant(
                    "certified scalar trace rollback received a structural delta",
                ));
            }
            #[cfg(test)]
            record_scheduler_preflight_footprint(|footprint| {
                footprint.structural_family_preflights += 1;
            });
            delta.validate_canonical_structure()?;
            if exhaustive {
                self.validate_executable_indexes()?;
            }
            self.preflight_structural_family_edits(delta, applying)?;
            self.preflight_diagnostics(delta, applying)?;
            let trace_plan = self
                .trace
                .plan_known_valid_delta(&delta.accounting, applying)?;
            let executable_indexes = self.preflight_executable_indexes(delta, applying)?;
            let scalar_commit = self.preflight_scalar_commit_state(
                delta,
                applying,
                executable_indexes,
                scheduler_choice_authority,
            )?;
            return Ok(PreflightedStateDelta::scalar(
                trace_plan,
                scalar_commit,
                applying,
            ));
        }
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.generic_delta_preflights += 1;
        });
        #[cfg(test)]
        let generic_profile = begin_generic_delta_preflight_profile(delta);
        if exhaustive {
            self.validate_executable_indexes()?;
            self.program.validate()?;
            self.qec.validate(&self.program)?;
            self.resources.validate_at(self.now)?;
            self.validate_current_ownership_bundles()?;
            let timeout_frontier = self
                .events
                .iter()
                .filter_map(|event| match event.payload {
                    crate::engine_v2::EventPayload::BatchTimeout(timeout) => Some(timeout),
                    _ => None,
                })
                .collect::<BTreeSet<_>>();
            self.resources
                .validate_batch_timeout_tokens(&timeout_frontier)?;
            self.validate_active_batch_formations()?;
            self.validate_batch_completion_issuances()?;
        }
        delta.validate_canonical_structure()?;
        self.preflight_preemptive_lifecycle_delta(delta)?;
        self.preflight_structural_family_edits(delta, applying)?;
        if let Some(change) = &delta.time {
            change.after.checked_duration_since(change.before)?;
            preflight_change(&self.now, change, applying, "time")?;
        }
        let topology_operations = delta
            .resource_operations
            .iter()
            .filter(|operation| operation.is_topology())
            .count();
        if topology_operations > 1 {
            return Err(delta_invariant(
                "delta contains multiple topology resource transactions",
            ));
        }
        if topology_operations != 0 && delta.topology_epoch.is_none() {
            return Err(delta_invariant(
                "topology resource transaction has no topology epoch change",
            ));
        }
        if let Some(change) = &delta.topology_epoch {
            let expected = change
                .before
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("topology epoch"))?;
            if change.after != expected {
                return Err(delta_invariant(
                    "topology epoch change must advance exactly one epoch",
                ));
            }
            preflight_change(&self.topology_epoch, change, applying, "topology epoch")?;
        }
        if preflight_resources {
            self.preflight_resources(delta, applying)?;
        }
        let projected_now = delta.time.as_ref().map_or(self.now, |change| {
            if applying {
                change.after
            } else {
                change.before
            }
        });
        if exhaustive {
            self.resources.validate_projected_at(
                &delta.resource_operations,
                applying,
                projected_now,
            )?;
        }
        self.preflight_instances(delta, applying)?;
        self.qec
            .preflight_edits(&self.program, &delta.qec_processes, applying)?;
        self.qec
            .preflight_buffer_token_edits(&self.program, &delta.qec_buffer_tokens, applying)?;
        preflight_map_edits(
            &self.ready.0,
            &delta.ready,
            applying,
            "ready",
            |edit| edit.instance,
            |edit, forward| {
                if forward {
                    (&edit.before, &edit.after)
                } else {
                    (&edit.after, &edit.before)
                }
            },
        )?;
        preflight_map_edits(
            &self.running.0,
            &delta.running,
            applying,
            "running",
            |edit| edit.instance,
            |edit, forward| {
                if forward {
                    (&edit.before, &edit.after)
                } else {
                    (&edit.after, &edit.before)
                }
            },
        )?;
        preflight_map_edits(
            &self.cursors.0,
            &delta.cursors,
            applying,
            "cursor",
            |edit| edit.cursor,
            |edit, forward| {
                if forward {
                    (&edit.before, &edit.after)
                } else {
                    (&edit.after, &edit.before)
                }
            },
        )?;
        preflight_map_edits(
            &self.ownerships.0,
            &delta.ownerships,
            applying,
            "ownership",
            |edit| edit.key.clone(),
            |edit, forward| {
                if forward {
                    (&edit.before, &edit.after)
                } else {
                    (&edit.after, &edit.before)
                }
            },
        )?;
        preflight_map_edits(
            &self.batch_formations.0,
            &delta.batch_formations,
            applying,
            "batch formation",
            |edit| edit.key,
            |edit, forward| {
                if forward {
                    (&edit.before, &edit.after)
                } else {
                    (&edit.after, &edit.before)
                }
            },
        )?;
        preflight_map_edits(
            &self.batch_completion_anchors.0,
            &delta.batch_completion_anchors,
            applying,
            "batch completion anchor",
            |edit| edit.key,
            |edit, forward| {
                if forward {
                    (&edit.before, &edit.after)
                } else {
                    (&edit.after, &edit.before)
                }
            },
        )?;
        preflight_map_edits(
            &self.batch_completion_issuances.0,
            &delta.batch_completion_issuances,
            applying,
            "batch completion issuance",
            |edit| edit.key,
            |edit, forward| {
                if forward {
                    (&edit.before, &edit.after)
                } else {
                    (&edit.after, &edit.before)
                }
            },
        )?;
        preflight_map_edits(
            &self.batch_completion_dependencies.0,
            &delta.batch_completion_dependencies,
            applying,
            "batch completion dependency",
            |edit| edit.key,
            |edit, forward| {
                if forward {
                    (&edit.before, &edit.after)
                } else {
                    (&edit.after, &edit.before)
                }
            },
        )?;
        preflight_map_edits(
            &self.resource_bindings,
            &delta.resource_bindings,
            applying,
            "resource binding",
            |edit| edit.key.clone(),
            |edit, forward| {
                if forward {
                    (&edit.before, &edit.after)
                } else {
                    (&edit.after, &edit.before)
                }
            },
        )?;
        preflight_map_edits(
            &self.instance_bindings,
            &delta.instance_bindings,
            applying,
            "instance binding",
            |edit| edit.instance,
            |edit, forward| {
                if forward {
                    (&edit.before, &edit.after)
                } else {
                    (&edit.after, &edit.before)
                }
            },
        )?;
        let executable_indexes = self.preflight_executable_indexes(delta, applying)?;
        if exhaustive {
            for key in self
                .resource_bindings
                .keys()
                .cloned()
                .chain(delta.resource_bindings.iter().map(|edit| edit.key.clone()))
                .collect::<BTreeSet<_>>()
            {
                let projected = projected_edit_value(
                    &self.resource_bindings,
                    &delta.resource_bindings,
                    key.clone(),
                    applying,
                    |edit| edit.key.clone(),
                    |edit| (&edit.before, &edit.after),
                );
                if let Some(resource) = projected {
                    self.validate_resource_binding_contract(&key, resource)?;
                }
            }
            self.validate_resource_binding_creation_delta(delta)?;
        }
        self.preflight_events(delta, applying, exhaustive)?;
        self.preflight_sequence(delta, applying)?;
        self.preflight_diagnostics(delta, applying)?;
        if applying {
            self.accounting
                .preflight_apply_known_valid(&delta.accounting)?;
        } else {
            self.accounting
                .preflight_revert_known_valid(&delta.accounting)?;
        }
        if exhaustive {
            self.preflight_projected_invariants(delta, applying, true)?;
            self.validate_projected_batch_formations(delta, applying)?;
            self.validate_projected_sequence_domains(delta, applying)?;
        }
        let trace_plan = match certified_trace_plan.take() {
            Some(trace_plan) => trace_plan,
            None => self
                .trace
                .plan_known_valid_delta(&delta.accounting, applying)?,
        };
        let scalar_commit = self.preflight_scalar_commit_state(
            delta,
            applying,
            executable_indexes,
            scheduler_choice_authority,
        )?;
        let preflighted = PreflightedStateDelta::scalar(trace_plan, scalar_commit, applying);
        #[cfg(test)]
        finish_generic_delta_preflight_profile(generic_profile);
        Ok(preflighted)
    }

    pub(in crate::engine_v2::scheduler::state) fn checked_scalar_allocation_count(
        &self,
        running_allocation_count: usize,
        ownership_allocation_count: usize,
        qec_buffer_allocation_count: usize,
    ) -> Result<usize, EngineV2Error> {
        running_allocation_count
            .checked_add(ownership_allocation_count)
            .and_then(|count| count.checked_add(qec_buffer_allocation_count))
            .ok_or(EngineV2Error::IdentityOverflow(
                "kernel planned allocation count",
            ))
    }

    pub(in crate::engine_v2::scheduler::state) fn preflight_scalar_commit_state(
        &self,
        delta: &TransitionDelta,
        applying: bool,
        executable_indexes: PreflightedExecutableIndexes,
        scheduler_choice_authority: ValueChange<u128>,
    ) -> Result<PreflightedScalarState, EngineV2Error> {
        Ok(PreflightedScalarState::new(
            executable_indexes,
            scheduler_choice_authority,
            self.projected_running_allocation_count(delta, applying)?,
            self.projected_ownership_allocation_count(delta, applying)?,
        ))
    }
}
