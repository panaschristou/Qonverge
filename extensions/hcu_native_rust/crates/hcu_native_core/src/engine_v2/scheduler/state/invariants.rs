#[cfg(test)]
use super::record_scheduler_preflight_footprint;
use super::{
    delta_invariant, source_origin_matches_runtime_coordinate,
    source_queue_matches_ownership_claim, source_queue_matches_runtime,
    validate_batch_receipt_closure, BTreeMap, BTreeSet, BatchFormationKey,
    BatchFormationProvenance, BatchTraceDescriptor, DurationTick, EngineV2Error, InstanceStatus,
    NodeTemplate, PublicQueueOrigin, RuntimeInstance, SchedulerState, SequenceDomainValidator,
    TemplateId, TransitionDelta,
};
use crate::engine_v2::qec::QecPhase;

impl SchedulerState {
    pub fn assert_invariants(&self, phase: &'static str) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.full_invariant_entries += 1;
            footprint.event_store_visits += self.events.len();
            footprint.instance_store_visits += self.instances.0.len();
            footprint.ready_store_visits += self.ready.0.len();
            footprint.running_store_visits += self.running.0.len();
            footprint.ownership_store_visits += self.ownerships.0.len();
            footprint.resource_binding_store_visits += self.resource_bindings.len();
            footprint.instance_binding_store_visits += self.instance_bindings.len();
        });
        let invariant = |message: String| EngineV2Error::KernelInvariant { phase, message };
        let program_revision = self.program.revision();
        let program_validation_is_current = self.validated_program_revision
            == Some(program_revision)
            && self
                .validated_program_reachability
                .as_ref()
                .is_some_and(|cache| cache.is_for_revision(program_revision));
        if !program_validation_is_current {
            #[cfg(test)]
            record_scheduler_preflight_footprint(|footprint| {
                footprint.program_validation_entries += 1;
            });
            self.program
                .validate()
                .map_err(|error| invariant(error.to_string()))?;
        }
        self.qec
            .validate(&self.program)
            .map_err(|error| invariant(error.to_string()))?;
        self.resources
            .validate_at(self.now)
            .map_err(|error| invariant(error.to_string()))?;
        self.structural_sticky_bindings
            .validate(&self.program, &self.resources)
            .map_err(|error| invariant(error.to_string()))?;
        for (id, instance) in &self.instances.0 {
            self.validate_runtime_instance(*id, instance)
                .map_err(|error| invariant(error.to_string()))?;
        }
        for (id, ready) in &self.ready.0 {
            if ready.instance != *id {
                return Err(invariant(format!(
                    "ready key {} does not match entry",
                    id.0
                )));
            }
            let instance = self
                .instances
                .0
                .get(id)
                .ok_or_else(|| invariant(format!("ready instance {} is missing", id.0)))?;
            let running = self.running.0.get(id);
            match instance.status {
                InstanceStatus::Queued if running.is_none() => {}
                InstanceStatus::Running
                    if running.is_some_and(|running| {
                        self.allocation_bundle_is_paused(&running.allocations)
                            .unwrap_or(false)
                    }) => {}
                _ => {
                    return Err(invariant(format!(
                        "ready instance {} is neither queued nor canonically paused",
                        id.0
                    )));
                }
            }
            if !self.program.is_executable(instance.template)? {
                return Err(invariant(format!(
                    "ready instance {} is not an operation",
                    id.0
                )));
            }
        }

        let mut allocation_ids = BTreeSet::new();
        let mut allocation_count = 0_usize;
        for (id, running) in &self.running.0 {
            if running.instance != *id {
                return Err(invariant(format!(
                    "running key {} does not match entry",
                    id.0
                )));
            }
            let instance = self
                .instances
                .0
                .get(id)
                .ok_or_else(|| invariant(format!("running instance {} is missing", id.0)))?;
            if instance.status != InstanceStatus::Running {
                return Err(invariant(format!(
                    "running instance {} has wrong status",
                    id.0
                )));
            }
            for allocation in &running.allocations {
                if allocation.instance != *id || !allocation_ids.insert(allocation.id) {
                    return Err(invariant(format!(
                        "running instance {} has invalid or duplicate allocation",
                        id.0
                    )));
                }
                if self.resources.allocation_record(allocation.id) != Some(allocation) {
                    return Err(invariant(format!(
                        "running allocation {} diverges from canonical resource record",
                        allocation.id.0
                    )));
                }
                allocation_count += 1;
            }
            let paused = self
                .allocation_bundle_is_paused(&running.allocations)
                .map_err(|error| invariant(error.to_string()))?;
            if self.ready.0.contains_key(id) != paused {
                return Err(invariant(format!(
                    "running instance {} pause state diverges from the policy frontier",
                    id.0
                )));
            }
            let has_preemptive_service = self
                .allocation_bundle_has_preemptive_service(&running.allocations)
                .map_err(|error| invariant(error.to_string()))?;
            if has_preemptive_service
                && running.service_started_at.is_some()
                && paused != running.active_since.is_none()
            {
                return Err(invariant(format!(
                    "running instance {} pause state diverges from its active-time journal",
                    id.0
                )));
            }
            if running.active_service_ticks != DurationTick::ZERO
                && running.service_started_at.is_none()
            {
                return Err(invariant(format!(
                    "running instance {} has active service without a service origin",
                    id.0
                )));
            }
            if let NodeTemplate::Transfer(transfer) = self.program.template(instance.template)? {
                let route = self
                    .resources
                    .route_resource(transfer.source, transfer.destination)?;
                let route_allocations = running
                    .allocations
                    .iter()
                    .filter(|allocation| allocation.resource == route)
                    .collect::<Vec<_>>();
                let [allocation] = route_allocations.as_slice() else {
                    return Err(invariant(
                        "running transfer does not own one canonical route allocation".to_string(),
                    ));
                };
                self.resources
                    .validate_transfer_allocation(allocation.id, transfer)
                    .map_err(|error| invariant(error.to_string()))?;
                let buffer_allocations = running
                    .allocations
                    .iter()
                    .filter(|allocation| allocation.resource != route)
                    .collect::<Vec<_>>();
                let qec_transfer =
                    self.program
                        .qec_phase(instance.template)
                        .is_some_and(|(_, phase)| {
                            matches!(
                                phase,
                                QecPhase::SyndromeTransfer | QecPhase::FeedbackTransfer
                            )
                        });
                if !buffer_allocations.is_empty() {
                    let [buffer] = buffer_allocations.as_slice() else {
                        return Err(invariant(
                            "running QEC transfer has multiple buffer allocations".to_string(),
                        ));
                    };
                    if !qec_transfer {
                        return Err(invariant(
                            "running non-QEC transfer owns a buffer allocation".to_string(),
                        ));
                    }
                    self.resources
                        .validate_buffer_allocation(buffer, None)
                        .map_err(|error| invariant(error.to_string()))?;
                }
            }
            if let Some(trace) = &running.batch_trace {
                let expected_capacity = running.allocations.first().map(|allocation| {
                    u128::from(
                        allocation
                            .capacity
                            .qubits
                            .max(allocation.capacity.lanes)
                            .max(1),
                    )
                });
                if !running.batch_leader
                    || running.batch.as_deref() != Some("DQC_BATCH")
                    || running.service_started_at != Some(trace.started_at)
                    || trace.source != "batch"
                    || trace.stage_signature != "batch:DQC_BATCH"
                    || trace.resource_label.is_empty()
                    || trace.queue.enqueued_at > trace.started_at
                    || trace.queue.sequence >= self.next_queue_sequence
                    || trace.queue_area_ticks != 0
                    || expected_capacity != Some(trace.capacity_units)
                {
                    return Err(invariant(
                        "running controller batch has an invalid public descriptor".to_string(),
                    ));
                }
            }
        }
        let mut ownership_allocation_count = 0_usize;
        let mut ownership_lanes = BTreeSet::new();
        for (key, ownership) in &self.ownerships.0 {
            if &ownership.key != key
                || ownership.template.device() != key.device
                || ownership.allocations.is_empty()
            {
                return Err(invariant("invalid persistent ownership record".to_string()));
            }
            let lifecycle = self.program.dqc_lifecycle(ownership.acquire_template)?;
            let owner = self
                .instances
                .0
                .get(&ownership.owner_instance)
                .ok_or_else(|| {
                    invariant("persistent ownership has no acquire runtime".to_string())
                })?;
            let NodeTemplate::Acquire(acquire) = self.program.template(lifecycle.acquire)? else {
                return Err(invariant(
                    "DQC lifecycle acquire endpoint changed".to_string(),
                ));
            };
            let NodeTemplate::Release(release) = self.program.template(lifecycle.release)? else {
                return Err(invariant(
                    "DQC lifecycle release endpoint changed".to_string(),
                ));
            };
            if lifecycle.acquire != ownership.acquire_template
                || lifecycle.services != ownership.service_templates
                || lifecycle.release != ownership.release_template
                || !key.matches_identity(&owner.identity)
                || owner.template != lifecycle.acquire
                || !matches!(
                    owner.status,
                    InstanceStatus::Running | InstanceStatus::Completed
                )
                || !acquire
                    .ownership
                    .same_contract_ignoring_device(&ownership.template)
                || !release
                    .ownership
                    .same_contract_ignoring_device(&ownership.template)
                || ownership.allocations[0].resource != key.device
                || ownership.service_queues.is_empty()
                || !ownership
                    .service_queues
                    .contains_key(&ownership.service_templates[0])
                || ownership
                    .service_queues
                    .keys()
                    .any(|service| !ownership.service_templates.contains(service))
                || ownership.service_queues.values().any(|queue| {
                    queue.enqueued_at > self.now || queue.sequence >= self.next_queue_sequence
                })
                || !ownership_lanes.insert((key.device, ownership.public_lane))
            {
                return Err(invariant(
                    "persistent ownership diverges from its exact DQC lifecycle".to_string(),
                ));
            }
            self.resources
                .validate_ownership_bundle(
                    &ownership.template,
                    ownership.owner_instance,
                    owner.identity.clone(),
                    owner.status,
                    &ownership.allocations,
                )
                .map_err(|error| invariant(error.to_string()))?;
            for allocation in &ownership.allocations {
                if !allocation_ids.insert(allocation.id)
                    || allocation.instance != ownership.owner_instance
                    || self.resources.allocation_record(allocation.id) != Some(allocation)
                {
                    return Err(invariant(format!(
                        "ownership allocation {} diverges from the resource catalog",
                        allocation.id.0
                    )));
                }
                ownership_allocation_count += 1;
            }
        }
        if allocation_count != self.running_allocation_count {
            return Err(invariant(
                "stored running allocation count diverges from running entries".to_string(),
            ));
        }
        if ownership_allocation_count != self.ownership_allocation_count {
            return Err(invariant(
                "stored ownership allocation count diverges from ownership entries".to_string(),
            ));
        }
        let mut qec_buffer_allocation_count = 0_usize;
        for token in self.qec.active_buffer_tokens() {
            let allocation = token.allocation();
            if !allocation_ids.insert(allocation.id)
                || self.resources.allocation_record(allocation.id) != Some(allocation)
            {
                return Err(invariant(format!(
                    "QEC buffer allocation {} diverges from the resource catalog",
                    allocation.id.0
                )));
            }
            self.resources
                .validate_buffer_allocation(allocation, Some(token.token()))
                .map_err(|error| invariant(error.to_string()))?;
            qec_buffer_allocation_count = qec_buffer_allocation_count.checked_add(1).ok_or(
                EngineV2Error::IdentityOverflow("QEC buffer allocation count"),
            )?;
        }
        if qec_buffer_allocation_count != self.qec.buffer_allocation_count() {
            return Err(invariant(
                "stored QEC buffer allocation count diverges from token ownership".to_string(),
            ));
        }
        if self
            .running_allocation_count
            .checked_add(self.ownership_allocation_count)
            .and_then(|count| count.checked_add(qec_buffer_allocation_count))
            .ok_or(EngineV2Error::IdentityOverflow("state allocation count"))?
            != self.resources.allocation_count()
        {
            return Err(invariant(
                "runtime allocation ownership diverges from resource catalog".to_string(),
            ));
        }
        for (id, instance) in &self.instances.0 {
            if instance.status == InstanceStatus::Queued && !self.ready.0.contains_key(id) {
                return Err(invariant(format!("queued instance {} is not ready", id.0)));
            }
            if instance.status == InstanceStatus::Running && !self.running.0.contains_key(id) {
                return Err(invariant(format!(
                    "running instance {} has no ownership",
                    id.0
                )));
            }
            if matches!(
                instance.status,
                InstanceStatus::Queued | InstanceStatus::Running
            ) {
                let protected_service = match self.program.template(instance.template)? {
                    NodeTemplate::Operation(operation) => {
                        operation.scheduling.resource == crate::engine_v2::ResourceClass::Dqc
                            && operation.scheduling.demands.is_empty()
                    }
                    _ => false,
                };
                let protected_release = matches!(
                    self.program.template(instance.template)?,
                    NodeTemplate::Release(_)
                );
                if protected_service || protected_release {
                    let lifecycle = self.program.dqc_lifecycle(instance.template)?;
                    let candidates = if protected_service {
                        self.ownership_records_for_service(&instance.identity, instance.template)?
                    } else {
                        self.ownership_records_for_identity(&instance.identity)?
                    };
                    let matches = candidates
                        .into_iter()
                        .filter(|record| {
                            record.acquire_template == lifecycle.acquire
                                && record.service_templates == lifecycle.services
                                && record.release_template == lifecycle.release
                        })
                        .collect::<Vec<_>>();
                    let [record] = matches.as_slice() else {
                        return Err(invariant(
                            "protected endpoint lacks one active ownership".to_string(),
                        ));
                    };
                    if instance.status == InstanceStatus::Running
                        && matches!(
                            self.program.template(instance.template)?,
                            NodeTemplate::Operation(_)
                        )
                    {
                        let running = self.running.0.get(id).ok_or_else(|| {
                            invariant("protected service has no running entry".to_string())
                        })?;
                        if record.service_queues.get(&instance.template).copied()
                            != running.public_queue
                        {
                            return Err(invariant(
                                "protected service queue identity diverges from ownership"
                                    .to_string(),
                            ));
                        }
                    }
                }
            }
        }
        for (key, resource) in &self.resource_bindings {
            if self
                .structural_sticky_bindings
                .binding_in_scope(key.job, &key.scope, &key.base)
                .map_err(|error| invariant(error.to_string()))?
                .is_some()
            {
                return Err(invariant(
                    "scalar and compact sticky resource bindings overlap".to_string(),
                ));
            }
            self.validate_resource_binding(key, *resource)
                .map_err(|error| invariant(error.to_string()))?;
        }
        for (id, resource) in &self.instance_bindings {
            let instance = self
                .instances
                .0
                .get(id)
                .ok_or_else(|| invariant(format!("bound instance {} is missing", id.0)))?;
            self.validate_instance_binding(instance, Some(*resource), |identity, base| {
                self.bound_resource_in_scope(identity.job, &identity.scope, base)
            })
            .map_err(|error| invariant(error.to_string()))?;
        }
        for (id, instance) in &self.instances.0 {
            if matches!(
                instance.status,
                InstanceStatus::Queued | InstanceStatus::Running
            ) {
                self.validate_instance_binding(
                    instance,
                    self.instance_bindings.get(id).copied(),
                    |identity, base| {
                        self.bound_resource_in_scope(identity.job, &identity.scope, base)
                    },
                )
                .map_err(|error| invariant(error.to_string()))?;
            }
        }
        if let Some(event) = self.events.peek() {
            if event.key.at < self.now {
                return Err(invariant(
                    "event frontier regresses scheduler time".to_string(),
                ));
            }
        }
        for event in self.events.iter() {
            if event.key.phase != event.payload.phase()
                || matches!(
                    event.payload,
                    crate::engine_v2::EventPayload::BatchTimeout(timeout) if timeout.at != event.key.at
                )
            {
                return Err(invariant(
                    "event frontier contains an invalid payload identity".to_string(),
                ));
            }
            if let crate::engine_v2::EventPayload::BatchTimeout(timeout) = event.payload {
                self.resources
                    .validate_batch_timeout_identity(timeout)
                    .map_err(|error| invariant(error.to_string()))?;
            }
            if let crate::engine_v2::EventPayload::Complete(instance) = event.payload {
                if self
                    .instances
                    .0
                    .get(&instance)
                    .is_none_or(|runtime| runtime.status.is_terminal())
                {
                    return Err(invariant(
                        "completion event targets a terminal or missing instance".to_string(),
                    ));
                }
            }
        }
        let timeout_frontier = self
            .events
            .iter()
            .filter_map(|event| match event.payload {
                crate::engine_v2::EventPayload::BatchTimeout(timeout) => Some(timeout),
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        self.resources
            .validate_batch_timeout_tokens(&timeout_frontier)
            .map_err(|error| invariant(error.to_string()))?;
        self.validate_active_batch_formations()
            .map_err(|error| invariant(error.to_string()))?;
        self.validate_batch_completion_issuances()
            .map_err(|error| invariant(error.to_string()))?;
        self.validate_visible_sequence_domains()
            .map_err(|error| invariant(error.to_string()))?;
        self.structural_families
            .validate(&self.program, &self.cursors.0)
            .map_err(|error| invariant(error.to_string()))?;
        self.structural_families
            .validate_reserved_frontiers(self.next_sequence, self.next_queue_sequence)
            .map_err(|error| invariant(error.to_string()))?;
        self.structural_fallbacks
            .validate(&self.program, &self.cursors.0)
            .map_err(|error| invariant(error.to_string()))?;
        self.structural_fallbacks
            .validate_reserved_frontiers(self.next_sequence, self.next_queue_sequence)
            .map_err(|error| invariant(error.to_string()))?;
        self.structural_families
            .validate_disjoint(&self.structural_fallbacks)
            .map_err(|error| invariant(error.to_string()))?;
        self.structural_recurrence
            .validate(
                &self.structural_families,
                &self.structural_fallbacks,
                &self.program,
            )
            .map_err(|error| invariant(error.to_string()))?;
        let resident = TransitionDelta::default();
        for lifecycle in self.structural_recurrence.lifecycles() {
            self.validate_structural_scalar_lifecycle_endpoint(&resident, true, lifecycle)
                .map_err(|error| invariant(error.to_string()))?;
        }
        self.validate_scalar_family_disjointness()
            .map_err(|error| invariant(error.to_string()))?;
        self.validate_executable_indexes()
            .map_err(|error| invariant(error.to_string()))?;
        Ok(())
    }

    pub(super) fn validate_active_batch_formations(&self) -> Result<(), EngineV2Error> {
        self.validate_active_batch_formations_matching(None)
    }

    pub(in crate::engine_v2) fn validate_active_batch_formation(
        &self,
        key: BatchFormationKey,
    ) -> Result<(), EngineV2Error> {
        self.validate_active_batch_formations_matching(Some(key))
    }

    pub(super) fn validate_active_batch_formations_matching(
        &self,
        target: Option<BatchFormationKey>,
    ) -> Result<(), EngineV2Error> {
        let formations: Box<
            dyn Iterator<Item = (&BatchFormationKey, &BatchFormationProvenance)> + '_,
        > = if let Some(key) = target {
            let entry = self.batch_formations.0.get_key_value(&key).ok_or_else(|| {
                delta_invariant("running batch member has no active formation provenance")
            })?;
            Box::new(std::iter::once(entry))
        } else {
            Box::new(self.batch_formations.0.iter())
        };
        for (key, provenance) in formations {
            let receipt = self
                .resources
                .active_batch_receipt(key.resource, key.batch)?
                .ok_or_else(|| {
                    delta_invariant("active batch provenance has no resource-owned receipt")
                })?;
            self.resources.validate_active_batch_receipt(receipt)?;
            validate_batch_receipt_closure(provenance, receipt)?;
            let scheduler_anchor = self.batch_completion_anchors.0.get(key).ok_or_else(|| {
                delta_invariant("active batch provenance has no scheduler completion anchor")
            })?;
            let issuance = self.batch_completion_issuances.0.get(key).ok_or_else(|| {
                delta_invariant("active batch provenance has no completion issuance")
            })?;
            let resource_anchor = self
                .resources
                .active_batch_completion_anchor(key.resource, key.batch)?
                .ok_or_else(|| {
                    delta_invariant("active batch provenance has no resource completion anchor")
                })?;
            if scheduler_anchor != resource_anchor {
                return Err(delta_invariant(
                    "scheduler and resource completion anchors diverge",
                ));
            }
            if issuance.key != *key
                || issuance.members.len() != receipt.members.len()
                || issuance
                    .members
                    .iter()
                    .zip(&receipt.members)
                    .zip(&receipt.completion_events)
                    .any(|((issued, member), event)| {
                        issued.member != *member
                            || issued.event != *event
                            || self
                                .instances
                                .0
                                .get(&member.instance)
                                .is_none_or(|runtime| runtime.identity != issued.logical)
                    })
            {
                return Err(delta_invariant(
                    "batch completion issuance diverges from active authority",
                ));
            }
            if provenance.key != *key
                || provenance.members.is_empty()
                || provenance.members[0] != provenance.leader
                || provenance
                    .members
                    .iter()
                    .copied()
                    .collect::<BTreeSet<_>>()
                    .len()
                    != provenance.members.len()
                || provenance.member_allocations.len() != provenance.members.len()
                || provenance.completion_sequences.len() != provenance.members.len()
                || provenance.controller != provenance.physical_allocation.resource
                || provenance.leader != provenance.physical_allocation.instance
                || provenance.physical_allocation.started_at != provenance.formed_at
                || provenance.formed_at > self.now
                || self.now > provenance.completion_at
                || provenance.formed_at.checked_add(provenance.duration)?
                    != provenance.completion_at
                || i128::try_from(provenance.formed_work.raw())
                    .ok()
                    .and_then(|work| DurationTick::new(work).ok())
                    != Some(provenance.duration)
            {
                return Err(delta_invariant(
                    "active batch provenance has invalid formation facts",
                ));
            }
            let PublicQueueOrigin::Batch(origin) = provenance.queue.origin else {
                return Err(delta_invariant(
                    "active batch provenance has no batch origin",
                ));
            };
            if origin.resource != key.resource
                || origin.batch != key.batch
                || origin.leader != provenance.leader
                || origin.compatibility != provenance.compatibility
                || u64::from(provenance.controller.0) != provenance.compatibility.0
                || provenance.queue.sequence >= self.next_queue_sequence
                || provenance.queue.enqueued_at > provenance.formed_at
            {
                return Err(delta_invariant(
                    "active batch public origin is noncanonical",
                ));
            }
            let leader_runtime = self
                .instances
                .0
                .get(&provenance.leader)
                .ok_or_else(|| delta_invariant("active batch leader runtime is missing"))?;
            let NodeTemplate::Operation(operation) =
                self.program.template(leader_runtime.template)?
            else {
                return Err(delta_invariant("active batch leader is not an operation"));
            };
            let expected_label = operation
                .scheduling
                .public_trace
                .as_ref()
                .map(|trace| {
                    trace
                        .resource_labels
                        .get(&provenance.controller)
                        .cloned()
                        .unwrap_or_else(|| trace.resource_label.clone())
                })
                .unwrap_or_else(|| format!("resource_{}", provenance.controller.0));
            let expected_capacity = u128::from(
                provenance
                    .physical_allocation
                    .capacity
                    .qubits
                    .max(provenance.physical_allocation.capacity.lanes)
                    .max(1),
            );
            if provenance.resource_label != expected_label
                || provenance.capacity_units != expected_capacity
            {
                return Err(delta_invariant(
                    "active batch label or demand diverges from selected controller",
                ));
            }

            let mut active = 0_usize;
            let mut active_enqueues = Vec::new();
            for (index, member) in provenance.members.iter().copied().enumerate() {
                let runtime = self
                    .instances
                    .0
                    .get(&member)
                    .ok_or_else(|| delta_invariant("active batch member runtime is missing"))?;
                let receipt_event = &receipt.completion_events[index];
                let receipt_member = &receipt.members[index];
                let resource_member = self
                    .resources
                    .active_batch_member(key.resource, receipt_member.allocation)?;
                let member_event_keys = self.events.completion_keys(member);
                if runtime.status.is_terminal() {
                    if member_event_keys.is_some() || resource_member.is_some() {
                        return Err(delta_invariant(
                            "terminal batch member retains a resource record or completion event",
                        ));
                    }
                    continue;
                }
                if resource_member
                    != Some((
                        receipt_member.clone(),
                        crate::engine_v2::BatchMemberStatus::Ready,
                    ))
                {
                    return Err(delta_invariant(
                        "running batch member lacks its exact resource record",
                    ));
                }
                let running = self.running.0.get(&member).ok_or_else(|| {
                    delta_invariant("active batch provenance member is not running")
                })?;
                active = active
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("active batch members"))?;
                active_enqueues.extend(
                    running
                        .public_queue
                        .map(|queue| queue.enqueued_at)
                        .or_else(|| {
                            running
                                .allocations
                                .iter()
                                .find(|allocation| {
                                    allocation.id == provenance.member_allocations[index]
                                })
                                .map(|allocation| allocation.started_at)
                        }),
                );
                let expected_trace = (index == 0).then(|| BatchTraceDescriptor {
                    source: "batch".to_string(),
                    stage_signature: "batch:DQC_BATCH".to_string(),
                    resource_label: provenance.resource_label.clone(),
                    queue: provenance.queue,
                    started_at: provenance.formed_at,
                    duration: provenance.duration,
                    capacity_units: provenance.capacity_units,
                    queue_area_ticks: 0,
                });
                if running.batch_formation != Some(*key)
                    || running.batch_resource != Some(key.resource)
                    || running.batch.as_deref() != Some("DQC_BATCH")
                    || running.batch_leader != (index == 0)
                    || running.service_started_at != Some(provenance.formed_at)
                    || running.batch_trace != expected_trace
                    || !running
                        .allocations
                        .iter()
                        .any(|allocation| allocation.id == provenance.member_allocations[index])
                    || (index == 0
                        && running.allocations.first() != Some(&provenance.physical_allocation))
                {
                    return Err(delta_invariant(
                        "active batch running member diverges from provenance",
                    ));
                }
                if !self.events.contains(receipt_event)
                    || member_event_keys
                        .is_none_or(|keys| keys.len() != 1 || !keys.contains(&receipt_event.key))
                {
                    return Err(delta_invariant(
                        "active batch completion event diverges from provenance",
                    ));
                }
            }
            if active == 0 {
                return Err(delta_invariant("terminal batch retains active provenance"));
            }
            if active == provenance.members.len() {
                let oldest = active_enqueues
                    .into_iter()
                    .min()
                    .ok_or_else(|| delta_invariant("active batch has no source enqueue"))?;
                let expected_enqueue = match provenance.reason {
                    crate::engine_v2::BatchFormationReason::Capacity => oldest,
                    crate::engine_v2::BatchFormationReason::Timeout => provenance.formed_at,
                };
                if provenance.queue.enqueued_at != expected_enqueue {
                    return Err(delta_invariant(
                        "active batch enqueue diverges from formation reason",
                    ));
                }
            }
        }
        if target.is_some() {
            return Ok(());
        }
        for running in self.running.0.values() {
            if let Some(key) = running.batch_formation {
                if !self.batch_formations.0.contains_key(&key) {
                    return Err(delta_invariant(
                        "running batch member has no active formation provenance",
                    ));
                }
            } else if running.batch.as_deref() == Some("DQC_BATCH") || running.batch_trace.is_some()
            {
                let independent = running.batch_resource.is_some()
                    && running.batch_trace.is_some() == running.batch_leader
                    && running
                        .allocations
                        .iter()
                        .filter(|allocation| {
                            Some(allocation.resource) == running.batch_resource
                                && self.resources.is_independent_ready_batch_member(
                                    allocation.id,
                                    running.instance,
                                )
                        })
                        .count()
                        == 1;
                if !independent {
                    return Err(delta_invariant(
                        "running controller batch lacks formation provenance",
                    ));
                }
            }
        }
        let receipt_keys = self
            .resources
            .active_batch_receipt_keys()
            .into_iter()
            .map(|(resource, batch)| BatchFormationKey::new(resource, batch))
            .collect::<BTreeSet<_>>();
        let provenance_keys = self
            .batch_formations
            .0
            .keys()
            .copied()
            .collect::<BTreeSet<_>>();
        let anchor_keys = self
            .batch_completion_anchors
            .0
            .keys()
            .copied()
            .collect::<BTreeSet<_>>();
        if receipt_keys != provenance_keys || anchor_keys != provenance_keys {
            return Err(delta_invariant(
                "active BatchServer receipts and scheduler provenance diverge",
            ));
        }
        Ok(())
    }

    pub(super) fn validate_batch_completion_issuances(&self) -> Result<(), EngineV2Error> {
        if !self.batch_completion_dependencies.0.is_empty() {
            return Err(delta_invariant(
                "unindexed batch completion dependencies are unsupported",
            ));
        }
        let expected_keys = self
            .batch_formations
            .0
            .keys()
            .copied()
            .collect::<BTreeSet<_>>();
        let actual_keys = self
            .batch_completion_issuances
            .0
            .keys()
            .copied()
            .collect::<BTreeSet<_>>();
        if actual_keys != expected_keys {
            return Err(delta_invariant(
                "batch completion issuance keys diverge from active formations",
            ));
        }
        let mut sequences = BTreeSet::new();
        for (key, issuance) in &self.batch_completion_issuances.0 {
            if issuance.key != *key
                || issuance.members.is_empty()
                || key.batch >= self.resources.batch_issuance_bound(key.resource)?
            {
                return Err(delta_invariant(
                    "batch completion issuance has invalid stable identity",
                ));
            }
            let first_sequence = issuance.members[0].event.key.sequence.0;
            for (index, issued) in issuance.members.iter().enumerate() {
                let expected_sequence = first_sequence
                    .checked_add(u64::try_from(index).map_err(|_| {
                        EngineV2Error::IdentityOverflow("batch issuance member index")
                    })?)
                    .ok_or(EngineV2Error::IdentityOverflow(
                        "batch issuance sequence range",
                    ))?;
                let runtime = self
                    .instances
                    .0
                    .get(&issued.member.instance)
                    .ok_or_else(|| {
                        delta_invariant("batch completion issuance member is missing")
                    })?;
                if issued.event.key.sequence.0 != expected_sequence
                    || issued.event.key.phase != crate::engine_v2::EventPhase::Completion
                    || issued.event.payload
                        != crate::engine_v2::EventPayload::Complete(issued.member.instance)
                    || runtime.identity != issued.logical
                    || !sequences.insert(issued.event.key.sequence)
                {
                    return Err(delta_invariant(
                        "batch completion issuance has noncanonical retained authority",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(super) fn public_source_template(
        &self,
        runtime: &RuntimeInstance,
    ) -> Result<TemplateId, EngineV2Error> {
        match self.program.template(runtime.template)? {
            NodeTemplate::Acquire(_) => {
                Ok(self.program.dqc_lifecycle(runtime.template)?.services[0])
            }
            _ => Ok(runtime.template),
        }
    }

    pub(super) fn validate_visible_sequence_domains(&self) -> Result<(), EngineV2Error> {
        let mut domains =
            SequenceDomainValidator::new(self.next_sequence, self.next_queue_sequence)?;
        for event in self.events.iter() {
            domains.frontier_event(event)?;
        }
        for ready in self.ready.0.values() {
            domains.policy(ready.queue_sequence, ready.instance, ready.enqueued_at)?;
            if let Some(queue) = ready.public_queue {
                let runtime = self
                    .instances
                    .0
                    .get(&ready.instance)
                    .ok_or_else(|| delta_invariant("public ready origin has no runtime"))?;
                if queue.enqueued_at != ready.enqueued_at
                    || !source_queue_matches_runtime(
                        queue,
                        runtime,
                        self.public_source_template(runtime)?,
                    )
                {
                    return Err(delta_invariant(
                        "public ready identity diverges from its canonical source origin",
                    ));
                }
                domains.source_claimant(queue, ready.instance)?;
            } else if matches!(
                self.program.template(self.instances.0[&ready.instance].template)?,
                NodeTemplate::Operation(operation)
                    if operation.scheduling.resource == crate::engine_v2::ResourceClass::Dqc
                        && operation.scheduling.demands.is_empty()
            ) {
                let runtime = &self.instances.0[&ready.instance];
                let lifecycle = self.program.dqc_lifecycle(runtime.template)?;
                let aliases = self
                    .ownership_records_for_service(&runtime.identity, runtime.template)?
                    .into_iter()
                    .filter(|record| {
                        record.acquire_template == lifecycle.acquire
                            && record.service_templates == lifecycle.services
                            && record.release_template == lifecycle.release
                    })
                    .filter_map(|record| {
                        record
                            .service_queues
                            .get(&runtime.template)
                            .copied()
                            .map(|queue| (record, queue))
                    })
                    .collect::<Vec<_>>();
                let [(record, queue)] = aliases.as_slice() else {
                    return Err(delta_invariant(
                        "protected ready endpoint lacks one source queue alias",
                    ));
                };
                let PublicQueueOrigin::Source(origin) = queue.origin else {
                    return Err(delta_invariant(
                        "protected ready endpoint queue has no source origin",
                    ));
                };
                let enqueue_runtime =
                    self.instances
                        .0
                        .get(&origin.enqueue_instance)
                        .ok_or_else(|| {
                            delta_invariant("protected ready queue origin runtime is missing")
                        })?;
                let structural_lifecycle = self.structural_recurrence.lifecycle(runtime.id);
                if !source_queue_matches_ownership_claim(
                    *queue,
                    runtime,
                    record,
                    enqueue_runtime,
                    structural_lifecycle.is_some(),
                ) {
                    return Err(delta_invariant(
                        "protected ready endpoint has a noncanonical ownership queue claim",
                    ));
                }
                if structural_lifecycle.is_some_and(|lifecycle| lifecycle.is_queued()) {
                    domains.source_deferred_claimant(*queue, ready.instance)?;
                } else {
                    domains.source_claimant(*queue, ready.instance)?;
                }
            }
        }
        for running in self.running.0.values() {
            if let Some(queue) = running.public_queue {
                let runtime = self
                    .instances
                    .0
                    .get(&running.instance)
                    .ok_or_else(|| delta_invariant("public running origin has no runtime"))?;
                let direct = source_queue_matches_runtime(queue, runtime, runtime.template);
                let structural_coordinate_authority =
                    self.structural_recurrence.lifecycle(runtime.id).is_some();
                let ownership_alias = self.ownerships.0.values().any(|record| {
                    let PublicQueueOrigin::Source(origin) = queue.origin else {
                        return false;
                    };
                    self.instances
                        .0
                        .get(&origin.enqueue_instance)
                        .is_some_and(|enqueue_runtime| {
                            source_queue_matches_ownership_claim(
                                queue,
                                runtime,
                                record,
                                enqueue_runtime,
                                structural_coordinate_authority,
                            )
                        })
                });
                if !direct && !ownership_alias {
                    return Err(delta_invariant(
                        "public running identity diverges from its canonical source origin",
                    ));
                }
                domains.source_claimant(queue, running.instance)?;
            }
            if let Some(trace) = &running.batch_trace {
                let PublicQueueOrigin::Batch(origin) = trace.queue.origin else {
                    return Err(delta_invariant(
                        "public batch identity does not have a batch origin",
                    ));
                };
                if running.batch_resource != Some(origin.resource)
                    || origin.leader != running.instance
                {
                    return Err(delta_invariant(
                        "public batch identity diverges from its active leader origin",
                    ));
                }
                domains.public(trace.queue)?;
            }
        }
        for ownership in self.ownerships.0.values() {
            for (service, queue) in &ownership.service_queues {
                let PublicQueueOrigin::Source(origin) = queue.origin else {
                    return Err(delta_invariant(
                        "ownership service queue does not have a source origin",
                    ));
                };
                let enqueue_runtime = self
                    .instances
                    .0
                    .get(&origin.enqueue_instance)
                    .ok_or_else(|| delta_invariant("ownership queue origin runtime is missing"))?;
                let owner_runtime = self
                    .instances
                    .0
                    .get(&ownership.owner_instance)
                    .ok_or_else(|| delta_invariant("ownership owner runtime is missing"))?;
                if ownership.key.job != origin.job
                    || !ownership.key.matches_identity(&enqueue_runtime.identity)
                    || !ownership.key.matches_identity(&owner_runtime.identity)
                    || !source_queue_matches_runtime(*queue, enqueue_runtime, *service)
                    || !source_origin_matches_runtime_coordinate(*queue, owner_runtime)
                    || queue.enqueued_at > self.now
                {
                    return Err(delta_invariant(
                        "ownership service queue diverges from its canonical source origin",
                    ));
                }
                domains.source_ownership(*queue, ownership.key.clone(), *service)?;
            }
        }
        for provenance in self.batch_formations.0.values() {
            domains.public(provenance.queue)?;
        }
        for issuance in self.batch_completion_issuances.0.values() {
            for issued in &issuance.members {
                let runtime = self
                    .instances
                    .0
                    .get(&issued.member.instance)
                    .ok_or_else(|| delta_invariant("batch sequence authority member is missing"))?;
                domains.batch_authority(&issued.event, !runtime.status.is_terminal())?;
            }
        }
        let mut dependency_events = BTreeMap::new();
        for dependency in self.batch_completion_dependencies.0.values() {
            if dependency_events
                .insert(dependency.event.key.sequence, dependency.event.clone())
                .is_some_and(|existing| existing != dependency.event)
            {
                return Err(delta_invariant(
                    "completion dependencies alias divergent event authority",
                ));
            }
        }
        for event in dependency_events.values() {
            if !self
                .batch_completion_issuances
                .0
                .values()
                .any(|issuance| issuance.members.iter().any(|issued| issued.event == *event))
            {
                domains.batch_authority(event, false)?;
            }
        }
        domains.finish()
    }
}
