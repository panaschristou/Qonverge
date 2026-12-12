#[cfg(test)]
use super::{
    record_batch_grouping_record_visit, record_global_active_receipt_visit,
    record_post_formation_tail_visit,
};
use super::{
    ActiveBatchReceipt, AllocationId, BTreeMap, BTreeSet, BatchCompletionAnchor, BatchDemand,
    BatchFormation, BatchFormationEvidence, BatchFormationWitness, BatchMemberStatus, BatchServer,
    BatchTimeoutEvent, BatchTransition, BatchTransitionBuilder, CapacityVector, CohortId,
    EngineV2Error, EventPayload, PublicQueueOrigin, QueuedGroupSummary, ResourceDemand,
    ScheduledEvent, Tick,
};

impl BatchServer {
    pub(in crate::engine_v2::resource) fn validate_canonical_state(
        &self,
    ) -> Result<(), EngineV2Error> {
        let invalid = |message: &str| EngineV2Error::ModelValidation(message.to_string());
        self.records.validate_indexes()?;
        let queue = self.queue.iter().copied().collect::<Vec<_>>();
        if queue.windows(2).any(|pair| pair[0] >= pair[1])
            || queue.iter().copied().collect::<BTreeSet<_>>().len() != queue.len()
        {
            return Err(invalid(
                "batch queue diverges from global allocation admission order",
            ));
        }
        let queued_records = self
            .records
            .iter()
            .filter_map(|(allocation, record)| {
                (record.status == BatchMemberStatus::Queued).then_some(*allocation)
            })
            .collect::<BTreeSet<_>>();
        if queued_records != queue.iter().copied().collect::<BTreeSet<_>>() {
            return Err(invalid("batch queue and queued member records diverge"));
        }
        for (allocation, record) in &self.records {
            if record.allocation.id != *allocation
                || record.allocation.resource != self.resource
                || record.allocation.capacity != CapacityVector::ZERO
                || record.allocation.lane.is_some()
            {
                return Err(invalid("batch member record has a noncanonical allocation"));
            }
        }
        if self.discipline.is_cohort()
            && self
                .records
                .values()
                .filter(|record| record.status == BatchMemberStatus::Ready)
                .map(|record| record.compatibility)
                .collect::<BTreeSet<_>>()
                .len()
                > 1
        {
            return Err(invalid(
                "drain-before-refill has more than one active compatibility group",
            ));
        }
        let expected_boundary = self.timeout_event()?.map(|timeout| timeout.at);
        if self.next_boundary != expected_boundary {
            return Err(invalid(&format!(
                "batch boundary diverges from the canonical due head: stored {:?}, expected {:?}",
                self.next_boundary, expected_boundary
            )));
        }
        self.validate_active_receipts()
    }

    pub(super) fn validate_demand(&self, demand: &ResourceDemand) -> Result<BatchDemand, String> {
        if demand.resource != self.resource {
            return Err(format!(
                "demand targets resource {} but batch server owns {}",
                demand.resource.0, self.resource.0
            ));
        }
        if demand.capacity != CapacityVector::ZERO
            || demand.preferred_lane.is_some()
            || demand.service.is_some()
            || demand.lock.is_some()
            || demand.token.is_some()
            || demand.route.is_some()
        {
            return Err("batch demand contains incompatible resource metadata".to_string());
        }
        demand
            .batch
            .ok_or_else(|| "batch demand is missing compatibility metadata".to_string())
    }

    pub(super) fn require_current_tick(&self, requested: Tick) -> Result<(), EngineV2Error> {
        if requested == self.now {
            Ok(())
        } else {
            Err(EngineV2Error::ModelValidation(format!(
                "batch server {} is at tick {} but operation requested tick {}; advance the global boundary first",
                self.resource.0,
                self.now.raw(),
                requested.raw()
            )))
        }
    }

    pub(super) fn queued_group(&self, compatibility: CohortId) -> Vec<AllocationId> {
        self.queue
            .iter()
            .copied()
            .filter(|allocation| {
                #[cfg(test)]
                record_batch_grouping_record_visit();
                self.records
                    .get(allocation)
                    .is_some_and(|record| record.compatibility == compatibility)
            })
            .collect()
    }

    pub(super) fn group_deadline(
        &self,
        compatibility: CohortId,
    ) -> Result<Option<Tick>, EngineV2Error> {
        let oldest = self.queue.iter().find_map(|allocation| {
            #[cfg(test)]
            record_batch_grouping_record_visit();
            self.records
                .get(allocation)
                .filter(|record| record.compatibility == compatibility)
                .map(|record| record.enqueued_at)
        });
        oldest
            .map(|arrival| arrival.checked_add(self.timeout))
            .transpose()
    }

    pub(super) fn queued_group_summaries(&self) -> Vec<QueuedGroupSummary> {
        let mut groups = BTreeMap::<CohortId, QueuedGroupSummary>::new();
        for (position, allocation) in self.queue.iter().copied().enumerate() {
            #[cfg(test)]
            record_batch_grouping_record_visit();
            let Some(record) = self.records.get(&allocation) else {
                continue;
            };
            groups
                .entry(record.compatibility)
                .and_modify(|group| group.len += 1)
                .or_insert(QueuedGroupSummary {
                    compatibility: record.compatibility,
                    first_position: position,
                    head: allocation,
                    head_enqueued_at: record.enqueued_at,
                    len: 1,
                });
        }
        let mut groups = groups.into_values().collect::<Vec<_>>();
        groups.sort_by_key(|group| (group.first_position, group.compatibility));
        groups
    }

    pub(in crate::engine_v2::resource) fn issued_timeout(&self, event: BatchTimeoutEvent) -> bool {
        self.discipline.is_event_driven() && self.issued_timeouts.contains(&event)
    }

    pub(in crate::engine_v2::resource) fn required_timeout_tokens(
        &self,
        frontier: &BTreeSet<BatchTimeoutEvent>,
    ) -> Result<BTreeSet<BatchTimeoutEvent>, EngineV2Error> {
        if !self.discipline.is_event_driven() {
            return Ok(BTreeSet::new());
        }
        let mut required = frontier
            .iter()
            .copied()
            .filter(|timeout| timeout.resource == self.resource)
            .collect::<BTreeSet<_>>();
        required.extend(self.timeout_event()?);
        for evidence in self
            .active_receipts
            .values()
            .map(|receipt| receipt.evidence)
            .chain(
                self.formation_witnesses
                    .values()
                    .map(|witness| witness.evidence),
            )
        {
            if let BatchFormationEvidence::Timeout(timeout) = evidence {
                required.insert(timeout);
            }
        }
        Ok(required)
    }

    pub(in crate::engine_v2::resource) fn plan_timeout_reconciliation(
        &self,
        frontier: &BTreeSet<BatchTimeoutEvent>,
    ) -> Result<BatchTransition, EngineV2Error> {
        let required = self.required_timeout_tokens(frontier)?;
        let mut builder = BatchTransitionBuilder::new(self);
        for timeout in self.issued_timeouts.union(&required).copied() {
            let after = required.contains(&timeout);
            if self.issued_timeouts.contains(&timeout) != after {
                builder.issued_timeouts.insert(timeout, after);
            }
        }
        Ok(builder.transition())
    }

    pub(in crate::engine_v2::resource) fn validate_timeout_tokens(
        &self,
        frontier: &BTreeSet<BatchTimeoutEvent>,
    ) -> Result<(), EngineV2Error> {
        let required = self.required_timeout_tokens(frontier)?;
        if self.issued_timeouts != required {
            return Err(EngineV2Error::ModelValidation(format!(
                "batch resource {} timeout tokens diverge from live authority: issued {:?}, required {:?}",
                self.resource.0, self.issued_timeouts, required
            )));
        }
        Ok(())
    }

    pub(in crate::engine_v2::resource) fn timeout_event(
        &self,
    ) -> Result<Option<BatchTimeoutEvent>, EngineV2Error> {
        if self.discipline.is_cohort()
            && self
                .records
                .values()
                .any(|record| record.status == BatchMemberStatus::Ready)
        {
            return Ok(None);
        }
        let mut boundary = None;
        for group in self.queued_group_summaries() {
            let raw_candidate = if group.len >= self.max_size {
                self.now
            } else {
                group.head_enqueued_at.checked_add(self.timeout)?
            };
            let candidate = raw_candidate.max(self.now);
            let event = BatchTimeoutEvent {
                resource: self.resource,
                compatibility: group.compatibility,
                head: group.head,
                at: candidate,
            };
            if boundary
                .as_ref()
                .is_none_or(|current: &BatchTimeoutEvent| event.at < current.at)
            {
                boundary = Some(event);
            }
        }
        Ok(boundary)
    }

    #[allow(dead_code)]
    pub(in crate::engine_v2::resource) fn form_due_once(
        &mut self,
        expected: BatchTimeoutEvent,
        now: Tick,
    ) -> Result<Option<BatchFormation>, EngineV2Error> {
        let plan = self.plan_timeout_formation(expected, now)?;
        plan.transition.apply(self)?;
        Ok(plan.formation)
    }

    pub(in crate::engine_v2::resource) fn compatibility_is_due(
        &self,
        compatibility: CohortId,
        now: Tick,
    ) -> Result<bool, EngineV2Error> {
        let group = self.queued_group(compatibility);
        Ok(!group.is_empty()
            && (group.len() >= self.max_size
                || self
                    .group_deadline(compatibility)?
                    .is_some_and(|deadline| deadline <= now)))
    }

    #[allow(dead_code)]
    pub(in crate::engine_v2::resource) fn attach_receipt(
        &mut self,
        receipt: ActiveBatchReceipt,
        witness: BatchFormationWitness,
    ) -> Result<(), EngineV2Error> {
        let plan = self.plan_receipt_attachment(receipt, witness)?;
        plan.transition.apply(self)?;
        self.validate_active_receipts()?;
        Ok(())
    }

    pub(in crate::engine_v2::resource) fn validate_active_receipts(
        &self,
    ) -> Result<(), EngineV2Error> {
        if self.active_receipts.keys().collect::<BTreeSet<_>>()
            != self.formation_witnesses.keys().collect::<BTreeSet<_>>()
            || self.active_receipts.keys().collect::<BTreeSet<_>>()
                != self.completion_anchors.keys().collect::<BTreeSet<_>>()
        {
            return Err(EngineV2Error::KernelInvariant {
                phase: "batch-receipt",
                message: "active receipt and formation witness key sets diverge".to_string(),
            });
        }
        let mut allocations = BTreeSet::new();
        let mut instances = BTreeSet::new();
        let mut expected_member_batches = BTreeMap::new();
        for (batch, receipt) in &self.active_receipts {
            #[cfg(test)]
            record_global_active_receipt_visit();
            self.validate_active_receipt(receipt)?;
            let witness = self.formation_witnesses.get(batch).ok_or_else(|| {
                EngineV2Error::KernelInvariant {
                    phase: "batch-receipt",
                    message: "active receipt has no formation witness".to_string(),
                }
            })?;
            self.validate_witness_post_formation_tail(receipt, witness)?;
            for member in &receipt.members {
                if !allocations.insert(member.allocation) || !instances.insert(member.instance) {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "batch-receipt",
                        message: "active receipts repeat a member identity".to_string(),
                    });
                }
                expected_member_batches.insert(member.allocation, *batch);
            }
        }
        if self.active_member_batches != expected_member_batches {
            return Err(EngineV2Error::KernelInvariant {
                phase: "batch-receipt",
                message: "batch active-member index diverges from receipt authority".to_string(),
            });
        }
        Ok(())
    }

    pub(in crate::engine_v2::resource) fn validate_active_receipt(
        &self,
        receipt: &ActiveBatchReceipt,
    ) -> Result<(), EngineV2Error> {
        if receipt.batch.0 >= self.next_batch
            || self.active_receipts.get(&receipt.batch) != Some(receipt)
        {
            return Err(EngineV2Error::KernelInvariant {
                phase: "batch-receipt",
                message: "active receipt has a stale or noncanonical batch identity".to_string(),
            });
        }
        let witness = self
            .formation_witnesses
            .get(&receipt.batch)
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "batch-receipt",
                message: "active receipt has no formation witness".to_string(),
            })?;
        let anchor = self.completion_anchors.get(&receipt.batch).ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "batch-anchor",
                message: "active receipt has no completion anchor".to_string(),
            }
        })?;
        self.validate_receipt(receipt)?;
        self.validate_witness(receipt, witness)?;
        self.validate_witness_selected_member_closure(witness)?;
        self.validate_completion_anchor(receipt, witness, anchor)
    }

    pub(super) fn validate_completion_anchor(
        &self,
        receipt: &ActiveBatchReceipt,
        witness: &BatchFormationWitness,
        anchor: &BatchCompletionAnchor,
    ) -> Result<(), EngineV2Error> {
        let members = receipt
            .members
            .iter()
            .map(|member| member.instance)
            .collect::<Vec<_>>();
        if anchor.resource != receipt.resource
            || anchor.batch != receipt.batch
            || anchor.eligible_count != witness.eligibility_authority.eligible_count
            || anchor.members != members
            || anchor.events != receipt.completion_events
            || anchor.events != witness.completion_events
        {
            return Err(EngineV2Error::KernelInvariant {
                phase: "batch-anchor",
                message: "completion anchor diverges from active batch authority".to_string(),
            });
        }
        Ok(())
    }

    #[allow(dead_code)]
    pub(super) fn validate_witness_server_closure(
        &self,
        receipt: &ActiveBatchReceipt,
        witness: &BatchFormationWitness,
    ) -> Result<(), EngineV2Error> {
        self.validate_witness_selected_member_closure(witness)?;
        self.validate_witness_post_formation_tail(receipt, witness)
    }

    pub(super) fn validate_witness_selected_member_closure(
        &self,
        witness: &BatchFormationWitness,
    ) -> Result<(), EngineV2Error> {
        let invalid = |message: &str| EngineV2Error::KernelInvariant {
            phase: "batch-witness-closure",
            message: message.to_string(),
        };
        let selected_count = usize::try_from(witness.selected_count)
            .map_err(|_| EngineV2Error::IdentityOverflow("batch selected count"))?;
        if selected_count != witness.eligible_members.len() {
            return Err(invalid(
                "formation witness does not retain exactly its selected FIFO prefix",
            ));
        }
        for member in &witness.eligible_members {
            if let Some(record) = self.records.get(&member.allocation) {
                if record.view() != *member {
                    return Err(invalid(
                        "formation witness diverges from its BatchServer member record",
                    ));
                }
                if record.status != BatchMemberStatus::Ready {
                    return Err(invalid(
                        "selected formation witness member has the wrong lifecycle role",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(super) fn validate_witness_post_formation_tail(
        &self,
        receipt: &ActiveBatchReceipt,
        witness: &BatchFormationWitness,
    ) -> Result<(), EngineV2Error> {
        let invalid = |message: &str| EngineV2Error::KernelInvariant {
            phase: "batch-witness-closure",
            message: message.to_string(),
        };
        let current_group = self.queued_group(receipt.compatibility);
        let selected_tail = witness
            .eligible_members
            .last()
            .ok_or_else(|| invalid("formation witness has no selected FIFO head"))?
            .allocation;
        for allocation in current_group {
            #[cfg(test)]
            record_post_formation_tail_visit();
            let record = self
                .records
                .get(&allocation)
                .ok_or_else(|| invalid("post-formation FIFO member has no BatchServer record"))?;
            if allocation <= selected_tail
                || record.status != BatchMemberStatus::Queued
                || record.compatibility != receipt.compatibility
                || record.enqueued_at < receipt.formed_at
            {
                return Err(invalid(
                    "post-formation FIFO tail contains a pre-formation or nonqueued member",
                ));
            }
        }
        Ok(())
    }

    pub(in crate::engine_v2::resource) fn validate_witness(
        &self,
        receipt: &ActiveBatchReceipt,
        witness: &BatchFormationWitness,
    ) -> Result<(), EngineV2Error> {
        let invalid = |message: &str| EngineV2Error::KernelInvariant {
            phase: "batch-witness",
            message: message.to_string(),
        };
        let max_size = u64::try_from(self.max_size)
            .map_err(|_| EngineV2Error::IdentityOverflow("batch max size"))?;
        let eligible_count = witness.eligibility_authority.eligible_count;
        let selected_count = usize::try_from(witness.selected_count)
            .map_err(|_| EngineV2Error::IdentityOverflow("batch selected count"))?;
        if witness.resource != receipt.resource
            || witness.batch != receipt.batch
            || witness.formed_at != receipt.formed_at
            || witness.compatibility != receipt.compatibility
            || witness.evidence != receipt.evidence
            || witness.max_size != max_size
            || witness.timeout != self.timeout
            || selected_count == 0
            || selected_count != witness.eligible_members.len()
            || witness.eligibility_authority.compatibility != witness.compatibility
            || witness.selected_count > eligible_count
            || witness
                .eligible_members
                .iter()
                .any(|member| member.compatibility != witness.compatibility)
        {
            return Err(invalid("formation witness identity is noncanonical"));
        }
        let allocations = witness
            .eligible_members
            .iter()
            .map(|member| member.allocation)
            .collect::<BTreeSet<_>>();
        let instances = witness
            .eligible_members
            .iter()
            .map(|member| member.instance)
            .collect::<BTreeSet<_>>();
        if allocations.len() != witness.eligible_members.len()
            || instances.len() != witness.eligible_members.len()
            || witness
                .eligible_members
                .windows(2)
                .any(|pair| pair[0].allocation >= pair[1].allocation)
        {
            return Err(invalid(
                "formation witness repeats or reorders an eligible member",
            ));
        }
        match witness.evidence {
            BatchFormationEvidence::Capacity {
                eligible_count: evidence_count,
                max_size: evidence_max,
            } => {
                if evidence_count != eligible_count
                    || evidence_max != max_size
                    || eligible_count < max_size
                    || witness.selected_count != max_size
                {
                    return Err(invalid("formation witness capacity evidence is inexact"));
                }
            }
            BatchFormationEvidence::Timeout(timeout) => {
                let oldest = witness
                    .eligible_members
                    .first()
                    .ok_or_else(|| invalid("timeout witness has no eligible head"))?;
                let due = oldest.enqueued_at.checked_add(self.timeout)?;
                if eligible_count >= max_size
                    || witness.selected_count != eligible_count
                    || !self.issued_timeouts.contains(&timeout)
                    || timeout.resource != witness.resource
                    || timeout.compatibility != witness.compatibility
                    || timeout.head != oldest.allocation
                    || timeout.at != witness.formed_at
                    || due > witness.formed_at
                {
                    return Err(invalid("formation witness timeout evidence is inexact"));
                }
            }
        }
        let selected = witness.eligible_members.as_slice();
        if selected != receipt.members
            || witness.cost_function_version != self.cost.version()
            || witness.cost_function_signature != self.cost.normalized_signature()
            || self.cost.cost(selected)? != witness.formed_work
            || witness.formed_work != receipt.formed_work
            || witness.completion_events != receipt.completion_events
        {
            return Err(invalid(
                "formation witness selection, cost, or completion events diverge",
            ));
        }
        Ok(())
    }

    pub(in crate::engine_v2::resource) fn validate_receipt(
        &self,
        receipt: &ActiveBatchReceipt,
    ) -> Result<(), EngineV2Error> {
        self.validate_receipt_intrinsic(receipt)?;
        let invalid = |message: &str| EngineV2Error::KernelInvariant {
            phase: "batch-receipt",
            message: message.to_string(),
        };
        if receipt.members.iter().any(|member| {
            self.records.get(&member.allocation).is_some_and(|record| {
                record.status != BatchMemberStatus::Ready || record.view() != *member
            })
        }) {
            return Err(invalid("active receipt member formation is noncanonical"));
        }
        Ok(())
    }

    pub(super) fn validate_receipt_intrinsic(
        &self,
        receipt: &ActiveBatchReceipt,
    ) -> Result<(), EngineV2Error> {
        let invalid = |message: &str| EngineV2Error::KernelInvariant {
            phase: "batch-receipt",
            message: message.to_string(),
        };
        if receipt.resource != self.resource
            || receipt.members.is_empty()
            || receipt.leader != receipt.members[0].instance
            || receipt
                .members
                .iter()
                .any(|member| member.compatibility != receipt.compatibility)
        {
            return Err(invalid("active receipt member formation is noncanonical"));
        }
        let allocations = receipt
            .members
            .iter()
            .map(|member| member.allocation)
            .collect::<BTreeSet<_>>();
        let instances = receipt
            .members
            .iter()
            .map(|member| member.instance)
            .collect::<BTreeSet<_>>();
        if allocations.len() != receipt.members.len() || instances.len() != receipt.members.len() {
            return Err(invalid("active receipt repeats a member identity"));
        }
        if receipt.cost_function_version != self.cost.version()
            || receipt.cost_function_signature != self.cost.normalized_signature()
            || self.cost.cost(&receipt.members)? != receipt.formed_work
        {
            return Err(invalid("active receipt cost evidence is not authoritative"));
        }
        match receipt.evidence {
            BatchFormationEvidence::Capacity {
                eligible_count,
                max_size,
            } => {
                let configured = u64::try_from(self.max_size)
                    .map_err(|_| EngineV2Error::IdentityOverflow("batch max size"))?;
                if max_size != configured
                    || eligible_count < max_size
                    || receipt.members.len() != self.max_size
                {
                    return Err(invalid("active receipt capacity evidence is impossible"));
                }
            }
            BatchFormationEvidence::Timeout(timeout) => {
                if !self.discipline.is_event_driven()
                    || !self.issued_timeouts.contains(&timeout)
                    || timeout.resource != receipt.resource
                    || timeout.compatibility != receipt.compatibility
                    || timeout.head != receipt.members[0].allocation
                    || timeout.at != receipt.formed_at
                    || receipt.members.len() >= self.max_size
                {
                    return Err(invalid("active receipt timeout evidence is impossible"));
                }
            }
        }
        if receipt.physical_allocation.resource != receipt.controller
            || receipt.physical_allocation.instance != receipt.leader
            || receipt.physical_allocation.started_at != receipt.formed_at
            || receipt.descriptor.started_at != receipt.formed_at
            || receipt
                .descriptor
                .started_at
                .checked_add(receipt.descriptor.duration)?
                != receipt
                    .completion_events
                    .first()
                    .ok_or_else(|| invalid("active receipt has no member completion events"))?
                    .key
                    .at
        {
            return Err(invalid(
                "active receipt physical service interval is noncanonical",
            ));
        }
        let PublicQueueOrigin::Batch(origin) = receipt.descriptor.queue.origin else {
            return Err(invalid(
                "active receipt descriptor lacks a batch queue origin",
            ));
        };
        if origin.resource != receipt.resource
            || origin.batch != receipt.batch
            || origin.leader != receipt.leader
            || origin.compatibility != receipt.compatibility
            || receipt.completion_events.len() != receipt.members.len()
        {
            return Err(invalid(
                "active receipt public batch identity is noncanonical",
            ));
        }
        let completion_at = receipt
            .descriptor
            .started_at
            .checked_add(receipt.descriptor.duration)?;
        let mut sequences = BTreeSet::new();
        let mut events = BTreeSet::new();
        for (member, event) in receipt.members.iter().zip(&receipt.completion_events) {
            let canonical = ScheduledEvent::new(
                completion_at,
                event.key.sequence,
                EventPayload::Complete(member.instance),
            );
            if *event != canonical
                || !sequences.insert(event.key.sequence)
                || !events.insert(event.clone())
            {
                return Err(invalid(
                    "active receipt member completion identity diverges",
                ));
            }
        }
        Ok(())
    }
}
