#[cfg(test)]
use super::{record_batch_grouping_record_visit, record_batch_position_recovery_visit};
use super::{
    ActiveBatchReceipt, AllocationId, BTreeMap, BTreeSet, BatchCompletionAnchor,
    BatchCompletionAnchorEdit, BatchFormation, BatchFormationEvidence, BatchFormationReason,
    BatchFormationWitness, BatchMemberRecord, BatchMemberStatus, BatchQueueEdit, BatchReceiptEdit,
    BatchRecordEdit, BatchServer, BatchTimeoutEdit, BatchTimeoutEvent, BatchTransition,
    BatchWitnessEdit, CohortId, EngineV2Error, Tick, VecDeque, WindowId,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct QueuedGroupSummary {
    pub(super) compatibility: CohortId,
    pub(super) first_position: usize,
    pub(super) head: AllocationId,
    pub(super) head_enqueued_at: Tick,
    pub(super) len: usize,
}

#[derive(Clone, Debug)]
pub(super) struct ProjectedQueuedGroup {
    base_next: Option<AllocationId>,
    removed_base: BTreeSet<AllocationId>,
    inserted: VecDeque<AllocationId>,
    len: usize,
}

impl ProjectedQueuedGroup {
    pub(super) fn head(&self) -> Option<AllocationId> {
        match (self.base_next, self.inserted.front().copied()) {
            (Some(base), Some(inserted)) => Some(base.min(inserted)),
            (Some(base), None) => Some(base),
            (None, Some(inserted)) => Some(inserted),
            (None, None) => None,
        }
    }

    pub(super) fn pop_front(
        &mut self,
        base: Option<&BTreeSet<AllocationId>>,
    ) -> Option<AllocationId> {
        let head = self.head()?;
        if self.base_next == Some(head) {
            self.base_next = base.and_then(|base| {
                base.range((std::ops::Bound::Excluded(head), std::ops::Bound::Unbounded))
                    .find(|allocation| !self.removed_base.contains(allocation))
                    .copied()
            });
        } else {
            debug_assert_eq!(self.inserted.pop_front(), Some(head));
        }
        self.len -= 1;
        Some(head)
    }
}

pub(super) struct BatchTransitionBuilder<'a> {
    pub(super) server: &'a BatchServer,
    pub(super) now_after: Tick,
    pub(super) removed_queue: BTreeMap<AllocationId, usize>,
    pub(super) inserted_queue: Vec<(AllocationId, usize)>,
    pub(super) records: BTreeMap<AllocationId, Option<BatchMemberRecord>>,
    pub(super) next_boundary_after: Option<Tick>,
    pub(super) next_batch_after: u64,
    pub(super) issued_timeouts: BTreeMap<BatchTimeoutEvent, bool>,
    pub(super) active_receipts: BTreeMap<WindowId, Option<ActiveBatchReceipt>>,
    pub(super) formation_witnesses: BTreeMap<WindowId, Option<BatchFormationWitness>>,
    pub(super) completion_anchors: BTreeMap<WindowId, Option<BatchCompletionAnchor>>,
    pub(super) projected_groups: BTreeMap<CohortId, ProjectedQueuedGroup>,
    pub(super) touched_groups: BTreeSet<CohortId>,
    pub(super) due_groups: Option<BTreeSet<(AllocationId, CohortId)>>,
    pub(super) projected_has_ready_member: Option<bool>,
}

impl<'a> BatchTransitionBuilder<'a> {
    pub(super) fn new(server: &'a BatchServer) -> Self {
        Self {
            server,
            now_after: server.now,
            removed_queue: BTreeMap::new(),
            inserted_queue: Vec::new(),
            records: BTreeMap::new(),
            next_boundary_after: server.next_boundary,
            next_batch_after: server.next_batch,
            issued_timeouts: BTreeMap::new(),
            active_receipts: BTreeMap::new(),
            formation_witnesses: BTreeMap::new(),
            completion_anchors: BTreeMap::new(),
            projected_groups: BTreeMap::new(),
            touched_groups: BTreeSet::new(),
            due_groups: None,
            projected_has_ready_member: None,
        }
    }

    pub(super) fn record(&self, allocation: AllocationId) -> Option<&BatchMemberRecord> {
        match self.records.get(&allocation) {
            Some(Some(record)) => Some(record),
            Some(None) => None,
            None => self.server.records.get(&allocation),
        }
    }

    pub(super) fn set_record(
        &mut self,
        allocation: AllocationId,
        record: Option<BatchMemberRecord>,
    ) {
        let before = self.record(allocation).cloned();
        for compatibility in before
            .as_ref()
            .filter(|record| record.status == BatchMemberStatus::Queued)
            .map(|record| record.compatibility)
            .into_iter()
            .chain(
                record
                    .as_ref()
                    .filter(|record| record.status == BatchMemberStatus::Queued)
                    .map(|record| record.compatibility),
            )
        {
            self.touched_groups.insert(compatibility);
            self.projected_groups.remove(&compatibility);
        }
        self.records.insert(allocation, record);
        self.due_groups = None;
        self.projected_has_ready_member = None;
    }

    pub(super) fn ensure_projected_group(&mut self, compatibility: CohortId) {
        if self.projected_groups.contains_key(&compatibility) {
            return;
        }
        let base = self.server.records.queued_group(compatibility);
        let removed_base = self
            .records
            .iter()
            .filter_map(|(allocation, after)| {
                let before = self.server.records.get(allocation)?;
                (before.status == BatchMemberStatus::Queued
                    && before.compatibility == compatibility
                    && !after.as_ref().is_some_and(|record| {
                        record.status == BatchMemberStatus::Queued
                            && record.compatibility == compatibility
                    }))
                .then_some(*allocation)
            })
            .collect::<BTreeSet<_>>();
        let mut inserted = self
            .inserted_queue
            .iter()
            .filter_map(|(allocation, _)| {
                self.record(*allocation)
                    .filter(|record| {
                        record.status == BatchMemberStatus::Queued
                            && record.compatibility == compatibility
                    })
                    .map(|_| *allocation)
            })
            .collect::<Vec<_>>();
        inserted.sort_unstable();
        self.projected_groups.insert(
            compatibility,
            ProjectedQueuedGroup {
                base_next: base.and_then(|base| {
                    base.iter()
                        .find(|allocation| !removed_base.contains(allocation))
                        .copied()
                }),
                len: base.map_or(0, BTreeSet::len) - removed_base.len() + inserted.len(),
                removed_base,
                inserted: inserted.into(),
            },
        );
    }

    pub(super) fn has_ready_member(&mut self) -> bool {
        if let Some(has_ready) = self.projected_has_ready_member {
            return has_ready;
        }
        let mut ready_count = self.server.records.ready_count();
        for (allocation, after) in &self.records {
            let before_ready = self
                .server
                .records
                .get(allocation)
                .is_some_and(|record| record.status == BatchMemberStatus::Ready);
            let after_ready = after
                .as_ref()
                .is_some_and(|record| record.status == BatchMemberStatus::Ready);
            match (before_ready, after_ready) {
                (true, false) => ready_count -= 1,
                (false, true) => ready_count += 1,
                _ => {}
            }
        }
        let has_ready = ready_count != 0;
        self.projected_has_ready_member = Some(has_ready);
        has_ready
    }

    pub(super) fn base_group_summary(
        &self,
        compatibility: CohortId,
    ) -> Result<Option<QueuedGroupSummary>, EngineV2Error> {
        let Some(group) = self.server.records.queued_group(compatibility) else {
            return Ok(None);
        };
        let Some(head) = group.first().copied() else {
            return Ok(None);
        };
        let record =
            self.server
                .records
                .get(&head)
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "batch-boundary",
                    message: format!("allocation {} has no batch member", head.0),
                })?;
        Ok(Some(QueuedGroupSummary {
            compatibility,
            first_position: self
                .server
                .records
                .queued_position(head)
                .expect("queued group head has a position"),
            head,
            head_enqueued_at: record.enqueued_at,
            len: group.len(),
        }))
    }

    pub(super) fn group_summary(
        &mut self,
        compatibility: CohortId,
    ) -> Result<Option<QueuedGroupSummary>, EngineV2Error> {
        self.ensure_projected_group(compatibility);
        let Some(group) = self.projected_groups.get(&compatibility) else {
            return Ok(None);
        };
        let Some(head) = group.head() else {
            return Ok(None);
        };
        let record = self
            .record(head)
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "batch-boundary",
                message: format!("allocation {} has no batch member", head.0),
            })?;
        Ok(Some(QueuedGroupSummary {
            compatibility,
            first_position: self
                .server
                .records
                .queued_position(head)
                .or_else(|| {
                    self.inserted_queue
                        .iter()
                        .find_map(|(allocation, position)| {
                            (*allocation == head).then_some(*position)
                        })
                })
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "batch-boundary",
                    message: format!("allocation {} has no projected queue position", head.0),
                })?,
            head,
            head_enqueued_at: record.enqueued_at,
            len: group.len,
        }))
    }

    pub(super) fn due_reason(
        &self,
        group: QueuedGroupSummary,
    ) -> Result<Option<BatchFormationReason>, EngineV2Error> {
        if group.len >= self.server.max_size {
            return Ok(Some(BatchFormationReason::Capacity));
        }
        Ok(
            (group.head_enqueued_at.checked_add(self.server.timeout)? <= self.now_after)
                .then_some(BatchFormationReason::Timeout),
        )
    }

    pub(super) fn ensure_due_groups(&mut self) -> Result<(), EngineV2Error> {
        if self.due_groups.is_some() {
            return Ok(());
        }
        let mut due = BTreeSet::new();
        if !(self.server.discipline.is_cohort() && self.has_ready_member()) {
            for (head, compatibility) in self.server.records.capacity_groups() {
                if !self.touched_groups.contains(&compatibility) {
                    due.insert((head, compatibility));
                }
            }
            for (arrival, head, compatibility) in self.server.records.head_arrivals() {
                if arrival.checked_add(self.server.timeout)? > self.now_after {
                    break;
                }
                if !self.touched_groups.contains(&compatibility) {
                    due.insert((head, compatibility));
                }
            }
            let touched = self.touched_groups.iter().copied().collect::<Vec<_>>();
            for compatibility in touched {
                if let Some(group) = self.group_summary(compatibility)? {
                    if self.due_reason(group)?.is_some() {
                        due.insert((group.head, compatibility));
                    }
                }
            }
        }
        self.due_groups = Some(due);
        Ok(())
    }

    pub(super) fn refresh_due_group(
        &mut self,
        compatibility: CohortId,
    ) -> Result<(), EngineV2Error> {
        if self.due_groups.is_none() {
            return Ok(());
        }
        if let Some(group) = self.group_summary(compatibility)? {
            if self.due_reason(group)?.is_some() {
                self.due_groups
                    .as_mut()
                    .expect("checked above")
                    .insert((group.head, compatibility));
            }
        }
        Ok(())
    }

    pub(super) fn timeout_event(&mut self) -> Result<Option<BatchTimeoutEvent>, EngineV2Error> {
        if self.server.discipline.is_cohort() && self.has_ready_member() {
            return Ok(None);
        }
        let mut boundary = None::<BatchTimeoutEvent>;
        let mut summaries = Vec::new();
        if let Some((_, compatibility)) = self
            .server
            .records
            .capacity_groups()
            .find(|(_, compatibility)| !self.touched_groups.contains(compatibility))
        {
            if let Some(group) = self.base_group_summary(compatibility)? {
                summaries.push(group);
            }
        }
        for (arrival, _, compatibility) in self.server.records.head_arrivals() {
            if self.touched_groups.contains(&compatibility) {
                continue;
            }
            let due = arrival.checked_add(self.server.timeout)? <= self.now_after;
            if due {
                if let Some(group) = self.base_group_summary(compatibility)? {
                    summaries.push(group);
                }
            } else {
                if let Some(group) = self.base_group_summary(compatibility)? {
                    summaries.push(group);
                }
                break;
            }
        }
        let touched = self.touched_groups.iter().copied().collect::<Vec<_>>();
        for compatibility in touched {
            if let Some(group) = self.group_summary(compatibility)? {
                summaries.push(group);
            }
        }
        for group in summaries {
            let raw_candidate = if group.len >= self.server.max_size {
                self.now_after
            } else {
                group.head_enqueued_at.checked_add(self.server.timeout)?
            };
            let event = BatchTimeoutEvent {
                resource: self.server.resource,
                compatibility: group.compatibility,
                head: group.head,
                at: raw_candidate.max(self.now_after),
            };
            if boundary.as_ref().is_none_or(|current| {
                (event.at, event.head, event.compatibility)
                    < (current.at, current.head, current.compatibility)
            }) {
                boundary = Some(event);
            }
        }
        Ok(boundary)
    }

    pub(super) fn next_due_group(
        &mut self,
    ) -> Result<Option<(QueuedGroupSummary, BatchFormationReason)>, EngineV2Error> {
        self.ensure_due_groups()?;
        let Some((_, compatibility)) = self
            .due_groups
            .as_ref()
            .and_then(|groups| groups.first().copied())
        else {
            return Ok(None);
        };
        let group =
            self.group_summary(compatibility)?
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "batch-boundary",
                    message: "due compatibility group has no queued members".to_string(),
                })?;
        let reason = self
            .due_reason(group)?
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "batch-boundary",
                message: "due compatibility group lost its due boundary".to_string(),
            })?;
        Ok(Some((group, reason)))
    }

    pub(super) fn recalculate_boundary(&mut self) -> Result<(), EngineV2Error> {
        let event = self.timeout_event()?;
        self.next_boundary_after = event.map(|event| event.at);
        if self.server.discipline.is_event_driven() {
            if let Some(timeout) = event {
                let before = self.server.issued_timeouts.contains(&timeout);
                let after = self
                    .issued_timeouts
                    .get(&timeout)
                    .copied()
                    .unwrap_or(before);
                if !after {
                    self.issued_timeouts.insert(timeout, true);
                }
            }
        }
        Ok(())
    }

    pub(super) fn form_batch(
        &mut self,
        compatibility: CohortId,
        reason: BatchFormationReason,
        evidence: BatchFormationEvidence,
    ) -> Result<BatchFormation, EngineV2Error> {
        let group_before =
            self.group_summary(compatibility)?
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "batch-formation",
                    message: "due batch has no members".to_string(),
                })?;
        let eligibility_authority = self
            .server
            .records
            .authority(compatibility, group_before.len)?;
        if let Some(due) = self.due_groups.as_mut() {
            due.remove(&(group_before.head, compatibility));
        }
        let base = self.server.records.queued_group(compatibility);
        let mut selected = Vec::with_capacity(self.server.max_size.min(group_before.len));
        for _ in 0..self.server.max_size {
            let allocation = self
                .projected_groups
                .get_mut(&compatibility)
                .and_then(|group| group.pop_front(base));
            let Some(allocation) = allocation else {
                break;
            };
            let position = self
                .server
                .records
                .queued_position(allocation)
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "batch-formation",
                    message: format!(
                        "allocation {} has no canonical queue position",
                        allocation.0
                    ),
                })?;
            selected.push((position, allocation));
        }
        if selected.is_empty() {
            return Err(EngineV2Error::KernelInvariant {
                phase: "batch-formation",
                message: "due batch has no members".to_string(),
            });
        }
        let mut views = Vec::with_capacity(selected.len());
        for (position, allocation) in &selected {
            #[cfg(test)]
            record_batch_grouping_record_visit();
            let mut record = self.record(*allocation).cloned().ok_or_else(|| {
                EngineV2Error::KernelInvariant {
                    phase: "batch-formation",
                    message: format!("allocation {} has no batch member", allocation.0),
                }
            })?;
            record.status = BatchMemberStatus::Ready;
            views.push(record.view());
            self.set_record(*allocation, Some(record));
            self.removed_queue.insert(*allocation, *position);
        }
        if self.server.discipline.is_cohort() {
            self.projected_has_ready_member = Some(true);
            if let Some(due) = self.due_groups.as_mut() {
                due.clear();
            }
        } else {
            self.refresh_due_group(compatibility)?;
        }
        let cost = self.server.cost.cost(&views)?;
        let batch = WindowId(self.next_batch_after);
        self.next_batch_after = self
            .next_batch_after
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("batch"))?;
        Ok(BatchFormation {
            id: batch,
            resource: self.server.resource,
            compatibility,
            allocations: selected.iter().map(|(_, allocation)| *allocation).collect(),
            members: views.iter().map(|member| member.instance).collect(),
            formed_at: self.now_after,
            reason,
            cost,
            discipline: self.server.discipline,
            eligible_member_views: views.clone(),
            member_views: views,
            evidence,
            eligibility_authority,
        })
    }

    pub(super) fn transition(self) -> BatchTransition {
        let queue = self
            .removed_queue
            .iter()
            .map(|(allocation, position)| {
                #[cfg(test)]
                record_batch_position_recovery_visit();
                BatchQueueEdit {
                    allocation: *allocation,
                    before_position: Some(*position),
                    after_position: None,
                }
            })
            .chain(
                self.inserted_queue
                    .into_iter()
                    .map(|(allocation, position)| BatchQueueEdit {
                        allocation,
                        before_position: None,
                        after_position: Some(position),
                    }),
            )
            .collect();
        let records = self
            .records
            .into_iter()
            .map(|(allocation, after)| BatchRecordEdit {
                allocation,
                before: self.server.records.get(&allocation).cloned(),
                after,
            })
            .collect();
        let issued_timeouts = self
            .issued_timeouts
            .into_iter()
            .filter_map(|(timeout, after)| {
                let before = self.server.issued_timeouts.contains(&timeout);
                (before != after).then_some(BatchTimeoutEdit {
                    timeout,
                    before,
                    after,
                })
            })
            .collect();
        let active_receipts = self
            .active_receipts
            .into_iter()
            .map(|(batch, after)| BatchReceiptEdit {
                batch,
                before: self.server.active_receipts.get(&batch).cloned(),
                after,
            })
            .collect();
        let formation_witnesses = self
            .formation_witnesses
            .into_iter()
            .map(|(batch, after)| BatchWitnessEdit {
                batch,
                before: self.server.formation_witnesses.get(&batch).cloned(),
                after,
            })
            .collect();
        let completion_anchors = self
            .completion_anchors
            .into_iter()
            .map(|(batch, after)| BatchCompletionAnchorEdit {
                batch,
                before: self.server.completion_anchors.get(&batch).cloned(),
                after,
            })
            .collect();
        BatchTransition {
            discipline: self.server.discipline,
            now_before: self.server.now,
            now_after: self.now_after,
            queue,
            records,
            next_boundary_before: self.server.next_boundary,
            next_boundary_after: self.next_boundary_after,
            next_batch_before: self.server.next_batch,
            next_batch_after: self.next_batch_after,
            issued_timeouts,
            active_receipts,
            formation_witnesses,
            completion_anchors,
        }
    }
}
