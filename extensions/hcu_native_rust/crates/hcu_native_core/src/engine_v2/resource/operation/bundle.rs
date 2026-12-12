use super::{
    invariant, Allocation, AllocationId, AllocationMappingEndpoint, BTreeMap, BTreeSet,
    BatchTimeoutEvent, EngineV2Error, InstanceId, MapEdit, ResourceArbiter,
    ResourceBundleOperation, ResourceEffect, ResourceEntry, ResourceId, ResourceJournal,
    ResourceOperationKind, ResourceOperationOutcome, Tick,
};
#[cfg(test)]
use super::{
    ActiveBatchReceipt, BatchCompletionAnchor, BatchFormationWitness, BatchMemberRecord,
    BatchMemberStatus, CapacityVector, LaneId, RouteRecordTestMutation, SequenceEdit, SetEdit,
};

pub(crate) type PreparedBatchTimeoutAuthority = (Vec<ResourceId>, Vec<BatchTimeoutEvent>);

impl ResourceBundleOperation {
    #[cfg(test)]
    pub(in crate::engine_v2) fn replay_shape_for_test(&self) -> String {
        let journals = self
            .effects
            .iter()
            .map(|effect| match &effect.journal {
                ResourceJournal::Availability(_) => "availability",
                ResourceJournal::Capacity(_) => "capacity",
                ResourceJournal::Exclusive(_) => "exclusive",
                ResourceJournal::Replicated(_) => "replicated",
                ResourceJournal::DivisibleReserved(_) => "divisible_reserved",
                ResourceJournal::DivisibleShared(_) => "divisible_shared",
                ResourceJournal::Preemptive(_) => "preemptive",
                ResourceJournal::Partitioned(_) => "partitioned",
                ResourceJournal::Route(_) => "route",
                ResourceJournal::Buffer(_) => "buffer",
                ResourceJournal::Batch(_) => "batch",
                ResourceJournal::Lock(_) => "lock",
            })
            .collect::<Vec<_>>()
            .join(",");
        format!("{:?}[{journals}]", self.kind)
    }

    pub(crate) fn instance(&self) -> Option<InstanceId> {
        self.instance
    }

    pub fn allocations(&self) -> &[Allocation] {
        &self.allocations
    }

    pub fn outcome(&self) -> &ResourceOperationOutcome {
        &self.outcome
    }

    pub(crate) const fn allocation_frontier(&self) -> (u64, u64) {
        (self.next_allocation_before, self.next_allocation_after)
    }

    pub fn effect_count(&self) -> usize {
        self.effects.len()
    }

    pub fn touched_resource_count(&self) -> usize {
        self.effects.len()
    }

    pub(crate) fn touched_resource_ids(&self) -> impl Iterator<Item = ResourceId> + '_ {
        self.effects.iter().map(|effect| effect.resource)
    }

    pub fn journal_units(&self) -> usize {
        self.effects.iter().map(ResourceEffect::journal_units).sum()
    }

    pub fn arithmetic_progress_effects(&self) -> usize {
        self.effects
            .iter()
            .map(ResourceEffect::arithmetic_progress_effects)
            .sum()
    }

    pub(crate) fn prepared_batch_timeout_authority(
        &self,
    ) -> Result<Option<PreparedBatchTimeoutAuthority>, EngineV2Error> {
        let mut resources = BTreeSet::new();
        let mut newly_issued = BTreeSet::new();
        for effect in &self.effects {
            let ResourceJournal::Batch(batch) = &effect.journal else {
                continue;
            };
            resources.insert(effect.resource);
            for edit in &batch.issued_timeouts {
                if edit.value.resource != effect.resource {
                    return Err(invariant(
                        "batch timeout token targets a different resource",
                    ));
                }
                match (edit.before, edit.after) {
                    (false, true) => {
                        if !newly_issued.insert(edit.value) {
                            return Err(invariant(
                                "prepared admission issues a duplicate batch timeout token",
                            ));
                        }
                    }
                    (true, false) => {}
                    _ => {
                        return Err(invariant(
                            "batch timeout journal contains an unchanged endpoint",
                        ))
                    }
                }
            }
        }
        if resources.is_empty() {
            return Ok(None);
        }
        if self.kind != ResourceOperationKind::Admit {
            return Err(invariant(
                "prepared batch timeout authority belongs to a non-admission operation",
            ));
        }
        let mut newly_issued = newly_issued.into_iter().collect::<Vec<_>>();
        newly_issued.sort_by_key(|timeout| {
            (
                timeout.at,
                timeout.resource,
                timeout.compatibility,
                timeout.head,
            )
        });
        Ok(Some((resources.into_iter().collect(), newly_issued)))
    }

    pub(crate) fn batch_resource_ids(&self) -> Vec<ResourceId> {
        self.effects
            .iter()
            .filter_map(|effect| {
                matches!(&effect.journal, ResourceJournal::Batch(_)).then_some(effect.resource)
            })
            .collect()
    }

    pub(crate) fn newly_issued_batch_timeouts(
        &self,
    ) -> Result<Vec<BatchTimeoutEvent>, EngineV2Error> {
        let mut additions = BTreeSet::new();
        for effect in &self.effects {
            let ResourceJournal::Batch(batch) = &effect.journal else {
                continue;
            };
            for edit in &batch.issued_timeouts {
                if edit.value.resource != effect.resource || edit.before == edit.after {
                    return Err(invariant("batch timeout journal endpoint is noncanonical"));
                }
                if !edit.before && edit.after && !additions.insert(edit.value) {
                    return Err(invariant("batch timeout journal repeats an issued token"));
                }
            }
        }
        let mut additions = additions.into_iter().collect::<Vec<_>>();
        additions.sort_by_key(|timeout| {
            (
                timeout.at,
                timeout.resource,
                timeout.compatibility,
                timeout.head,
            )
        });
        Ok(additions)
    }

    pub(in crate::engine_v2::resource) fn reconcile_batch_timeout_authority(
        &mut self,
        resource: ResourceId,
        entry: &ResourceEntry,
        frontier: &BTreeSet<BatchTimeoutEvent>,
    ) -> Result<(), EngineV2Error> {
        let mut matches = self
            .effects
            .iter_mut()
            .filter(|effect| effect.resource == resource);
        let effect = matches.next().ok_or_else(|| {
            invariant("batch timeout reconciliation has no touched resource effect")
        })?;
        if matches.next().is_some() {
            return Err(invariant(
                "batch timeout reconciliation repeats a resource effect",
            ));
        }
        effect.preflight(entry, false)?;
        let ResourceArbiter::Batch(server) = &entry.arbiter else {
            return Err(invariant(
                "batch timeout reconciliation targets a non-batch resource",
            ));
        };
        effect.reconcile_batch_timeout_authority(server, frontier)
    }

    #[cfg(test)]
    pub(crate) fn mutate_reserved_progress_identity_for_test(&mut self) -> bool {
        self.effects.iter_mut().any(|effect| {
            let ResourceJournal::DivisibleReserved(effect) = &mut effect.journal else {
                return false;
            };
            let Some(progress) = effect.progress.first_mut() else {
                return false;
            };
            progress.allocation = AllocationId(progress.allocation.0.saturating_add(1));
            true
        })
    }

    #[cfg(test)]
    pub(crate) fn set_outcome_next_boundary_for_test(&mut self, boundary: Option<Tick>) {
        self.outcome.next_boundary = boundary;
    }

    pub(in crate::engine_v2::resource) fn validate_batch_anchor_lifecycle(
        &self,
    ) -> Result<(), EngineV2Error> {
        for effect in &self.effects {
            let ResourceJournal::Batch(batch) = &effect.journal else {
                continue;
            };
            for edit in &batch.completion_anchors {
                match (&edit.before, &edit.after) {
                    (None, Some(anchor))
                        if self.kind == ResourceOperationKind::BatchFormation
                            && anchor.resource == effect.resource
                            && anchor.batch == edit.key
                            && self.outcome.formed_batches.iter().any(|formation| {
                                formation.resource == anchor.resource
                                    && formation.id == anchor.batch
                                    && formation.members == anchor.members
                            }) => {}
                    (Some(anchor), None)
                        if matches!(
                            self.kind,
                            ResourceOperationKind::Cancel | ResourceOperationKind::Complete
                        ) && anchor.resource == effect.resource
                            && anchor.batch == edit.key => {}
                    _ => {
                        return Err(invariant(
                            "batch completion anchor has a noncanonical lifecycle edit",
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn matches_admission(
        &self,
        instance: InstanceId,
        allocations: &[Allocation],
    ) -> bool {
        matches!(
            self.kind,
            ResourceOperationKind::Admit | ResourceOperationKind::Preempt
        ) && self.instance == Some(instance)
            && self.allocations == allocations
            && self.outcome.started == allocations
    }

    pub(crate) fn matches_completion(
        &self,
        instance: InstanceId,
        allocations: &[Allocation],
    ) -> bool {
        self.kind == ResourceOperationKind::Complete
            && self.instance == Some(instance)
            && self.allocations == allocations
            && self.outcome.released == allocations
    }

    pub(crate) fn matches_cancellation(
        &self,
        instance: InstanceId,
        allocations: &[Allocation],
    ) -> bool {
        self.kind == ResourceOperationKind::Cancel
            && self.instance == Some(instance)
            && self.allocations == allocations
            && self.outcome.released == allocations
            && self.outcome.boundary_completed.is_empty()
    }

    pub(crate) fn matches_ownership_release(
        &self,
        instance: InstanceId,
        allocations: &[Allocation],
    ) -> bool {
        self.kind == ResourceOperationKind::OwnershipRelease
            && self.instance == Some(instance)
            && self.allocations == allocations
            && self.outcome.released == allocations
    }

    pub(crate) fn is_admission(&self) -> bool {
        matches!(
            self.kind,
            ResourceOperationKind::Admit | ResourceOperationKind::Preempt
        )
    }

    pub(crate) fn is_preemption(&self) -> bool {
        self.kind == ResourceOperationKind::Preempt
    }

    pub(crate) fn is_resume(&self) -> bool {
        self.kind == ResourceOperationKind::Resume
    }

    pub(crate) fn is_topology(&self) -> bool {
        self.kind == ResourceOperationKind::Topology
    }

    pub(crate) fn preempted_allocations(&self) -> &[AllocationId] {
        &self.outcome.preempted
    }

    pub(crate) fn resumed_allocations(&self) -> &[AllocationId] {
        &self.outcome.resumed
    }

    pub(crate) fn projects_pause_state(
        &self,
        allocation: AllocationId,
        current: Option<bool>,
        applying: bool,
    ) -> Option<bool> {
        let target = if applying {
            if self.kind == ResourceOperationKind::Preempt
                && self.outcome.preempted.contains(&allocation)
            {
                Some(true)
            } else if self.kind == ResourceOperationKind::Resume
                && self.outcome.resumed.contains(&allocation)
            {
                Some(false)
            } else {
                None
            }
        } else if self.kind == ResourceOperationKind::Preempt
            && self.outcome.preempted.contains(&allocation)
        {
            Some(false)
        } else if self.kind == ResourceOperationKind::Resume
            && self.outcome.resumed.contains(&allocation)
        {
            Some(true)
        } else {
            None
        };
        target.or(current)
    }

    pub(crate) fn is_completion(&self) -> bool {
        self.kind == ResourceOperationKind::Complete
    }

    pub(crate) fn is_cancellation(&self) -> bool {
        self.kind == ResourceOperationKind::Cancel
    }

    pub(crate) fn is_buffer_claim(&self) -> bool {
        self.kind == ResourceOperationKind::BufferClaim
    }

    pub(crate) fn advance_frontier(&self) -> Option<(Tick, Tick)> {
        (self.kind == ResourceOperationKind::Advance)
            .then_some((self.advance_frontier_before, self.advance_frontier_after))
    }

    pub(crate) fn matches_batch_service_start(
        &self,
        instance: InstanceId,
        allocations: &[Allocation],
    ) -> bool {
        self.kind == ResourceOperationKind::BatchServiceStart
            && self.instance == Some(instance)
            && self.allocations == allocations
            && self.outcome.started == allocations
    }

    pub(in crate::engine_v2::resource) fn mark_ownership_release(&mut self) {
        self.kind = ResourceOperationKind::OwnershipRelease;
    }

    pub(in crate::engine_v2::resource) fn mark_batch_service_start(&mut self) {
        self.kind = ResourceOperationKind::BatchServiceStart;
    }

    pub(crate) fn update_allocation_count(
        &self,
        mut count: usize,
        applying: bool,
    ) -> Result<usize, EngineV2Error> {
        for edit in &self.mappings {
            let (before, after) = if applying {
                (edit.before, edit.after)
            } else {
                (edit.after, edit.before)
            };
            count = match (before, after) {
                (None, Some(_)) => count
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("resource allocation count"))?,
                (Some(_), None) => count.checked_sub(1).ok_or_else(|| {
                    invariant("resource operation removes an absent allocation mapping")
                })?,
                _ => count,
            };
        }
        Ok(count)
    }

    pub(crate) fn allocation_mapping_endpoints(
        &self,
    ) -> impl Iterator<Item = AllocationMappingEndpoint> + '_ {
        self.mappings.iter().map(|edit| {
            (
                edit.allocation,
                edit.before
                    .map(|owner| (owner.resource, owner.instance, owner.lock)),
                edit.after
                    .map(|owner| (owner.resource, owner.instance, owner.lock)),
            )
        })
    }

    pub(crate) fn active_batch_receipt_edit_keys(
        &self,
    ) -> Vec<(ResourceId, crate::engine_v2::WindowId)> {
        self.effects
            .iter()
            .flat_map(|effect| match &effect.journal {
                ResourceJournal::Batch(batch) => batch
                    .active_receipts
                    .iter()
                    .map(|edit| (effect.resource, edit.key))
                    .chain(
                        batch
                            .formation_witnesses
                            .iter()
                            .map(|edit| (effect.resource, edit.key)),
                    )
                    .chain(
                        batch
                            .completion_anchors
                            .iter()
                            .map(|edit| (effect.resource, edit.key)),
                    )
                    .collect(),
                _ => Vec::new(),
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn active_batch_receipt_endpoint_mut(
        &mut self,
        applying: bool,
    ) -> Option<&mut ActiveBatchReceipt> {
        self.effects.iter_mut().find_map(|effect| {
            let ResourceJournal::Batch(batch) = &mut effect.journal else {
                return None;
            };
            batch.active_receipts.iter_mut().find_map(|edit| {
                if applying {
                    edit.after.as_mut()
                } else {
                    edit.before.as_mut()
                }
            })
        })
    }

    #[cfg(test)]
    pub(crate) fn active_batch_witness_endpoint_mut(
        &mut self,
        applying: bool,
    ) -> Option<&mut BatchFormationWitness> {
        self.effects.iter_mut().find_map(|effect| {
            let ResourceJournal::Batch(batch) = &mut effect.journal else {
                return None;
            };
            batch.formation_witnesses.iter_mut().find_map(|edit| {
                if applying {
                    edit.after.as_mut()
                } else {
                    edit.before.as_mut()
                }
            })
        })
    }

    #[cfg(test)]
    pub(crate) fn active_batch_anchor_endpoint_mut(
        &mut self,
        applying: bool,
    ) -> Option<&mut BatchCompletionAnchor> {
        self.effects.iter_mut().find_map(|effect| {
            let ResourceJournal::Batch(batch) = &mut effect.journal else {
                return None;
            };
            batch.completion_anchors.iter_mut().find_map(|edit| {
                if applying {
                    edit.after.as_mut()
                } else {
                    edit.before.as_mut()
                }
            })
        })
    }

    #[cfg(test)]
    pub(crate) fn mutate_route_endpoint_for_test(
        &mut self,
        applying: bool,
        mutation: RouteRecordTestMutation,
    ) -> bool {
        self.effects.iter_mut().any(|effect| {
            let journal = &mut effect.journal;
            let ResourceJournal::Route(route) = journal else {
                return false;
            };
            if matches!(mutation, RouteRecordTestMutation::WrongAggregate) {
                let Some(edit) = route.used.first_mut() else {
                    return false;
                };
                if applying {
                    edit.after = Some(CapacityVector::ZERO);
                } else {
                    edit.before = Some(CapacityVector::ZERO);
                }
                return true;
            }
            let Some(record) = route.allocations.iter_mut().find_map(|edit| {
                if applying {
                    edit.after.as_mut()
                } else {
                    edit.before.as_mut()
                }
            }) else {
                return false;
            };
            record.apply_test_mutation(mutation);
            true
        })
    }

    #[cfg(test)]
    pub(crate) fn mutate_partitioned_lane_endpoint_for_test(
        &mut self,
        applying: bool,
        lane: LaneId,
    ) -> Option<AllocationId> {
        let allocation = self.effects.iter_mut().find_map(|effect| {
            let ResourceJournal::Partitioned(partitioned) = &mut effect.journal else {
                return None;
            };
            partitioned.allocations.iter_mut().find_map(|edit| {
                let endpoint = if applying {
                    edit.after.as_mut()
                } else {
                    edit.before.as_mut()
                }?;
                endpoint.lane = Some(lane);
                Some(endpoint.id)
            })
        })?;
        for endpoint in self
            .allocations
            .iter_mut()
            .chain(&mut self.outcome.started)
            .chain(&mut self.outcome.released)
            .filter(|endpoint| endpoint.id == allocation)
        {
            endpoint.lane = Some(lane);
        }
        Some(allocation)
    }

    #[cfg(test)]
    pub(crate) fn mutate_buffer_queue_position_for_test(
        &mut self,
        applying: bool,
        position: usize,
    ) -> bool {
        self.effects.iter_mut().any(|effect| {
            let journal = &mut effect.journal;
            let ResourceJournal::Buffer(buffer) = journal else {
                return false;
            };
            let Some(edit) = buffer.queue.first_mut() else {
                return false;
            };
            if applying {
                edit.after_position = Some(position);
            } else {
                edit.before_position = Some(position);
            }
            true
        })
    }

    #[cfg(test)]
    pub(crate) fn coherently_reorder_batch_endpoint_for_test(&mut self, applying: bool) -> bool {
        let rewrite_event = |event: &mut crate::engine_v2::ScheduledEvent, member: InstanceId| {
            *event = crate::engine_v2::ScheduledEvent::new(
                event.key.at,
                event.key.sequence,
                crate::engine_v2::EventPayload::Complete(member),
            );
        };
        let mut changed = false;
        for effect in &mut self.effects {
            let ResourceJournal::Batch(batch) = &mut effect.journal else {
                continue;
            };
            for edit in &mut batch.active_receipts {
                let endpoint = if applying {
                    edit.after.as_mut()
                } else {
                    edit.before.as_mut()
                };
                let Some(receipt) = endpoint.filter(|receipt| receipt.members.len() >= 3) else {
                    continue;
                };
                receipt.members.swap(1, 2);
                rewrite_event(
                    &mut receipt.completion_events[1],
                    receipt.members[1].instance,
                );
                rewrite_event(
                    &mut receipt.completion_events[2],
                    receipt.members[2].instance,
                );
                changed = true;
            }
            for edit in &mut batch.formation_witnesses {
                let endpoint = if applying {
                    edit.after.as_mut()
                } else {
                    edit.before.as_mut()
                };
                let Some(witness) = endpoint.filter(|witness| witness.eligible_members.len() >= 3)
                else {
                    continue;
                };
                witness.eligible_members.swap(1, 2);
                rewrite_event(
                    &mut witness.completion_events[1],
                    witness.eligible_members[1].instance,
                );
                rewrite_event(
                    &mut witness.completion_events[2],
                    witness.eligible_members[2].instance,
                );
                changed = true;
            }
            for edit in &mut batch.completion_anchors {
                let endpoint = if applying {
                    edit.after.as_mut()
                } else {
                    edit.before.as_mut()
                };
                let Some(anchor) = endpoint.filter(|anchor| anchor.members.len() >= 3) else {
                    continue;
                };
                anchor.members.swap(1, 2);
                rewrite_event(&mut anchor.events[1], anchor.members[1]);
                rewrite_event(&mut anchor.events[2], anchor.members[2]);
                changed = true;
            }
        }
        if applying {
            for formation in &mut self.outcome.formed_batches {
                if formation.members.len() < 3 || formation.eligible_member_views.len() < 3 {
                    continue;
                }
                formation.allocations.swap(1, 2);
                formation.members.swap(1, 2);
                formation.member_views.swap(1, 2);
                formation.eligible_member_views.swap(1, 2);
                changed = true;
            }
        }
        changed
    }

    #[cfg(test)]
    pub(crate) fn set_timeout_token_endpoints_for_test(
        &mut self,
        timeout: crate::engine_v2::BatchTimeoutEvent,
        before: bool,
        after: bool,
    ) -> bool {
        let Some(batch) = self.effects.iter_mut().find_map(|effect| {
            if effect.resource != timeout.resource {
                return None;
            }
            let ResourceJournal::Batch(batch) = &mut effect.journal else {
                return None;
            };
            Some(batch)
        }) else {
            return false;
        };
        if let Some(edit) = batch
            .issued_timeouts
            .iter_mut()
            .find(|edit| edit.value == timeout)
        {
            edit.before = before;
            edit.after = after;
        } else {
            batch.issued_timeouts.push(SetEdit {
                value: timeout,
                before,
                after,
            });
        }
        true
    }

    #[cfg(test)]
    pub(in crate::engine_v2::resource) fn set_batch_member_ready_endpoint_for_test(
        &mut self,
        applying: bool,
        record: BatchMemberRecord,
        queue_position: usize,
    ) -> bool {
        let Some(batch) = self.effects.iter_mut().find_map(|effect| {
            if effect.resource != record.allocation.resource {
                return None;
            }
            let ResourceJournal::Batch(batch) = &mut effect.journal else {
                return None;
            };
            Some(batch)
        }) else {
            return false;
        };
        let mut ready = record.clone();
        ready.status = BatchMemberStatus::Ready;
        let (before_record, after_record, before_position, after_position) = if applying {
            (record, ready, Some(queue_position), None)
        } else {
            (ready, record, None, Some(queue_position))
        };
        batch.records.push(MapEdit {
            key: before_record.allocation.id,
            before: Some(before_record.clone()),
            after: Some(after_record),
        });
        batch.queue.push(SequenceEdit {
            value: before_record.allocation.id,
            before_position,
            after_position,
        });
        true
    }

    #[cfg(test)]
    pub(crate) fn retain_removed_batch_anchor_mut(&mut self) -> Option<&mut BatchCompletionAnchor> {
        self.effects.iter_mut().find_map(|effect| {
            let ResourceJournal::Batch(batch) = &mut effect.journal else {
                return None;
            };
            let edit = batch
                .completion_anchors
                .iter_mut()
                .find(|edit| edit.before.is_some() && edit.after.is_none())?;
            edit.after = edit.before.clone();
            edit.after.as_mut()
        })
    }

    #[cfg(test)]
    pub(crate) fn drop_inserted_batch_anchor(&mut self) -> bool {
        self.effects.iter_mut().any(|effect| {
            let ResourceJournal::Batch(batch) = &mut effect.journal else {
                return false;
            };
            let Some(edit) = batch
                .completion_anchors
                .iter_mut()
                .find(|edit| edit.before.is_none() && edit.after.is_some())
            else {
                return false;
            };
            edit.after = None;
            true
        })
    }

    #[cfg(test)]
    pub(crate) fn set_batch_member_status_endpoint(
        &mut self,
        applying: bool,
        allocation: AllocationId,
        status: BatchMemberStatus,
    ) -> bool {
        self.effects.iter_mut().any(|effect| {
            let ResourceJournal::Batch(batch) = &mut effect.journal else {
                return false;
            };
            let Some(edit) = batch.records.iter_mut().find(|edit| edit.key == allocation) else {
                return false;
            };
            let endpoint = if applying {
                edit.after.as_mut()
            } else {
                edit.before.as_mut()
            };
            let Some(record) = endpoint else {
                return false;
            };
            record.status = status;
            true
        })
    }

    #[cfg(test)]
    pub(crate) fn remove_batch_member_record_endpoint(
        &mut self,
        applying: bool,
        allocation: AllocationId,
    ) -> bool {
        self.effects.iter_mut().any(|effect| {
            let ResourceJournal::Batch(batch) = &mut effect.journal else {
                return false;
            };
            let Some(edit) = batch.records.iter_mut().find(|edit| edit.key == allocation) else {
                return false;
            };
            if applying {
                edit.after = None;
            } else {
                edit.before = None;
            }
            true
        })
    }

    pub(crate) fn project_allocation_record(
        &self,
        allocation: AllocationId,
        current: Option<Allocation>,
        applying: bool,
    ) -> Option<Allocation> {
        let endpoint = self
            .mappings
            .iter()
            .find(|edit| edit.allocation == allocation)
            .map(|edit| if applying { edit.after } else { edit.before });
        match endpoint {
            None => current,
            Some(None) => None,
            Some(Some(_)) => self
                .allocations
                .iter()
                .find(|record| record.id == allocation)
                .cloned(),
        }
    }

    pub(crate) fn preflight_chain<'a>(
        operations: impl IntoIterator<Item = &'a Self>,
    ) -> Result<(), EngineV2Error> {
        let mut next_allocation = None;
        let mut revisions = BTreeMap::new();
        let mut mappings = BTreeMap::new();
        for operation in operations {
            if next_allocation.is_some_and(|expected| expected != operation.next_allocation_before)
            {
                return Err(invariant(
                    "resource operation chain allocation counters are not contiguous",
                ));
            }
            next_allocation = Some(operation.next_allocation_after);

            for effect in &operation.effects {
                if revisions
                    .get(&effect.resource)
                    .is_some_and(|expected| *expected != effect.before_revision)
                {
                    return Err(invariant(
                        "resource operation chain revisions are not contiguous",
                    ));
                }
                revisions.insert(effect.resource, effect.after_revision()?);
            }

            for edit in &operation.mappings {
                if mappings
                    .get(&edit.allocation)
                    .is_some_and(|expected| *expected != edit.before)
                {
                    return Err(invariant(
                        "resource operation chain mappings are not contiguous",
                    ));
                }
                mappings.insert(edit.allocation, edit.after);
            }
        }
        Ok(())
    }
}

pub(super) fn rebase_tick(
    tick: Tick,
    previous: Tick,
    requested: Tick,
) -> Result<Tick, EngineV2Error> {
    requested.checked_add(tick.checked_duration_since(previous)?)
}

pub(super) fn rebase_optional_tick(
    tick: &mut Option<Tick>,
    previous: Tick,
    requested: Tick,
) -> Result<(), EngineV2Error> {
    if let Some(current) = tick {
        *current = rebase_tick(*current, previous, requested)?;
    }
    Ok(())
}

pub(super) fn rebase_new_allocation(
    allocation: &mut Allocation,
    previous: Tick,
    requested: Tick,
) -> Result<(), EngineV2Error> {
    if allocation.started_at != previous {
        return Err(invariant(
            "inactive clock catch-up insertion has the wrong start tick",
        ));
    }
    allocation.started_at = requested;
    Ok(())
}

pub(super) fn rebase_inserted_allocations(
    edits: &mut [MapEdit<AllocationId, Allocation>],
    previous: Tick,
    requested: Tick,
) -> Result<(), EngineV2Error> {
    for edit in edits {
        if edit.before.is_none() {
            let allocation = edit.after.as_mut().ok_or_else(|| {
                invariant("inactive clock catch-up has an empty allocation insertion")
            })?;
            rebase_new_allocation(allocation, previous, requested)?;
        }
    }
    Ok(())
}

pub(super) fn rebase_inactive_clock_endpoint(
    now_before: Tick,
    now_after: &mut Tick,
    previous: Tick,
    requested: Tick,
) -> Result<(), EngineV2Error> {
    if now_before != previous || *now_after != previous {
        return Err(invariant(
            "inactive clock catch-up journal has nonlocal clock endpoints",
        ));
    }
    *now_after = requested;
    Ok(())
}
