use super::{
    invariant, rebase_inactive_clock_endpoint, rebase_inserted_allocations, rebase_new_allocation,
    rebase_optional_tick, rebase_tick, AvailabilityEffect, EngineV2Error, ResourceAvailability,
    ResourceEffect, ResourceId, ResourceJournal, Tick,
};

impl ResourceEffect {
    pub(in crate::engine_v2::resource) fn prepare_availability(
        resource: ResourceId,
        before_revision: u64,
        before: ResourceAvailability,
        after: ResourceAvailability,
    ) -> Result<Self, EngineV2Error> {
        if before == after {
            return Err(invariant(
                "resource availability transition has identical endpoints",
            ));
        }
        Ok(Self {
            resource,
            before_revision,
            journal: ResourceJournal::Availability(AvailabilityEffect { before, after }),
        })
    }

    pub(in crate::engine_v2::resource) fn is_availability_transition(&self) -> bool {
        matches!(self.journal, ResourceJournal::Availability(_))
    }

    pub(in crate::engine_v2::resource) fn rebase_inactive_clock(
        &mut self,
        previous: Tick,
        requested: Tick,
    ) -> Result<(), EngineV2Error> {
        if previous == requested {
            return Ok(());
        }
        requested.checked_duration_since(previous)?;
        match &mut self.journal {
            ResourceJournal::DivisibleReserved(effect) => {
                rebase_inactive_clock_endpoint(
                    effect.now_before,
                    &mut effect.now_after,
                    previous,
                    requested,
                )?;
                rebase_inserted_allocations(&mut effect.allocations, previous, requested)?;
                rebase_optional_tick(&mut effect.next_boundary_after, previous, requested)?;
            }
            ResourceJournal::DivisibleShared(effect) => {
                rebase_inactive_clock_endpoint(
                    effect.now_before,
                    &mut effect.now_after,
                    previous,
                    requested,
                )?;
                rebase_inserted_allocations(&mut effect.allocations, previous, requested)?;
                rebase_optional_tick(&mut effect.next_boundary_after, previous, requested)?;
            }
            ResourceJournal::Preemptive(effect) => {
                rebase_inactive_clock_endpoint(
                    effect.now_before,
                    &mut effect.now_after,
                    previous,
                    requested,
                )?;
                rebase_inserted_allocations(&mut effect.allocations, previous, requested)?;
                rebase_optional_tick(&mut effect.next_boundary_after, previous, requested)?;
            }
            ResourceJournal::Route(effect) => {
                rebase_inactive_clock_endpoint(
                    effect.now_before,
                    &mut effect.now_after,
                    previous,
                    requested,
                )?;
                for edit in &mut effect.allocations {
                    if edit.before.is_none() {
                        let record = edit.after.as_mut().ok_or_else(|| {
                            invariant("inactive route catch-up has an empty insertion endpoint")
                        })?;
                        rebase_new_allocation(&mut record.allocation, previous, requested)?;
                        record.completion_at =
                            rebase_tick(record.completion_at, previous, requested)?;
                    }
                }
            }
            ResourceJournal::Buffer(effect) => {
                rebase_inactive_clock_endpoint(
                    effect.now_before,
                    &mut effect.now_after,
                    previous,
                    requested,
                )?;
                for edit in &mut effect.records {
                    if edit.before.is_none() {
                        let record = edit.after.as_mut().ok_or_else(|| {
                            invariant("inactive buffer catch-up has an empty insertion endpoint")
                        })?;
                        rebase_new_allocation(&mut record.allocation, previous, requested)?;
                    }
                }
            }
            ResourceJournal::Batch(effect) => {
                rebase_inactive_clock_endpoint(
                    effect.now_before,
                    &mut effect.now_after,
                    previous,
                    requested,
                )?;
                for edit in &mut effect.records {
                    if edit.before.is_none() {
                        let record = edit.after.as_mut().ok_or_else(|| {
                            invariant("inactive batch catch-up has an empty insertion endpoint")
                        })?;
                        rebase_new_allocation(&mut record.allocation, previous, requested)?;
                        if record.enqueued_at != previous {
                            return Err(invariant(
                                "inactive batch catch-up insertion has the wrong enqueue tick",
                            ));
                        }
                        record.enqueued_at = requested;
                    }
                }
                rebase_optional_tick(&mut effect.next_boundary_after, previous, requested)?;
                for edit in &mut effect.issued_timeouts {
                    if !edit.before && edit.after {
                        edit.value.at = rebase_tick(edit.value.at, previous, requested)?;
                    } else if edit.before != edit.after {
                        return Err(invariant(
                            "inactive batch catch-up removes a historical timeout",
                        ));
                    }
                }
            }
            _ => {
                return Err(invariant(
                    "inactive clock rebase targets a time-inert resource journal",
                ))
            }
        }
        Ok(())
    }

    pub(super) fn endpoint_journal(&self) -> &ResourceJournal {
        &self.journal
    }
}
