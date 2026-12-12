use super::{
    delta_invariant, merge_change_preflighted, preflight_merge_change,
    validate_lifecycle_span_change_chain, validate_lifecycle_span_partition, Allocation,
    BoundaryReason, CanonicalLifecycleSpan, CompletedAllocation, ResourceBundleOperation,
    StartedAllocation, TransitionDelta,
};

#[cfg(test)]
use crate::engine_v2::foundation::performance_instrumentation::{
    record_delta_merge_footprint, record_performance_footprint, DeltaMergeFootprint,
};

#[cfg(test)]
struct VectorAppendObservation<T> {
    receiver_len: usize,
    receiver_capacity: usize,
    receiver_pointer: *const T,
    incoming_len: usize,
    incoming_capacity: usize,
    resulting_capacity: usize,
    resulting_pointer: *const T,
    buffer_transferred: bool,
    buffer_reused: bool,
}

#[cfg(test)]
fn vector_bytes<T>(elements: usize) -> u64 {
    u64::try_from(elements)
        .expect("delta merge element count fits u64")
        .checked_mul(
            u64::try_from(std::mem::size_of::<T>()).expect("delta merge element size fits u64"),
        )
        .expect("delta merge byte count fits u64")
}

#[cfg(test)]
fn record_vector_append<T>(
    footprint: &mut DeltaMergeFootprint,
    observation: VectorAppendObservation<T>,
) {
    let VectorAppendObservation {
        receiver_len,
        receiver_capacity,
        receiver_pointer,
        incoming_len,
        incoming_capacity,
        resulting_capacity,
        resulting_pointer,
        buffer_transferred,
        buffer_reused,
    } = observation;

    footprint.vector_append_sites = footprint
        .vector_append_sites
        .checked_add(1)
        .expect("delta merge append-site telemetry overflowed");
    footprint.maximum_receiver_len = footprint
        .maximum_receiver_len
        .max(u64::try_from(receiver_len).expect("delta merge receiver length fits u64"));
    footprint.maximum_incoming_len = footprint
        .maximum_incoming_len
        .max(u64::try_from(incoming_len).expect("delta merge incoming length fits u64"));
    if incoming_len == 0 {
        return;
    }
    footprint.nonempty_vector_appends = footprint
        .nonempty_vector_appends
        .checked_add(1)
        .expect("delta merge nonempty-append telemetry overflowed");
    if receiver_len == 0 {
        footprint.empty_receiver_nonempty_appends = footprint
            .empty_receiver_nonempty_appends
            .checked_add(1)
            .expect("delta merge empty-receiver telemetry overflowed");
        footprint.empty_receiver_appended_elements = footprint
            .empty_receiver_appended_elements
            .checked_add(u64::try_from(incoming_len).expect("delta merge append length fits u64"))
            .expect("delta merge empty-receiver element telemetry overflowed");
        footprint.empty_receiver_appended_bytes = footprint
            .empty_receiver_appended_bytes
            .checked_add(vector_bytes::<T>(incoming_len))
            .expect("delta merge empty-receiver byte telemetry overflowed");
        footprint.empty_receiver_incoming_capacity_bytes = footprint
            .empty_receiver_incoming_capacity_bytes
            .checked_add(vector_bytes::<T>(incoming_capacity))
            .expect("delta merge empty-receiver capacity telemetry overflowed");
        if buffer_transferred {
            footprint.empty_receiver_buffer_transfers = footprint
                .empty_receiver_buffer_transfers
                .checked_add(1)
                .expect("delta merge buffer-transfer telemetry overflowed");
            footprint.transferred_incoming_capacity_bytes = footprint
                .transferred_incoming_capacity_bytes
                .checked_add(vector_bytes::<T>(incoming_capacity))
                .expect("delta merge transferred-capacity telemetry overflowed");
        }
    }
    footprint.appended_elements = footprint
        .appended_elements
        .checked_add(u64::try_from(incoming_len).expect("delta merge append length fits u64"))
        .expect("delta merge appended-element telemetry overflowed");
    footprint.appended_bytes = footprint
        .appended_bytes
        .checked_add(vector_bytes::<T>(incoming_len))
        .expect("delta merge appended-byte telemetry overflowed");
    if buffer_reused {
        footprint.reused_incoming_vector_buffers = footprint
            .reused_incoming_vector_buffers
            .checked_add(1)
            .expect("delta merge reused-buffer telemetry overflowed");
        footprint.reused_incoming_capacity_bytes = footprint
            .reused_incoming_capacity_bytes
            .checked_add(vector_bytes::<T>(incoming_capacity))
            .expect("delta merge reused-capacity telemetry overflowed");
    } else if !buffer_transferred {
        footprint.incoming_capacity_bytes_released = footprint
            .incoming_capacity_bytes_released
            .checked_add(vector_bytes::<T>(incoming_capacity))
            .expect("delta merge incoming-capacity telemetry overflowed");
    }
    if !buffer_transferred && resulting_capacity > receiver_capacity {
        footprint.receiver_growth_events = footprint
            .receiver_growth_events
            .checked_add(1)
            .expect("delta merge growth-event telemetry overflowed");
        footprint.receiver_capacity_growth_bytes = footprint
            .receiver_capacity_growth_bytes
            .checked_add(vector_bytes::<T>(resulting_capacity - receiver_capacity))
            .expect("delta merge capacity-growth telemetry overflowed");
    }
    if !buffer_transferred && receiver_len != 0 && receiver_pointer != resulting_pointer {
        footprint.receiver_relocated_elements = footprint
            .receiver_relocated_elements
            .checked_add(u64::try_from(receiver_len).expect("delta merge relocation fits u64"))
            .expect("delta merge relocated-element telemetry overflowed");
        footprint.receiver_relocated_bytes = footprint
            .receiver_relocated_bytes
            .checked_add(vector_bytes::<T>(receiver_len))
            .expect("delta merge relocated-byte telemetry overflowed");
    }
}

#[cfg(test)]
fn record_direct_vector_push<T>(
    footprint: &mut DeltaMergeFootprint,
    receiver_len: usize,
    receiver_capacity: usize,
    receiver_pointer: *const T,
    resulting_capacity: usize,
    resulting_pointer: *const T,
) {
    footprint.synthetic_incoming_lifecycle_direct_pushes = footprint
        .synthetic_incoming_lifecycle_direct_pushes
        .checked_add(1)
        .expect("delta merge direct lifecycle-push telemetry overflowed");
    footprint.appended_elements = footprint
        .appended_elements
        .checked_add(1)
        .expect("delta merge direct-push element telemetry overflowed");
    footprint.appended_bytes = footprint
        .appended_bytes
        .checked_add(vector_bytes::<T>(1))
        .expect("delta merge direct-push byte telemetry overflowed");
    footprint.maximum_receiver_len = footprint
        .maximum_receiver_len
        .max(u64::try_from(receiver_len).expect("delta merge receiver length fits u64"));
    footprint.maximum_incoming_len = footprint.maximum_incoming_len.max(1);
    if resulting_capacity > receiver_capacity {
        footprint.receiver_growth_events = footprint
            .receiver_growth_events
            .checked_add(1)
            .expect("delta merge direct-push growth telemetry overflowed");
        footprint.receiver_capacity_growth_bytes = footprint
            .receiver_capacity_growth_bytes
            .checked_add(vector_bytes::<T>(resulting_capacity - receiver_capacity))
            .expect("delta merge direct-push capacity telemetry overflowed");
    }
    if receiver_len != 0 && receiver_pointer != resulting_pointer {
        footprint.receiver_relocated_elements = footprint
            .receiver_relocated_elements
            .checked_add(u64::try_from(receiver_len).expect("delta merge relocation fits u64"))
            .expect("delta merge direct-push relocation telemetry overflowed");
        footprint.receiver_relocated_bytes = footprint
            .receiver_relocated_bytes
            .checked_add(vector_bytes::<T>(receiver_len))
            .expect("delta merge direct-push relocated-byte telemetry overflowed");
    }
}

macro_rules! append_delta_vector {
    ($receiver:expr, $incoming:expr, $footprint:ident) => {{
        #[cfg(test)]
        {
            let receiver = &mut $receiver;
            let incoming = &mut $incoming;
            let receiver_len = receiver.len();
            let receiver_capacity = receiver.capacity();
            let receiver_pointer = receiver.as_ptr();
            let incoming_len = incoming.len();
            let incoming_capacity = incoming.capacity();
            let buffer_transferred = receiver.is_empty() && !incoming.is_empty();
            if buffer_transferred {
                *receiver = std::mem::take(incoming);
            } else {
                receiver.append(incoming);
            }
            record_vector_append(
                &mut $footprint,
                VectorAppendObservation {
                    receiver_len,
                    receiver_capacity,
                    receiver_pointer,
                    incoming_len,
                    incoming_capacity,
                    resulting_capacity: receiver.capacity(),
                    resulting_pointer: receiver.as_ptr(),
                    buffer_transferred,
                    buffer_reused: false,
                },
            );
        }
        #[cfg(not(test))]
        {
            let receiver = &mut $receiver;
            let incoming = &mut $incoming;
            if receiver.is_empty() && !incoming.is_empty() {
                *receiver = std::mem::take(incoming);
            } else {
                receiver.append(incoming);
            }
        }
    }};
}

macro_rules! drain_delta_vector {
    ($receiver:expr, $incoming:expr, $footprint:ident) => {{
        #[cfg(test)]
        {
            let receiver = &mut $receiver;
            let incoming = &mut $incoming;
            let receiver_len = receiver.len();
            let receiver_capacity = receiver.capacity();
            let receiver_pointer = receiver.as_ptr();
            let incoming_len = incoming.len();
            let incoming_capacity = incoming.capacity();
            receiver.append(incoming);
            record_vector_append(
                &mut $footprint,
                VectorAppendObservation {
                    receiver_len,
                    receiver_capacity,
                    receiver_pointer,
                    incoming_len,
                    incoming_capacity,
                    resulting_capacity: receiver.capacity(),
                    resulting_pointer: receiver.as_ptr(),
                    buffer_transferred: false,
                    buffer_reused: incoming_len != 0,
                },
            );
        }
        #[cfg(not(test))]
        {
            $receiver.append(&mut $incoming);
        }
    }};
}

impl TransitionDelta {
    pub(crate) fn preflight_merge(
        &self,
        other: &Self,
    ) -> Result<(), crate::engine_v2::EngineV2Error> {
        self.validate_canonical_structure()?;
        other.validate_canonical_structure()?;
        self.scheduler_choice_authority
            .preflight_merge(other.scheduler_choice_authority)?;
        self.validate_combined_store_chains(other)?;
        preflight_merge_change(&self.time, &other.time, "time")?;
        preflight_merge_change(
            &self.instance_frontier,
            &other.instance_frontier,
            "instance frontier",
        )?;
        preflight_merge_change(&self.sequence, &other.sequence, "sequence")?;
        preflight_merge_change(
            &self.queue_sequence,
            &other.queue_sequence,
            "queue sequence",
        )?;
        preflight_merge_change(
            &self.topology_epoch,
            &other.topology_epoch,
            "topology epoch",
        )?;
        self.accounting
            .preflight_known_valid_merge(&other.accounting)?;
        let operation_offset = u64::try_from(self.resource_operations.len()).map_err(|_| {
            crate::engine_v2::EngineV2Error::IdentityOverflow("resource operation index")
        })?;
        for index in other
            .started
            .iter()
            .map(|report| report.operation_index)
            .chain(other.completed.iter().map(|report| report.operation_index))
        {
            index.checked_add(operation_offset).ok_or(
                crate::engine_v2::EngineV2Error::IdentityOverflow("resource operation index"),
            )?;
        }
        ResourceBundleOperation::preflight_chain(
            self.resource_operations
                .iter()
                .chain(&other.resource_operations),
        )?;
        Ok(())
    }

    pub fn merge(&mut self, other: Self) -> Result<(), crate::engine_v2::EngineV2Error> {
        self.preflight_merge(&other)?;
        self.merge_preflighted(other);
        Ok(())
    }

    /// Preflights only the fallible accumulation performed while journaling kernel deltas.
    ///
    /// The kernel may use this after earlier deltas have committed and immediately before the
    /// incoming delta passes the canonical state-application preflight. Successful sequential
    /// application proves edit continuity and resource-operation chaining, so rescanning both
    /// complete deltas here would duplicate that authority. Public delta composition continues to
    /// use `preflight_merge`.
    pub(crate) fn preflight_known_sequential_merge(
        &self,
        other: &Self,
    ) -> Result<(), crate::engine_v2::EngineV2Error> {
        #[cfg(test)]
        record_delta_merge_footprint(DeltaMergeFootprint {
            known_sequential_preflights: 1,
            ..DeltaMergeFootprint::default()
        });
        self.scheduler_choice_authority
            .preflight_merge(other.scheduler_choice_authority)?;
        self.accounting
            .preflight_known_valid_merge(&other.accounting)?;
        let operation_offset = u64::try_from(self.resource_operations.len()).map_err(|_| {
            crate::engine_v2::EngineV2Error::IdentityOverflow("resource operation index")
        })?;
        for index in other
            .started
            .iter()
            .map(|report| report.operation_index)
            .chain(other.completed.iter().map(|report| report.operation_index))
        {
            index.checked_add(operation_offset).ok_or(
                crate::engine_v2::EngineV2Error::IdentityOverflow("resource operation index"),
            )?;
        }
        Ok(())
    }

    pub(crate) fn merge_preflighted(&mut self, mut other: Self) {
        #[cfg(test)]
        let mut merge_footprint = DeltaMergeFootprint {
            merge_calls: 1,
            ..DeltaMergeFootprint::default()
        };
        if self.canonical_lifecycle_spans.is_empty() {
            #[cfg(test)]
            {
                merge_footprint.synthetic_receiver_lifecycle_spans = 1;
            }
            let full_span = CanonicalLifecycleSpan::full(self);
            self.canonical_lifecycle_spans.push(full_span);
        }
        if other.canonical_lifecycle_spans.is_empty() {
            #[cfg(test)]
            {
                merge_footprint.synthetic_incoming_lifecycle_spans = 1;
            }
            let mut span = CanonicalLifecycleSpan::full(&other);
            span.offset_by(self);
            #[cfg(test)]
            let receiver_len = self.canonical_lifecycle_spans.len();
            #[cfg(test)]
            let receiver_capacity = self.canonical_lifecycle_spans.capacity();
            #[cfg(test)]
            let receiver_pointer = self.canonical_lifecycle_spans.as_ptr();
            self.canonical_lifecycle_spans.push(span);
            #[cfg(test)]
            record_direct_vector_push(
                &mut merge_footprint,
                receiver_len,
                receiver_capacity,
                receiver_pointer,
                self.canonical_lifecycle_spans.capacity(),
                self.canonical_lifecycle_spans.as_ptr(),
            );
        } else {
            let mut incoming_lifecycle_spans = std::mem::take(&mut other.canonical_lifecycle_spans);
            for span in &mut incoming_lifecycle_spans {
                span.offset_by(self);
            }
            append_delta_vector!(
                self.canonical_lifecycle_spans,
                incoming_lifecycle_spans,
                merge_footprint
            );
        }
        self.scheduler_choice_authority
            .merge_preflighted(other.scheduler_choice_authority);
        let operation_offset = u64::try_from(self.resource_operations.len())
            .expect("preflight_merge validated the resource operation offset");
        for report in &mut other.started {
            report.operation_index = report
                .operation_index
                .checked_add(operation_offset)
                .expect("preflight_merge validated the start operation index");
        }
        for report in &mut other.completed {
            report.operation_index = report
                .operation_index
                .checked_add(operation_offset)
                .expect("preflight_merge validated the completion operation index");
        }
        merge_change_preflighted(&mut self.time, other.time.take());
        merge_change_preflighted(&mut self.instance_frontier, other.instance_frontier.take());
        merge_change_preflighted(&mut self.sequence, other.sequence.take());
        merge_change_preflighted(&mut self.queue_sequence, other.queue_sequence.take());
        merge_change_preflighted(&mut self.topology_epoch, other.topology_epoch.take());
        self.ensure_explicit_diagnostics();
        other.ensure_explicit_diagnostics();
        append_delta_vector!(
            self.diagnostic_boundaries,
            other.diagnostic_boundaries,
            merge_footprint
        );
        append_delta_vector!(self.scheduled, other.scheduled, merge_footprint);
        append_delta_vector!(self.consumed, other.consumed, merge_footprint);
        append_delta_vector!(
            self.compact_event_sequences,
            other.compact_event_sequences,
            merge_footprint
        );
        append_delta_vector!(
            self.resource_operations,
            other.resource_operations,
            merge_footprint
        );
        append_delta_vector!(self.started, other.started, merge_footprint);
        append_delta_vector!(self.completed, other.completed, merge_footprint);
        append_delta_vector!(self.instances, other.instances, merge_footprint);
        append_delta_vector!(self.ready, other.ready, merge_footprint);
        append_delta_vector!(self.running, other.running, merge_footprint);
        append_delta_vector!(self.cursors, other.cursors, merge_footprint);
        append_delta_vector!(
            self.structural_families,
            other.structural_families,
            merge_footprint
        );
        append_delta_vector!(
            self.structural_fallbacks,
            other.structural_fallbacks,
            merge_footprint
        );
        append_delta_vector!(
            self.structural_completion_tables,
            other.structural_completion_tables,
            merge_footprint
        );
        append_delta_vector!(
            self.structural_recurrences,
            other.structural_recurrences,
            merge_footprint
        );
        append_delta_vector!(
            self.structural_lifecycles,
            other.structural_lifecycles,
            merge_footprint
        );
        append_delta_vector!(
            self.structural_continuations,
            other.structural_continuations,
            merge_footprint
        );
        append_delta_vector!(
            self.structural_sticky_bindings,
            other.structural_sticky_bindings,
            merge_footprint
        );
        append_delta_vector!(self.ownerships, other.ownerships, merge_footprint);
        append_delta_vector!(
            self.batch_formations,
            other.batch_formations,
            merge_footprint
        );
        append_delta_vector!(
            self.batch_completion_anchors,
            other.batch_completion_anchors,
            merge_footprint
        );
        append_delta_vector!(
            self.batch_completion_issuances,
            other.batch_completion_issuances,
            merge_footprint
        );
        append_delta_vector!(
            self.batch_completion_dependencies,
            other.batch_completion_dependencies,
            merge_footprint
        );
        append_delta_vector!(
            self.resource_bindings,
            other.resource_bindings,
            merge_footprint
        );
        append_delta_vector!(
            self.instance_bindings,
            other.instance_bindings,
            merge_footprint
        );
        append_delta_vector!(self.qec_processes, other.qec_processes, merge_footprint);
        append_delta_vector!(
            self.qec_buffer_tokens,
            other.qec_buffer_tokens,
            merge_footprint
        );
        self.accounting.merge_preflighted(other.accounting);
        #[cfg(test)]
        record_delta_merge_footprint(merge_footprint);
    }

    pub(in crate::engine_v2::scheduler) fn merge_preflighted_reusing(&mut self, other: &mut Self) {
        #[cfg(test)]
        let mut merge_footprint = DeltaMergeFootprint {
            merge_calls: 1,
            reusing_merge_calls: 1,
            ..DeltaMergeFootprint::default()
        };
        if self.canonical_lifecycle_spans.is_empty() {
            #[cfg(test)]
            {
                merge_footprint.synthetic_receiver_lifecycle_spans = 1;
            }
            let full_span = CanonicalLifecycleSpan::full(self);
            self.canonical_lifecycle_spans.push(full_span);
        }
        if other.canonical_lifecycle_spans.is_empty() {
            #[cfg(test)]
            {
                merge_footprint.synthetic_incoming_lifecycle_spans = 1;
            }
            let mut span = CanonicalLifecycleSpan::full(other);
            span.offset_by(self);
            #[cfg(test)]
            let receiver_len = self.canonical_lifecycle_spans.len();
            #[cfg(test)]
            let receiver_capacity = self.canonical_lifecycle_spans.capacity();
            #[cfg(test)]
            let receiver_pointer = self.canonical_lifecycle_spans.as_ptr();
            self.canonical_lifecycle_spans.push(span);
            #[cfg(test)]
            record_direct_vector_push(
                &mut merge_footprint,
                receiver_len,
                receiver_capacity,
                receiver_pointer,
                self.canonical_lifecycle_spans.capacity(),
                self.canonical_lifecycle_spans.as_ptr(),
            );
        } else {
            for span in &mut other.canonical_lifecycle_spans {
                span.offset_by(self);
            }
            drain_delta_vector!(
                self.canonical_lifecycle_spans,
                other.canonical_lifecycle_spans,
                merge_footprint
            );
        }
        self.scheduler_choice_authority
            .merge_preflighted(other.scheduler_choice_authority);
        let operation_offset = u64::try_from(self.resource_operations.len())
            .expect("preflight_merge validated the resource operation offset");
        for report in &mut other.started {
            report.operation_index = report
                .operation_index
                .checked_add(operation_offset)
                .expect("preflight_merge validated the start operation index");
        }
        for report in &mut other.completed {
            report.operation_index = report
                .operation_index
                .checked_add(operation_offset)
                .expect("preflight_merge validated the completion operation index");
        }
        merge_change_preflighted(&mut self.time, other.time.take());
        merge_change_preflighted(&mut self.instance_frontier, other.instance_frontier.take());
        merge_change_preflighted(&mut self.sequence, other.sequence.take());
        merge_change_preflighted(&mut self.queue_sequence, other.queue_sequence.take());
        merge_change_preflighted(&mut self.topology_epoch, other.topology_epoch.take());
        self.ensure_explicit_diagnostics();
        other.ensure_explicit_diagnostics();
        drain_delta_vector!(
            self.diagnostic_boundaries,
            other.diagnostic_boundaries,
            merge_footprint
        );
        drain_delta_vector!(self.scheduled, other.scheduled, merge_footprint);
        drain_delta_vector!(self.consumed, other.consumed, merge_footprint);
        drain_delta_vector!(
            self.compact_event_sequences,
            other.compact_event_sequences,
            merge_footprint
        );
        drain_delta_vector!(
            self.resource_operations,
            other.resource_operations,
            merge_footprint
        );
        drain_delta_vector!(self.started, other.started, merge_footprint);
        drain_delta_vector!(self.completed, other.completed, merge_footprint);
        drain_delta_vector!(self.instances, other.instances, merge_footprint);
        drain_delta_vector!(self.ready, other.ready, merge_footprint);
        drain_delta_vector!(self.running, other.running, merge_footprint);
        drain_delta_vector!(self.cursors, other.cursors, merge_footprint);
        drain_delta_vector!(
            self.structural_families,
            other.structural_families,
            merge_footprint
        );
        drain_delta_vector!(
            self.structural_fallbacks,
            other.structural_fallbacks,
            merge_footprint
        );
        drain_delta_vector!(
            self.structural_completion_tables,
            other.structural_completion_tables,
            merge_footprint
        );
        drain_delta_vector!(
            self.structural_recurrences,
            other.structural_recurrences,
            merge_footprint
        );
        drain_delta_vector!(
            self.structural_lifecycles,
            other.structural_lifecycles,
            merge_footprint
        );
        drain_delta_vector!(
            self.structural_continuations,
            other.structural_continuations,
            merge_footprint
        );
        drain_delta_vector!(
            self.structural_sticky_bindings,
            other.structural_sticky_bindings,
            merge_footprint
        );
        drain_delta_vector!(self.ownerships, other.ownerships, merge_footprint);
        drain_delta_vector!(
            self.batch_formations,
            other.batch_formations,
            merge_footprint
        );
        drain_delta_vector!(
            self.batch_completion_anchors,
            other.batch_completion_anchors,
            merge_footprint
        );
        drain_delta_vector!(
            self.batch_completion_issuances,
            other.batch_completion_issuances,
            merge_footprint
        );
        drain_delta_vector!(
            self.batch_completion_dependencies,
            other.batch_completion_dependencies,
            merge_footprint
        );
        drain_delta_vector!(
            self.resource_bindings,
            other.resource_bindings,
            merge_footprint
        );
        drain_delta_vector!(
            self.instance_bindings,
            other.instance_bindings,
            merge_footprint
        );
        drain_delta_vector!(self.qec_processes, other.qec_processes, merge_footprint);
        drain_delta_vector!(
            self.qec_buffer_tokens,
            other.qec_buffer_tokens,
            merge_footprint
        );
        let accounting = std::mem::take(&mut other.accounting);
        self.accounting.merge_preflighted(accounting);
        other.reset_reusing_storage();
        #[cfg(test)]
        record_delta_merge_footprint(merge_footprint);
    }

    pub(crate) fn diagnostic_reasons(&self) -> impl DoubleEndedIterator<Item = &BoundaryReason> {
        self.diagnostic_boundaries.iter().chain(
            self.diagnostic_boundaries
                .is_empty()
                .then_some(&self.boundary),
        )
    }

    pub fn started_allocations(&self, report: &StartedAllocation) -> Option<&[Allocation]> {
        self.operation(report.operation_index)
            .filter(|operation| {
                operation.matches_admission(report.instance, operation.allocations())
            })
            .map(ResourceBundleOperation::allocations)
    }

    pub fn completed_allocations(&self, report: &CompletedAllocation) -> Option<&[Allocation]> {
        self.operation(report.operation_index)
            .filter(|operation| {
                operation.matches_completion(report.instance, operation.allocations())
            })
            .map(ResourceBundleOperation::allocations)
    }

    pub(crate) fn operation(&self, index: u64) -> Option<&ResourceBundleOperation> {
        usize::try_from(index)
            .ok()
            .and_then(|index| self.resource_operations.get(index))
    }

    pub(crate) fn scheduler_choice_authority_steps(
        &self,
    ) -> Result<u128, crate::engine_v2::EngineV2Error> {
        self.scheduler_choice_authority.steps()
    }

    pub(crate) fn validate_canonical_structure(
        &self,
    ) -> Result<(), crate::engine_v2::EngineV2Error> {
        #[cfg(test)]
        record_performance_footprint(|footprint| {
            footprint.transition_delta_validations += 1;
        });
        self.accounting.validate()?;
        self.validate_lifecycle_span_partitions()?;
        self.scheduler_choice_authority.steps()?;
        self.validate_structural_authority_administration()?;
        self.validate_sequence_conservation()?;
        self.validate_store_chains()?;
        for report in &self.started {
            let operation = self.operation(report.operation_index).ok_or_else(|| {
                delta_invariant("started report references an unknown resource operation")
            })?;
            if !operation.matches_admission(report.instance, operation.allocations()) {
                return Err(delta_invariant(
                    "started report does not match an admission operation",
                ));
            }
        }
        for report in &self.completed {
            let operation = self.operation(report.operation_index).ok_or_else(|| {
                delta_invariant("completed report references an unknown resource operation")
            })?;
            if !operation.matches_completion(report.instance, operation.allocations()) {
                return Err(delta_invariant(
                    "completed report does not match a completion operation",
                ));
            }
        }
        for (index, operation) in self.resource_operations.iter().enumerate() {
            let index = u64::try_from(index).map_err(|_| {
                crate::engine_v2::EngineV2Error::IdentityOverflow("resource operation index")
            })?;
            let starts = self
                .started
                .iter()
                .filter(|report| report.operation_index == index)
                .count();
            let completions = self
                .completed
                .iter()
                .filter(|report| report.operation_index == index)
                .count();
            if operation.is_admission() && (starts != 1 || completions != 0) {
                return Err(delta_invariant(
                    "admission operation requires exactly one started report",
                ));
            }
            if operation.is_completion() && (completions != 1 || starts != 0) {
                return Err(delta_invariant(
                    "completion operation requires exactly one completed report",
                ));
            }
        }
        ResourceBundleOperation::preflight_chain(self.resource_operations.iter())?;
        self.validate_lifecycle_closure()?;
        self.validate_structural_continuation_closure()?;
        self.validate_batch_formation_closure()
    }

    fn validate_lifecycle_span_partitions(&self) -> Result<(), crate::engine_v2::EngineV2Error> {
        if self.canonical_lifecycle_spans.is_empty() {
            return Ok(());
        }
        let spans = &self.canonical_lifecycle_spans;
        validate_lifecycle_span_change_chain(
            spans,
            |span| &span.sequence,
            &self.sequence,
            "sequence",
        )?;
        validate_lifecycle_span_change_chain(
            spans,
            |span| &span.queue_sequence,
            &self.queue_sequence,
            "queue sequence",
        )?;
        validate_lifecycle_span_partition(
            spans,
            |span| span.scheduled,
            self.scheduled.len(),
            "scheduled events",
        )?;
        validate_lifecycle_span_partition(
            spans,
            |span| span.compact_event_sequences,
            self.compact_event_sequences.len(),
            "compact event sequence ranges",
        )?;
        validate_lifecycle_span_partition(
            spans,
            |span| span.resource_operations,
            self.resource_operations.len(),
            "resource operations",
        )?;
        validate_lifecycle_span_partition(
            spans,
            |span| span.started,
            self.started.len(),
            "started reports",
        )?;
        validate_lifecycle_span_partition(
            spans,
            |span| span.completed,
            self.completed.len(),
            "completed reports",
        )?;
        validate_lifecycle_span_partition(
            spans,
            |span| span.instances,
            self.instances.len(),
            "instance edits",
        )?;
        validate_lifecycle_span_partition(
            spans,
            |span| span.ready,
            self.ready.len(),
            "ready edits",
        )?;
        validate_lifecycle_span_partition(
            spans,
            |span| span.running,
            self.running.len(),
            "running edits",
        )?;
        validate_lifecycle_span_partition(
            spans,
            |span| span.structural_families,
            self.structural_families.len(),
            "structural family edits",
        )?;
        validate_lifecycle_span_partition(
            spans,
            |span| span.structural_fallbacks,
            self.structural_fallbacks.len(),
            "structural fallback edits",
        )?;
        validate_lifecycle_span_partition(
            spans,
            |span| span.structural_recurrences,
            self.structural_recurrences.len(),
            "structural recurrence edits",
        )?;
        validate_lifecycle_span_partition(
            spans,
            |span| span.structural_lifecycles,
            self.structural_lifecycles.len(),
            "structural lifecycle edits",
        )?;
        validate_lifecycle_span_partition(
            spans,
            |span| span.ownerships,
            self.ownerships.len(),
            "ownership edits",
        )?;
        validate_lifecycle_span_partition(
            spans,
            |span| span.qec_processes,
            self.qec_processes.len(),
            "QEC process edits",
        )?;
        validate_lifecycle_span_partition(
            spans,
            |span| span.qec_buffer_tokens,
            self.qec_buffer_tokens.len(),
            "QEC buffer-token edits",
        )
    }
}
