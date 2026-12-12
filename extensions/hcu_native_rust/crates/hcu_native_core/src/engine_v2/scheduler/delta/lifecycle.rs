use super::{
    delta_invariant, validate_lifecycle_span_partition, Allocation, BTreeMap,
    CanonicalLifecycleSpan, CompletedAllocation, InstanceId, InstanceStatus, LifecycleTransition,
    QecBufferTokenEdit, QecPhase, QecTransitionKind, StartedAllocation, TransitionDelta,
};
use smallvec::SmallVec;

impl TransitionDelta {
    pub(super) fn validate_lifecycle_closure(&self) -> Result<(), crate::engine_v2::EngineV2Error> {
        if self.canonical_lifecycle_spans.is_empty() {
            return self.validate_lifecycle_closure_unsegmented();
        }
        validate_lifecycle_span_partition(
            &self.canonical_lifecycle_spans,
            |span| span.resource_operations,
            self.resource_operations.len(),
            "resource operations",
        )?;
        validate_lifecycle_span_partition(
            &self.canonical_lifecycle_spans,
            |span| span.started,
            self.started.len(),
            "started reports",
        )?;
        validate_lifecycle_span_partition(
            &self.canonical_lifecycle_spans,
            |span| span.completed,
            self.completed.len(),
            "completed reports",
        )?;
        validate_lifecycle_span_partition(
            &self.canonical_lifecycle_spans,
            |span| span.instances,
            self.instances.len(),
            "instance edits",
        )?;
        validate_lifecycle_span_partition(
            &self.canonical_lifecycle_spans,
            |span| span.running,
            self.running.len(),
            "running edits",
        )?;
        validate_lifecycle_span_partition(
            &self.canonical_lifecycle_spans,
            |span| span.structural_recurrences,
            self.structural_recurrences.len(),
            "structural recurrence edits",
        )?;
        validate_lifecycle_span_partition(
            &self.canonical_lifecycle_spans,
            |span| span.structural_lifecycles,
            self.structural_lifecycles.len(),
            "structural lifecycle edits",
        )?;
        validate_lifecycle_span_partition(
            &self.canonical_lifecycle_spans,
            |span| span.ownerships,
            self.ownerships.len(),
            "ownership edits",
        )?;
        validate_lifecycle_span_partition(
            &self.canonical_lifecycle_spans,
            |span| span.qec_processes,
            self.qec_processes.len(),
            "QEC process edits",
        )?;
        validate_lifecycle_span_partition(
            &self.canonical_lifecycle_spans,
            |span| span.qec_buffer_tokens,
            self.qec_buffer_tokens.len(),
            "QEC buffer-token edits",
        )?;
        for span in &self.canonical_lifecycle_spans {
            self.lifecycle_segment(span)?
                .validate_lifecycle_closure_unsegmented()?;
        }
        Ok(())
    }

    pub(super) fn lifecycle_segment(
        &self,
        span: &CanonicalLifecycleSpan,
    ) -> Result<Self, crate::engine_v2::EngineV2Error> {
        let operation_offset = u64::try_from(span.resource_operations.0).map_err(|_| {
            crate::engine_v2::EngineV2Error::IdentityOverflow(
                "lifecycle segment resource operation offset",
            )
        })?;
        let operation_end = u64::try_from(span.resource_operations.1).map_err(|_| {
            crate::engine_v2::EngineV2Error::IdentityOverflow(
                "lifecycle segment resource operation end",
            )
        })?;
        let rebase_started = |report: &StartedAllocation| {
            if report.operation_index < operation_offset || report.operation_index >= operation_end
            {
                return Err(delta_invariant(
                    "lifecycle segment started report crosses a transition boundary",
                ));
            }
            let mut report = report.clone();
            report.operation_index -= operation_offset;
            Ok(report)
        };
        let rebase_completed = |report: &CompletedAllocation| {
            if report.operation_index < operation_offset || report.operation_index >= operation_end
            {
                return Err(delta_invariant(
                    "lifecycle segment completed report crosses a transition boundary",
                ));
            }
            let mut report = report.clone();
            report.operation_index -= operation_offset;
            Ok(report)
        };
        Ok(Self {
            boundary: span.boundary.clone(),
            sequence: span.sequence.clone(),
            queue_sequence: span.queue_sequence.clone(),
            scheduled: self.scheduled[span.scheduled.0..span.scheduled.1].to_vec(),
            compact_event_sequences: self.compact_event_sequences
                [span.compact_event_sequences.0..span.compact_event_sequences.1]
                .to_vec(),
            resource_operations: self.resource_operations
                [span.resource_operations.0..span.resource_operations.1]
                .to_vec(),
            started: self.started[span.started.0..span.started.1]
                .iter()
                .map(rebase_started)
                .collect::<Result<Vec<_>, _>>()?,
            completed: self.completed[span.completed.0..span.completed.1]
                .iter()
                .map(rebase_completed)
                .collect::<Result<Vec<_>, _>>()?,
            instances: self.instances[span.instances.0..span.instances.1].to_vec(),
            ready: self.ready[span.ready.0..span.ready.1].to_vec(),
            running: self.running[span.running.0..span.running.1].to_vec(),
            structural_families: self.structural_families
                [span.structural_families.0..span.structural_families.1]
                .to_vec(),
            structural_fallbacks: self.structural_fallbacks
                [span.structural_fallbacks.0..span.structural_fallbacks.1]
                .to_vec(),
            structural_recurrences: self.structural_recurrences
                [span.structural_recurrences.0..span.structural_recurrences.1]
                .to_vec(),
            structural_lifecycles: self.structural_lifecycles
                [span.structural_lifecycles.0..span.structural_lifecycles.1]
                .to_vec(),
            ownerships: self.ownerships[span.ownerships.0..span.ownerships.1].to_vec(),
            qec_processes: self.qec_processes[span.qec_processes.0..span.qec_processes.1].to_vec(),
            qec_buffer_tokens: self.qec_buffer_tokens
                [span.qec_buffer_tokens.0..span.qec_buffer_tokens.1]
                .to_vec(),
            ..Self::default()
        })
    }

    pub(super) fn validate_lifecycle_closure_unsegmented(
        &self,
    ) -> Result<(), crate::engine_v2::EngineV2Error> {
        #[cfg(test)]
        if legacy_lifecycle_validation_for_test() {
            return self.validate_scalar_lifecycle_closure_legacy_for_test();
        }
        self.validate_lifecycle_closure_unsegmented_inline()
    }

    fn validate_lifecycle_closure_unsegmented_inline(
        &self,
    ) -> Result<(), crate::engine_v2::EngineV2Error> {
        self.validate_qec_buffer_token_closure()?;
        let mut expected_running =
            LifecycleValidationMap::<InstanceId, LifecycleValidationList<_>>::new();
        let mut expected_instances =
            LifecycleValidationMap::<InstanceId, LifecycleValidationList<_>>::new();
        {
            for (index, operation) in self.resource_operations.iter().enumerate() {
                let index = u64::try_from(index).map_err(|_| {
                    crate::engine_v2::EngineV2Error::IdentityOverflow("resource operation index")
                })?;
                let (instance, transition) = if operation.is_admission() {
                    let report = self
                        .started
                        .iter()
                        .find(|report| report.operation_index == index)
                        .ok_or_else(|| {
                            delta_invariant("admission operation lacks its canonical start report")
                        })?;
                    (report.instance, LifecycleTransition::Admission)
                } else if operation.is_completion() {
                    let report = self
                        .completed
                        .iter()
                        .find(|report| report.operation_index == index)
                        .ok_or_else(|| {
                            delta_invariant("completion operation lacks its canonical report")
                        })?;
                    (report.instance, LifecycleTransition::Completion)
                } else if operation.is_cancellation() {
                    (
                        operation.instance().ok_or_else(|| {
                            delta_invariant("cancellation operation has no instance identity")
                        })?,
                        LifecycleTransition::Cancellation,
                    )
                } else {
                    continue;
                };
                let mut allocations = CanonicalAllocations::new();
                allocations.extend(operation.allocations());
                if transition == LifecycleTransition::Completion {
                    for allocation in self
                        .qec_buffer_tokens
                        .iter()
                        .filter(|edit| edit.before().is_none())
                        .filter_map(QecBufferTokenEdit::after)
                        .filter(|token| token.producer().instance == instance.0)
                        .map(|token| token.allocation())
                    {
                        allocations.push(allocation);
                    }
                }
                allocations.canonicalize();
                expected_running
                    .get_or_insert_default(instance)
                    .push(LifecycleValidationRecord {
                        transition,
                        allocations,
                    });
                expected_instances
                    .get_or_insert_default(instance)
                    .push(transition);
            }
        }

        let mut actual_running =
            LifecycleValidationMap::<InstanceId, LifecycleValidationList<_>>::new();
        for edit in &self.running {
            let transition = match (&edit.before, &edit.after) {
                (None, Some(running)) => {
                    let allocations = self
                        .ownerships
                        .iter()
                        .find_map(|ownership| {
                            ownership.after.as_ref().filter(|record| {
                                ownership.before.is_none() && record.owner_instance == edit.instance
                            })
                        })
                        .map_or(running.allocations.as_slice(), |record| {
                            record.allocations.as_slice()
                        });
                    Some(LifecycleValidationRecord::new(
                        LifecycleTransition::Admission,
                        allocations,
                    ))
                }
                (Some(running), None) => Some(LifecycleValidationRecord::new(
                    if self.resource_operations.iter().any(|operation| {
                        operation.matches_cancellation(edit.instance, &running.allocations)
                    }) {
                        LifecycleTransition::Cancellation
                    } else {
                        LifecycleTransition::Completion
                    },
                    &running.allocations,
                )),
                _ => None,
            };
            if let Some(record) = transition {
                actual_running
                    .get_or_insert_default(edit.instance)
                    .push(record);
            }
        }
        if !actual_running.has_same_entries(&expected_running) {
            return Err(delta_invariant(
                "resource lifecycle does not match exact running ownership transitions",
            ));
        }

        let mut actual_instances =
            LifecycleValidationMap::<InstanceId, LifecycleValidationList<_>>::new();
        for edit in &self.instances {
            let transition = match (&edit.before, &edit.after) {
                (Some(before), Some(after))
                    if before.status == InstanceStatus::Queued
                        && after.status == InstanceStatus::Running =>
                {
                    Some(LifecycleTransition::Admission)
                }
                (Some(before), Some(after))
                    if before.status == InstanceStatus::Running
                        && after.status == InstanceStatus::Completed =>
                {
                    Some(LifecycleTransition::Completion)
                }
                (Some(before), Some(after))
                    if matches!(
                        before.status,
                        InstanceStatus::Ready
                            | InstanceStatus::Queued
                            | InstanceStatus::Running
                            | InstanceStatus::Blocked
                    ) && matches!(
                        after.status,
                        InstanceStatus::Cancelled | InstanceStatus::Failed
                    ) =>
                {
                    if before.status != InstanceStatus::Running {
                        None
                    } else {
                        let running = self
                            .running
                            .iter()
                            .find(|running| {
                                running.instance == edit.instance
                                    && running.before.is_some()
                                    && running.after.is_none()
                            })
                            .and_then(|running| running.before.as_ref());
                        Some(
                            if running.is_some_and(|running| {
                                self.resource_operations.iter().any(|operation| {
                                    operation
                                        .matches_completion(edit.instance, &running.allocations)
                                })
                            }) {
                                LifecycleTransition::Completion
                            } else {
                                LifecycleTransition::Cancellation
                            },
                        )
                    }
                }
                _ => None,
            };
            if let Some(transition) = transition {
                actual_instances
                    .get_or_insert_default(edit.instance)
                    .push(transition);
            }
        }
        if !actual_instances.has_same_entries(&expected_instances) {
            return Err(delta_invariant(
                "resource lifecycle does not match running instance status transitions",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    fn validate_scalar_lifecycle_closure_legacy_for_test(
        &self,
    ) -> Result<(), crate::engine_v2::EngineV2Error> {
        self.validate_qec_buffer_token_closure()?;
        let canonical_allocations = |mut allocations: Vec<Allocation>| {
            allocations.sort_by_key(|allocation| allocation.id);
            allocations
        };
        let mut expected_running =
            BTreeMap::<InstanceId, Vec<(LifecycleTransition, Vec<Allocation>)>>::new();
        let mut expected_instances = BTreeMap::<InstanceId, Vec<LifecycleTransition>>::new();
        for (index, operation) in self.resource_operations.iter().enumerate() {
            let index = u64::try_from(index).map_err(|_| {
                crate::engine_v2::EngineV2Error::IdentityOverflow("resource operation index")
            })?;
            let (instance, transition) = if operation.is_admission() {
                let report = self
                    .started
                    .iter()
                    .find(|report| report.operation_index == index)
                    .ok_or_else(|| {
                        delta_invariant("admission operation lacks its canonical start report")
                    })?;
                (report.instance, LifecycleTransition::Admission)
            } else if operation.is_completion() {
                let report = self
                    .completed
                    .iter()
                    .find(|report| report.operation_index == index)
                    .ok_or_else(|| {
                        delta_invariant("completion operation lacks its canonical report")
                    })?;
                (report.instance, LifecycleTransition::Completion)
            } else if operation.is_cancellation() {
                (
                    operation.instance().ok_or_else(|| {
                        delta_invariant("cancellation operation has no instance identity")
                    })?,
                    LifecycleTransition::Cancellation,
                )
            } else {
                continue;
            };
            let mut allocations = operation.allocations().to_vec();
            if transition == LifecycleTransition::Completion {
                allocations.extend(
                    self.qec_buffer_tokens
                        .iter()
                        .filter(|edit| edit.before().is_none())
                        .filter_map(QecBufferTokenEdit::after)
                        .filter(|token| token.producer().instance == instance.0)
                        .map(|token| token.allocation().clone()),
                );
            }
            expected_running
                .entry(instance)
                .or_default()
                .push((transition, canonical_allocations(allocations)));
            expected_instances
                .entry(instance)
                .or_default()
                .push(transition);
        }

        let mut actual_running =
            BTreeMap::<InstanceId, Vec<(LifecycleTransition, Vec<Allocation>)>>::new();
        for edit in &self.running {
            let transition = match (&edit.before, &edit.after) {
                (None, Some(running)) => {
                    let allocations = self
                        .ownerships
                        .iter()
                        .find_map(|ownership| {
                            ownership.after.as_ref().filter(|record| {
                                ownership.before.is_none() && record.owner_instance == edit.instance
                            })
                        })
                        .map_or_else(
                            || running.allocations.clone(),
                            |record| record.allocations.clone(),
                        );
                    Some((LifecycleTransition::Admission, allocations))
                }
                (Some(running), None) => Some((
                    if self.resource_operations.iter().any(|operation| {
                        operation.matches_cancellation(edit.instance, &running.allocations)
                    }) {
                        LifecycleTransition::Cancellation
                    } else {
                        LifecycleTransition::Completion
                    },
                    running.allocations.clone(),
                )),
                _ => None,
            };
            if let Some((transition, allocations)) = transition {
                actual_running
                    .entry(edit.instance)
                    .or_default()
                    .push((transition, canonical_allocations(allocations)));
            }
        }
        if actual_running != expected_running {
            return Err(delta_invariant(
                "resource lifecycle does not match exact running ownership transitions",
            ));
        }

        let mut actual_instances = BTreeMap::<InstanceId, Vec<LifecycleTransition>>::new();
        for edit in &self.instances {
            let transition = match (&edit.before, &edit.after) {
                (Some(before), Some(after))
                    if before.status == InstanceStatus::Queued
                        && after.status == InstanceStatus::Running =>
                {
                    Some(LifecycleTransition::Admission)
                }
                (Some(before), Some(after))
                    if before.status == InstanceStatus::Running
                        && after.status == InstanceStatus::Completed =>
                {
                    Some(LifecycleTransition::Completion)
                }
                (Some(before), Some(after))
                    if matches!(
                        before.status,
                        InstanceStatus::Ready
                            | InstanceStatus::Queued
                            | InstanceStatus::Running
                            | InstanceStatus::Blocked
                    ) && matches!(
                        after.status,
                        InstanceStatus::Cancelled | InstanceStatus::Failed
                    ) =>
                {
                    if before.status != InstanceStatus::Running {
                        None
                    } else {
                        let running = self
                            .running
                            .iter()
                            .find(|running| {
                                running.instance == edit.instance
                                    && running.before.is_some()
                                    && running.after.is_none()
                            })
                            .and_then(|running| running.before.as_ref());
                        Some(
                            if running.is_some_and(|running| {
                                self.resource_operations.iter().any(|operation| {
                                    operation
                                        .matches_completion(edit.instance, &running.allocations)
                                })
                            }) {
                                LifecycleTransition::Completion
                            } else {
                                LifecycleTransition::Cancellation
                            },
                        )
                    }
                }
                _ => None,
            };
            if let Some(transition) = transition {
                actual_instances
                    .entry(edit.instance)
                    .or_default()
                    .push(transition);
            }
        }
        if actual_instances != expected_instances {
            return Err(delta_invariant(
                "resource lifecycle does not match running instance status transitions",
            ));
        }
        Ok(())
    }

    fn validate_qec_buffer_token_closure(&self) -> Result<(), crate::engine_v2::EngineV2Error> {
        for edit in &self.qec_buffer_tokens {
            match (edit.before(), edit.after()) {
                (None, Some(token)) => {
                    let producer = InstanceId(token.producer().instance);
                    let running_handoffs = self
                        .running
                        .iter()
                        .filter(|running| {
                            running.instance == producer
                                && running.after.is_none()
                                && running.before.as_ref().is_some_and(|before| {
                                    before.allocations.contains(token.allocation())
                                })
                        })
                        .count();
                    let process_completions =
                        self.qec_processes
                            .iter()
                            .filter(|process| {
                                process.identity == *token.producer()
                                    && process.phase == match token.role() {
                                        crate::engine_v2::QecBufferTokenRole::SyndromeRound(_) => {
                                            QecPhase::SyndromeTransfer
                                        }
                                        crate::engine_v2::QecBufferTokenRole::FeedbackWindow(_) => {
                                            QecPhase::FeedbackTransfer
                                        }
                                    }
                                    && process.transition == QecTransitionKind::Completion
                            })
                            .count();
                    let released_during_handoff =
                        self.resource_operations.iter().any(|operation| {
                            (operation.is_completion() || operation.is_buffer_claim())
                                && operation.allocations().contains(token.allocation())
                        });
                    if running_handoffs != 1 || process_completions != 1 || released_during_handoff
                    {
                        return Err(delta_invariant(
                            "QEC buffer-token creation lacks one exact producer handoff",
                        ));
                    }
                }
                (Some(token), None) => {
                    let claims = self
                        .resource_operations
                        .iter()
                        .filter(|operation| {
                            operation.is_buffer_claim()
                                && operation.allocations().contains(token.allocation())
                        })
                        .count();
                    let running_overlap = self.running.iter().any(|running| {
                        [running.before.as_ref(), running.after.as_ref()]
                            .into_iter()
                            .flatten()
                            .any(|endpoint| endpoint.allocations.contains(token.allocation()))
                    });
                    if claims != 1 || running_overlap {
                        return Err(delta_invariant(
                            "QEC buffer-token removal lacks one exact aggregate claim",
                        ));
                    }
                }
                _ => {
                    return Err(delta_invariant(
                        "QEC buffer-token journal is not a create-or-remove transition",
                    ))
                }
            }
        }
        Ok(())
    }
}

const INLINE_LIFECYCLE_KEYS: usize = 4;
const INLINE_LIFECYCLE_TRANSITIONS: usize = 2;
const INLINE_LIFECYCLE_ALLOCATIONS: usize = 4;

struct LifecycleValidationMap<K, V> {
    inline: SmallVec<[(K, V); INLINE_LIFECYCLE_KEYS]>,
    spilled: Option<BTreeMap<K, V>>,
}

impl<K: Ord, V> LifecycleValidationMap<K, V> {
    fn new() -> Self {
        Self {
            inline: SmallVec::new(),
            spilled: None,
        }
    }

    fn get(&self, key: &K) -> Option<&V> {
        if let Some(spilled) = &self.spilled {
            return spilled.get(key);
        }
        self.inline
            .binary_search_by(|(existing, _)| existing.cmp(key))
            .ok()
            .map(|index| &self.inline[index].1)
    }

    fn len(&self) -> usize {
        self.spilled
            .as_ref()
            .map_or_else(|| self.inline.len(), BTreeMap::len)
    }

    fn get_or_insert_default(&mut self, key: K) -> &mut V
    where
        V: Default,
    {
        if self.spilled.is_none() {
            match self
                .inline
                .binary_search_by(|(existing, _)| existing.cmp(&key))
            {
                Ok(index) => return &mut self.inline[index].1,
                Err(index) if self.inline.len() < INLINE_LIFECYCLE_KEYS => {
                    self.inline.insert(index, (key, V::default()));
                    return &mut self.inline[index].1;
                }
                Err(_) => {
                    let mut spilled = BTreeMap::new();
                    spilled.extend(self.inline.drain(..));
                    self.spilled = Some(spilled);
                }
            }
        }
        self.spilled
            .get_or_insert_with(BTreeMap::new)
            .entry(key)
            .or_default()
    }

    fn for_each(&self, mut visit: impl FnMut(&K, &V)) {
        if let Some(spilled) = &self.spilled {
            for (key, value) in spilled {
                visit(key, value);
            }
            return;
        }
        for (key, value) in &self.inline {
            visit(key, value);
        }
    }

    fn has_same_entries(&self, other: &Self) -> bool
    where
        V: PartialEq,
    {
        self.len() == other.len() && {
            let mut equal = true;
            self.for_each(|key, value| {
                equal &= other.get(key) == Some(value);
            });
            equal
        }
    }
}

struct LifecycleValidationList<T> {
    inline: SmallVec<[T; INLINE_LIFECYCLE_TRANSITIONS]>,
}

impl<T> Default for LifecycleValidationList<T> {
    fn default() -> Self {
        Self {
            inline: SmallVec::new(),
        }
    }
}

impl<T> LifecycleValidationList<T> {
    fn push(&mut self, value: T) {
        self.inline.push(value);
    }

    fn as_slice(&self) -> &[T] {
        &self.inline
    }
}

impl<T: PartialEq> PartialEq for LifecycleValidationList<T> {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

struct CanonicalAllocations<'a> {
    inline: SmallVec<[&'a Allocation; INLINE_LIFECYCLE_ALLOCATIONS]>,
}

impl<'a> CanonicalAllocations<'a> {
    fn new() -> Self {
        Self {
            inline: SmallVec::new(),
        }
    }

    fn push(&mut self, allocation: &'a Allocation) {
        self.inline.push(allocation);
    }

    fn extend(&mut self, allocations: &'a [Allocation]) {
        for allocation in allocations {
            self.push(allocation);
        }
    }

    fn canonicalize(&mut self) {
        self.inline.sort_by_key(|allocation| allocation.id);
    }

    fn iter(&self) -> CanonicalAllocationIter<'_> {
        CanonicalAllocationIter::Borrowed(self.inline.iter())
    }
}

impl PartialEq for CanonicalAllocations<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}

enum CanonicalAllocationIter<'a> {
    Borrowed(std::slice::Iter<'a, &'a Allocation>),
}

impl<'a> Iterator for CanonicalAllocationIter<'a> {
    type Item = &'a Allocation;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Borrowed(iter) => iter.next().copied(),
        }
    }
}

#[derive(PartialEq)]
struct LifecycleValidationRecord<'a> {
    transition: LifecycleTransition,
    allocations: CanonicalAllocations<'a>,
}

impl<'a> LifecycleValidationRecord<'a> {
    fn new(transition: LifecycleTransition, allocations: &'a [Allocation]) -> Self {
        let mut canonical = CanonicalAllocations::new();
        canonical.extend(allocations);
        canonical.canonicalize();
        Self {
            transition,
            allocations: canonical,
        }
    }
}

#[cfg(test)]
fn legacy_lifecycle_validation_for_test() -> bool {
    use std::sync::OnceLock;

    static LEGACY: OnceLock<bool> = OnceLock::new();
    *LEGACY.get_or_init(|| {
        std::env::var_os("HYBRIDQC_TEST_LEGACY_LIFECYCLE_VALIDATION")
            .is_some_and(|value| value == "1")
    })
}
