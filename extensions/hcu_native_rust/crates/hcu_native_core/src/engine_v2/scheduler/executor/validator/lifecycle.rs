use std::collections::BTreeMap;

use super::{validation_error, CanonicalEffectSnapshot};
use crate::engine_v2::foundation::{EngineV2Error, InstanceId};
use crate::engine_v2::ir::InstanceStatus;
use crate::engine_v2::qec::{QecBufferTokenEdit, QecBufferTokenRole, QecPhase, QecTransitionKind};
use crate::engine_v2::resource::Allocation;
use crate::engine_v2::scheduler::delta::CanonicalLifecycleSpan;
use crate::engine_v2::scheduler::RunningEntry;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum ValidatedLifecycleTransition {
    Admission,
    Completion,
    Cancellation,
}

pub(super) fn validate_resource_lifecycle(
    snapshot: &CanonicalEffectSnapshot,
) -> Result<(), EngineV2Error> {
    if snapshot.canonical_lifecycle_spans.is_empty() {
        return validate_resource_lifecycle_unsegmented(snapshot);
    }
    validate_lifecycle_partitions(snapshot)?;
    for span in &snapshot.canonical_lifecycle_spans {
        let segment = lifecycle_segment(snapshot, span)?;
        validate_resource_lifecycle_unsegmented(&segment)?;
    }
    Ok(())
}

fn validate_resource_lifecycle_unsegmented(
    snapshot: &CanonicalEffectSnapshot,
) -> Result<(), EngineV2Error> {
    validate_qec_buffer_token_closure(snapshot)?;

    for report in &snapshot.started {
        let operation_index = usize::try_from(report.operation_index).map_err(|_| {
            validation_error("started allocation report operation index overflows usize")
        })?;
        let operation = snapshot
            .resource_operations
            .get(operation_index)
            .ok_or_else(|| {
                validation_error("started allocation report references a missing operation")
            })?;
        if !operation.matches_admission(report.instance, operation.allocations()) {
            return Err(validation_error(
                "started allocation report references a non-admission operation",
            ));
        }
        let running = snapshot
            .running
            .iter()
            .find_map(|edit| {
                (edit.instance == report.instance && edit.before.is_none())
                    .then_some(edit.after.as_ref())
                    .flatten()
            })
            .ok_or_else(|| validation_error("started allocation report has no running creation"))?;
        let ownership_acquisition = snapshot.ownerships.iter().find_map(|edit| {
            let record = edit.after.as_ref()?;
            (edit.before.is_none()
                && record.owner_instance == report.instance
                && record.allocations == operation.allocations())
            .then_some(record)
        });
        let allocation_endpoint_matches = match ownership_acquisition {
            Some(_) => running.allocations.is_empty(),
            None => running.allocations == operation.allocations(),
        };
        if !allocation_endpoint_matches {
            return Err(validation_error(
                "started allocation report has no exact running or ownership allocation bundle",
            ));
        }
    }

    for report in &snapshot.completed {
        let operation_index = usize::try_from(report.operation_index).map_err(|_| {
            validation_error("completed allocation report operation index overflows usize")
        })?;
        let operation = snapshot
            .resource_operations
            .get(operation_index)
            .ok_or_else(|| {
                validation_error("completed allocation report references a missing operation")
            })?;
        if !operation.matches_completion(report.instance, operation.allocations()) {
            return Err(validation_error(
                "completed allocation report references a non-completion operation",
            ));
        }
    }

    for edit in &snapshot.ownerships {
        if [edit.before.as_ref(), edit.after.as_ref()]
            .into_iter()
            .flatten()
            .any(|record| record.key != edit.key)
        {
            return Err(validation_error(
                "ownership allocation bundle has a mismatched key",
            ));
        }
        let coupled = match (&edit.before, &edit.after) {
            (None, Some(record)) => snapshot.resource_operations.iter().any(|operation| {
                operation.matches_admission(record.owner_instance, &record.allocations)
            }),
            (Some(record), None) => snapshot.resource_operations.iter().any(|operation| {
                operation.matches_ownership_release(record.owner_instance, &record.allocations)
            }),
            (Some(before), Some(after)) => {
                before.owner_instance == after.owner_instance
                    && before.template == after.template
                    && before.allocations == after.allocations
            }
            (None, None) => false,
        };
        if !coupled {
            return Err(validation_error(
                "ownership allocation bundle is detached from its exact resource operation",
            ));
        }
    }

    let mut expected_running =
        BTreeMap::<InstanceId, Vec<(ValidatedLifecycleTransition, Vec<Allocation>)>>::new();
    let mut expected_instances = BTreeMap::<InstanceId, Vec<ValidatedLifecycleTransition>>::new();
    {
        for (index, operation) in snapshot.resource_operations.iter().enumerate() {
            let index = u64::try_from(index)
                .map_err(|_| validation_error("resource operation index overflows u64"))?;
            let (instance, transition) = if operation.is_admission() {
                let report = snapshot
                    .started
                    .iter()
                    .find(|report| report.operation_index == index)
                    .ok_or_else(|| {
                        validation_error("admission operation lacks its start report")
                    })?;
                (report.instance, ValidatedLifecycleTransition::Admission)
            } else if operation.is_completion() {
                let report = snapshot
                    .completed
                    .iter()
                    .find(|report| report.operation_index == index)
                    .ok_or_else(|| {
                        validation_error(
                            "completion operation lacks its completed allocation report",
                        )
                    })?;
                (report.instance, ValidatedLifecycleTransition::Completion)
            } else if operation.is_cancellation() {
                (
                    operation.instance().ok_or_else(|| {
                        validation_error("cancellation operation has no instance identity")
                    })?,
                    ValidatedLifecycleTransition::Cancellation,
                )
            } else {
                continue;
            };
            let mut allocations = operation.allocations().to_vec();
            if transition == ValidatedLifecycleTransition::Completion {
                allocations.extend(
                    snapshot
                        .qec_buffer_tokens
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
    }

    let mut actual_running =
        BTreeMap::<InstanceId, Vec<(ValidatedLifecycleTransition, Vec<Allocation>)>>::new();
    for edit in &snapshot.running {
        let transition = match (&edit.before, &edit.after) {
            (None, Some(running)) => {
                let allocations = snapshot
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
                Some((ValidatedLifecycleTransition::Admission, allocations))
            }
            (Some(running), None) => Some((
                if snapshot.resource_operations.iter().any(|operation| {
                    operation.matches_cancellation(edit.instance, &running.allocations)
                }) {
                    ValidatedLifecycleTransition::Cancellation
                } else {
                    ValidatedLifecycleTransition::Completion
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
    canonicalize_authority(&mut actual_running);
    canonicalize_authority(&mut expected_running);
    if actual_running != expected_running {
        let admissions = snapshot
            .resource_operations
            .iter()
            .filter(|operation| operation.is_admission())
            .count();
        let completions = snapshot
            .resource_operations
            .iter()
            .filter(|operation| operation.is_completion())
            .count();
        let cancellations = snapshot
            .resource_operations
            .iter()
            .filter(|operation| operation.is_cancellation())
            .count();
        return Err(validation_error(format!(
            "resource lifecycle does not match exact running ownership transitions: operations={} admissions={admissions} completions={completions} cancellations={cancellations} running_edits={} structural_lifecycles={} structural_recurrences={}",
            snapshot.resource_operations.len(),
            snapshot.running.len(),
            snapshot.structural_lifecycles.len(),
            snapshot.structural_recurrences.len(),
        )));
    }

    let mut actual_instances = BTreeMap::<InstanceId, Vec<ValidatedLifecycleTransition>>::new();
    for edit in &snapshot.instances {
        let transition = match (&edit.before, &edit.after) {
            (Some(before), Some(after))
                if before.status == InstanceStatus::Queued
                    && after.status == InstanceStatus::Running =>
            {
                Some(ValidatedLifecycleTransition::Admission)
            }
            (Some(before), Some(after))
                if before.status == InstanceStatus::Running
                    && after.status == InstanceStatus::Completed =>
            {
                Some(ValidatedLifecycleTransition::Completion)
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
                    let running = snapshot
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
                            snapshot.resource_operations.iter().any(|operation| {
                                operation.matches_completion(edit.instance, &running.allocations)
                            })
                        }) {
                            ValidatedLifecycleTransition::Completion
                        } else {
                            ValidatedLifecycleTransition::Cancellation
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
    canonicalize_authority(&mut actual_instances);
    canonicalize_authority(&mut expected_instances);
    if actual_instances != expected_instances {
        return Err(validation_error(
            "resource lifecycle does not match running instance status transitions",
        ));
    }
    Ok(())
}

fn validate_lifecycle_partitions(snapshot: &CanonicalEffectSnapshot) -> Result<(), EngineV2Error> {
    let spans = &snapshot.canonical_lifecycle_spans;
    validate_partition(
        spans,
        CanonicalLifecycleSpan::resource_operation_span,
        snapshot.resource_operations.len(),
        "resource operations",
    )?;
    validate_partition(
        spans,
        CanonicalLifecycleSpan::started_span,
        snapshot.started.len(),
        "started reports",
    )?;
    validate_partition(
        spans,
        CanonicalLifecycleSpan::completed_span,
        snapshot.completed.len(),
        "completed reports",
    )?;
    validate_partition(
        spans,
        CanonicalLifecycleSpan::instance_span,
        snapshot.instances.len(),
        "instance edits",
    )?;
    validate_partition(
        spans,
        CanonicalLifecycleSpan::running_span,
        snapshot.running.len(),
        "running edits",
    )?;
    validate_partition(
        spans,
        CanonicalLifecycleSpan::structural_recurrence_span,
        snapshot.structural_recurrences.len(),
        "structural recurrence edits",
    )?;
    validate_partition(
        spans,
        CanonicalLifecycleSpan::structural_lifecycle_span,
        snapshot.structural_lifecycles.len(),
        "structural lifecycle edits",
    )?;
    validate_partition(
        spans,
        CanonicalLifecycleSpan::ownership_span,
        snapshot.ownerships.len(),
        "ownership edits",
    )?;
    validate_partition(
        spans,
        CanonicalLifecycleSpan::qec_process_span,
        snapshot.qec_processes.len(),
        "QEC process edits",
    )?;
    validate_partition(
        spans,
        CanonicalLifecycleSpan::qec_buffer_token_span,
        snapshot.qec_buffer_tokens.len(),
        "QEC buffer-token edits",
    )
}

fn validate_partition(
    spans: &[CanonicalLifecycleSpan],
    select: impl Fn(&CanonicalLifecycleSpan) -> (usize, usize),
    length: usize,
    label: &str,
) -> Result<(), EngineV2Error> {
    let mut next = 0_usize;
    for span in spans {
        let (start, end) = select(span);
        if start != next || end < start || end > length {
            return Err(validation_error(format!(
                "canonical lifecycle span has noncontiguous {label}",
            )));
        }
        next = end;
    }
    if next != length {
        return Err(validation_error(format!(
            "canonical lifecycle spans do not cover all {label}",
        )));
    }
    Ok(())
}

fn lifecycle_segment(
    snapshot: &CanonicalEffectSnapshot,
    span: &CanonicalLifecycleSpan,
) -> Result<CanonicalEffectSnapshot, EngineV2Error> {
    let operation_span = span.resource_operation_span();
    let operation_offset = u64::try_from(operation_span.0)
        .map_err(|_| validation_error("lifecycle operation offset overflows u64"))?;
    let operation_end = u64::try_from(operation_span.1)
        .map_err(|_| validation_error("lifecycle operation end overflows u64"))?;
    let mut segment = snapshot.clone();
    segment.canonical_lifecycle_spans.clear();
    segment.resource_operations =
        snapshot.resource_operations[operation_span.0..operation_span.1].to_vec();
    segment.started = snapshot.started[span.started_span().0..span.started_span().1]
        .iter()
        .map(|report| {
            if report.operation_index < operation_offset || report.operation_index >= operation_end
            {
                return Err(validation_error(
                    "lifecycle started report crosses a transition boundary",
                ));
            }
            let mut report = report.clone();
            report.operation_index -= operation_offset;
            Ok(report)
        })
        .collect::<Result<Vec<_>, _>>()?;
    segment.completed = snapshot.completed[span.completed_span().0..span.completed_span().1]
        .iter()
        .map(|report| {
            if report.operation_index < operation_offset || report.operation_index >= operation_end
            {
                return Err(validation_error(
                    "lifecycle completed report crosses a transition boundary",
                ));
            }
            let mut report = report.clone();
            report.operation_index -= operation_offset;
            Ok(report)
        })
        .collect::<Result<Vec<_>, _>>()?;
    segment.instances = snapshot.instances[span.instance_span().0..span.instance_span().1].to_vec();
    segment.running = snapshot.running[span.running_span().0..span.running_span().1].to_vec();
    segment.structural_recurrences = snapshot.structural_recurrences
        [span.structural_recurrence_span().0..span.structural_recurrence_span().1]
        .to_vec();
    segment.structural_lifecycles = snapshot.structural_lifecycles
        [span.structural_lifecycle_span().0..span.structural_lifecycle_span().1]
        .to_vec();
    segment.ownerships =
        snapshot.ownerships[span.ownership_span().0..span.ownership_span().1].to_vec();
    segment.qec_processes =
        snapshot.qec_processes[span.qec_process_span().0..span.qec_process_span().1].to_vec();
    segment.qec_buffer_tokens = snapshot.qec_buffer_tokens
        [span.qec_buffer_token_span().0..span.qec_buffer_token_span().1]
        .to_vec();
    Ok(segment)
}

type RunningLifecycleAuthority =
    BTreeMap<InstanceId, Vec<(ValidatedLifecycleTransition, Vec<Allocation>)>>;
type InstanceLifecycleAuthority = BTreeMap<InstanceId, Vec<ValidatedLifecycleTransition>>;

fn canonicalize_authority<K: Ord, V: Ord>(authority: &mut BTreeMap<K, Vec<V>>) {
    for transitions in authority.values_mut() {
        transitions.sort();
    }
}

fn validate_qec_buffer_token_closure(
    snapshot: &CanonicalEffectSnapshot,
) -> Result<(), EngineV2Error> {
    for edit in &snapshot.qec_buffer_tokens {
        match (edit.before(), edit.after()) {
            (None, Some(token)) => {
                let producer = InstanceId(token.producer().instance);
                let running_handoffs = snapshot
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
                let expected_phase = match token.role() {
                    QecBufferTokenRole::SyndromeRound(_) => QecPhase::SyndromeTransfer,
                    QecBufferTokenRole::FeedbackWindow(_) => QecPhase::FeedbackTransfer,
                };
                let process_completions = snapshot
                    .qec_processes
                    .iter()
                    .filter(|process| {
                        process.identity == *token.producer()
                            && process.phase == expected_phase
                            && process.transition == QecTransitionKind::Completion
                    })
                    .count();
                let released_during_handoff =
                    snapshot.resource_operations.iter().any(|operation| {
                        (operation.is_completion() || operation.is_buffer_claim())
                            && operation.allocations().contains(token.allocation())
                    });
                if running_handoffs != 1 || process_completions != 1 || released_during_handoff {
                    return Err(validation_error(format!(
                        "QEC buffer-token creation lacks one exact producer handoff: running_handoffs={running_handoffs} process_completions={process_completions} released_during_handoff={released_during_handoff} running_edits={} process_edits={} resource_operations={} lifecycle_spans={}",
                        snapshot.running.len(),
                        snapshot.qec_processes.len(),
                        snapshot.resource_operations.len(),
                        snapshot.canonical_lifecycle_spans.len(),
                    )));
                }
            }
            (Some(token), None) => {
                let claims = snapshot
                    .resource_operations
                    .iter()
                    .filter(|operation| {
                        operation.is_buffer_claim()
                            && operation.allocations().contains(token.allocation())
                    })
                    .count();
                let running_overlap = snapshot.running.iter().any(|running| {
                    [running.before.as_ref(), running.after.as_ref()]
                        .into_iter()
                        .flatten()
                        .any(|endpoint| endpoint.allocations.contains(token.allocation()))
                });
                if claims != 1 || running_overlap {
                    return Err(validation_error(
                        "QEC buffer-token removal lacks one exact aggregate claim",
                    ));
                }
            }
            _ => {
                return Err(validation_error(
                    "QEC buffer-token journal is not a create-or-remove transition",
                ));
            }
        }
    }
    Ok(())
}

fn canonical_allocations(mut allocations: Vec<Allocation>) -> Vec<Allocation> {
    allocations.sort_by_key(|allocation| allocation.id);
    allocations
}
