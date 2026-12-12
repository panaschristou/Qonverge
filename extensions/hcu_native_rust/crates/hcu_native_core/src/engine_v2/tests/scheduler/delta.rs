use super::*;
use crate::engine_v2::foundation::performance_instrumentation::{
    delta_merge_footprint, performance_footprint, reset_delta_merge_footprint,
    reset_performance_footprint,
};
use crate::engine_v2::{
    AllocationId, CapacityVector, EventPayload, ExecutionScope, InstanceStatus, JobId, LogicalOpId,
    ResourceCatalog, ResourceDemand, ResourceId, SequenceRange, TemplateId, WorkAmount,
};

#[test]
fn accounting_delta_is_owned_by_accounting_and_preserves_round_trip() {
    let canonical = crate::engine_v2::accounting::AccountingDelta {
        elapsed: DurationTick::new(7).unwrap(),
        stage_service: BTreeMap::from([("decode".to_owned(), 5)]),
        stage_wait: BTreeMap::from([("decode".to_owned(), 2)]),
        resource_busy: BTreeMap::from([(ResourceId(3), 5)]),
        queue_area: BTreeMap::from([(ResourceId(3), 2)]),
        stage_count: BTreeMap::from([("decode".to_owned(), 1)]),
        ..crate::engine_v2::accounting::AccountingDelta::default()
    };
    let facade: AccountingDelta = canonical.clone();
    assert_eq!(facade, canonical);

    let mut ledger = crate::engine_v2::accounting::AccountingLedger::default();
    let before = ledger.clone();
    ledger.apply(&canonical).unwrap();
    ledger.revert(&canonical).unwrap();
    assert_eq!(ledger, before);
}

#[test]
fn structural_edits_are_canonical_contract_reexports() {
    use crate::engine_v2::workload::structural::contracts as canonical;

    fn family(value: canonical::StructuralFamilyEdit) -> crate::engine_v2::StructuralFamilyEdit {
        value
    }
    fn fallback(
        value: canonical::StructuralFallbackEdit,
    ) -> crate::engine_v2::StructuralFallbackEdit {
        value
    }
    fn lifecycle(
        value: canonical::StructuralLifecycleEdit,
    ) -> crate::engine_v2::StructuralLifecycleEdit {
        value
    }
    fn continuation(
        value: canonical::StructuralContinuationEdit,
    ) -> crate::engine_v2::StructuralContinuationEdit {
        value
    }
    fn completion(
        value: canonical::StructuralCompletionTableEdit,
    ) -> crate::engine_v2::StructuralCompletionTableEdit {
        value
    }
    fn recurrence(
        value: canonical::StructuralRecurrenceEdit,
    ) -> crate::engine_v2::StructuralRecurrenceEdit {
        value
    }
    fn sticky(
        value: canonical::StructuralStickyBindingEdit,
    ) -> crate::engine_v2::StructuralStickyBindingEdit {
        value
    }

    let _ = (
        family,
        fallback,
        lifecycle,
        continuation,
        completion,
        recurrence,
        sticky,
    );
}

#[test]
fn structural_fallback_reasons_have_unique_stable_signature_tags() {
    let cases = [
        (StructuralFallbackReason::NestedCursorRoot, vec![9, 0]),
        (
            StructuralFallbackReason::PartiallyMaterializedSpawn,
            vec![9, 1],
        ),
        (StructuralFallbackReason::HeterogeneousChild, vec![9, 2]),
        (StructuralFallbackReason::DynamicOwnership, vec![9, 3]),
        (StructuralFallbackReason::BindingHints, vec![9, 4]),
        (
            StructuralFallbackReason::UnsupportedControlFrame,
            vec![9, 5],
        ),
    ];

    for (reason, expected) in cases {
        let mut bytes = Vec::new();
        BoundaryReason::StructuralFallback(reason).append_signature(&mut bytes);
        assert_eq!(bytes, expected);
    }
}

#[test]
fn canonical_transition_spans_are_independent_of_diagnostic_reason_count() {
    let mut receiver = TransitionDelta {
        boundary: BoundaryReason::PolicyDecision,
        diagnostic_boundaries: vec![BoundaryReason::PolicyDecision, BoundaryReason::RandomDraw],
        ..TransitionDelta::default()
    };
    let incoming = TransitionDelta {
        boundary: BoundaryReason::ResourceInternal,
        ..TransitionDelta::default()
    };

    receiver.merge(incoming).unwrap();

    assert_eq!(receiver.canonical_lifecycle_spans.len(), 2);
    assert_eq!(receiver.diagnostic_boundaries.len(), 3);
    receiver.validate_canonical_structure().unwrap();
}

#[test]
fn billion_identity_sequence_interval_is_validated_without_expansion() {
    let range = SequenceRange::new(SequenceId(17), 1_000_000_000).unwrap();
    let change = Some(ValueChange::new(SequenceId(17), SequenceId(1_000_000_017)));

    validate_issued_sequence_intervals(&BTreeSet::new(), &[range], &change, "event sequence")
        .unwrap();
}

#[test]
fn compact_sequence_interval_rejects_gaps_and_scalar_overlap() {
    let range = SequenceRange::new(SequenceId(18), 9).unwrap();
    let change = Some(ValueChange::new(SequenceId(17), SequenceId(27)));
    assert!(validate_issued_sequence_intervals(
        &BTreeSet::new(),
        &[range],
        &change,
        "event sequence",
    )
    .is_err());

    let issued = BTreeSet::from([SequenceId(20)]);
    let covering = SequenceRange::new(SequenceId(17), 10).unwrap();
    assert!(
        validate_issued_sequence_intervals(&issued, &[covering], &change, "event sequence",)
            .is_err()
    );
}

#[test]
fn execution_scope_separates_binding_and_ownership_keys() {
    let job = JobId(7);
    let device = ResourceId(3);
    let left = ExecutionScope::root().child(TemplateId(11), 0);
    let right = ExecutionScope::root().child(TemplateId(11), 1);

    assert_ne!(
        ResourceBindingKey::in_scope(job, left.clone(), "DQC"),
        ResourceBindingKey::in_scope(job, right.clone(), "DQC")
    );
    assert_ne!(
        OwnershipKey::in_scope(job, left, device),
        OwnershipKey::in_scope(job, right, device)
    );
    assert_eq!(
        ResourceBindingKey::new(job, "DQC").scope,
        ExecutionScope::root()
    );
    assert_eq!(OwnershipKey::new(job, device).scope, ExecutionScope::root());
}

fn admission(resources: &ResourceCatalog, instance: InstanceId) -> ResourceBundleOperation {
    resources
        .plan_admit_atomic(
            instance,
            &[ResourceDemand::new(
                ResourceId(1),
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            Tick::ZERO,
        )
        .unwrap()
}

fn runtime(instance: InstanceId, status: InstanceStatus) -> RuntimeInstance {
    RuntimeInstance {
        id: instance,
        identity: LogicalOpId::new(
            JobId(i64::try_from(instance.0).unwrap()),
            TemplateId(1),
            0,
            0,
            0,
            instance.0,
        ),
        template: TemplateId(1),
        status,
        remaining_work: WorkAmount::new(1),
    }
}

fn closed_admission(operation: ResourceBundleOperation, instance: InstanceId) -> TransitionDelta {
    let allocations = operation.allocations().to_vec();
    TransitionDelta {
        resource_operations: vec![operation],
        started: vec![StartedAllocation {
            instance,
            operation_index: 0,
        }],
        instances: vec![InstanceEdit {
            instance,
            before: Some(runtime(instance, InstanceStatus::Queued)),
            after: Some(runtime(instance, InstanceStatus::Running)),
        }],
        running: vec![RunningEdit {
            instance,
            before: None,
            after: Some(RunningEntry::new(instance, allocations)),
        }],
        ..TransitionDelta::default()
    }
}

fn closed_completion(operation: ResourceBundleOperation, instance: InstanceId) -> TransitionDelta {
    let allocations = operation.allocations().to_vec();
    let mut completed = runtime(instance, InstanceStatus::Completed);
    completed.remaining_work = WorkAmount::ZERO;
    TransitionDelta {
        resource_operations: vec![operation],
        completed: vec![CompletedAllocation {
            instance,
            operation_index: 0,
        }],
        instances: vec![InstanceEdit {
            instance,
            before: Some(runtime(instance, InstanceStatus::Running)),
            after: Some(completed),
        }],
        running: vec![RunningEdit {
            instance,
            before: Some(RunningEntry::new(instance, allocations)),
            after: None,
        }],
        ..TransitionDelta::default()
    }
}

#[test]
fn failed_scalar_merge_leaves_receiver_unchanged() {
    let mut receiver = TransitionDelta {
        time: Some(ValueChange::new(Tick::ZERO, Tick::new(1).unwrap())),
        sequence: Some(ValueChange::new(SequenceId(0), SequenceId(0))),
        ..TransitionDelta::default()
    };
    let before = receiver.clone();
    let incoming = TransitionDelta {
        time: Some(ValueChange::new(
            Tick::new(1).unwrap(),
            Tick::new(2).unwrap(),
        )),
        sequence: Some(ValueChange::new(SequenceId(9), SequenceId(9))),
        ..TransitionDelta::default()
    };

    assert!(receiver.merge(incoming).is_err());
    assert_eq!(receiver, before);
}

#[test]
fn failed_accounting_merge_leaves_receiver_unchanged() {
    let mut receiver = TransitionDelta {
        accounting: AccountingDelta {
            elapsed: DurationTick::new(i128::MAX).unwrap(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    let before = receiver.clone();
    let incoming = TransitionDelta {
        accounting: AccountingDelta {
            elapsed: DurationTick::new(1).unwrap(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };

    assert!(receiver.merge(incoming).is_err());
    assert_eq!(receiver, before);
}

#[test]
fn merge_rejects_dangling_incoming_report_transactionally() {
    let mut receiver = TransitionDelta::default();
    let before = receiver.clone();
    let incoming = TransitionDelta {
        started: vec![StartedAllocation {
            instance: InstanceId(1),
            operation_index: 0,
        }],
        ..TransitionDelta::default()
    };

    assert!(receiver.merge(incoming).is_err());
    assert_eq!(receiver, before);
}

#[test]
fn merge_rejects_report_with_wrong_operation_type_transactionally() {
    let mut resources = ResourceCatalog::default();
    resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let admitted = admission(&resources, InstanceId(1));
    let allocations = admitted.allocations().to_vec();
    resources.apply_bundle_operation(&admitted).unwrap();
    let completion = resources
        .plan_complete_atomic(InstanceId(1), &allocations, Tick::ZERO)
        .unwrap();
    let mut receiver = TransitionDelta::default();
    let before = receiver.clone();
    let incoming = TransitionDelta {
        resource_operations: vec![completion],
        started: vec![StartedAllocation {
            instance: InstanceId(1),
            operation_index: 0,
        }],
        ..TransitionDelta::default()
    };

    assert!(receiver.merge(incoming).is_err());
    assert_eq!(receiver, before);
}

#[test]
fn merge_rejects_noncontiguous_resource_operation_chain_transactionally() {
    let mut resources = ResourceCatalog::default();
    resources
        .insert_capacity(ResourceId(1), CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    let first = admission(&resources, InstanceId(1));
    let second = admission(&resources, InstanceId(2));
    let mut receiver = closed_admission(first, InstanceId(1));
    let before = receiver.clone();
    let incoming = closed_admission(second, InstanceId(2));

    assert!(receiver.merge(incoming).is_err());
    assert_eq!(receiver, before);
}

#[test]
fn valid_report_indices_rebase_to_the_merged_operation_chain() {
    let mut resources = ResourceCatalog::default();
    resources
        .insert_capacity(ResourceId(1), CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    let first = admission(&resources, InstanceId(1));
    resources.apply_bundle_operation(&first).unwrap();
    let second = admission(&resources, InstanceId(2));
    let mut receiver = closed_admission(first, InstanceId(1));
    let incoming = closed_admission(second, InstanceId(2));

    receiver.merge(incoming).unwrap();

    assert_eq!(receiver.started[1].operation_index, 1);
    assert!(receiver.started_allocations(&receiver.started[1]).is_some());
}

#[test]
fn known_sequential_merge_matches_exhaustive_merge_without_revalidation() {
    let mut resources = ResourceCatalog::default();
    resources
        .insert_capacity(ResourceId(1), CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    let first = admission(&resources, InstanceId(1));
    resources.apply_bundle_operation(&first).unwrap();
    let second = admission(&resources, InstanceId(2));
    let receiver = closed_admission(first, InstanceId(1));
    let incoming = closed_admission(second, InstanceId(2));

    let mut exhaustive = receiver.clone();
    exhaustive.merge(incoming.clone()).unwrap();

    reset_performance_footprint();
    let mut sequential = receiver;
    sequential
        .preflight_known_sequential_merge(&incoming)
        .unwrap();
    assert_eq!(performance_footprint().transition_delta_validations, 0);
    sequential.merge_preflighted(incoming);

    assert_eq!(sequential, exhaustive);
    sequential.validate_canonical_structure().unwrap();
}

#[test]
fn preflighted_merge_adopts_the_first_nonempty_field_buffer() {
    let event = ScheduledEvent::new(Tick::ZERO, SequenceId(7), EventPayload::Arrive(JobId(1)));
    let scheduled = vec![event.clone()];
    let incoming_pointer = scheduled.as_ptr();
    let incoming_capacity = scheduled.capacity();
    let incoming = TransitionDelta {
        scheduled,
        ..TransitionDelta::default()
    };
    let mut receiver = TransitionDelta::default();
    reset_delta_merge_footprint();

    receiver.merge_preflighted(incoming);

    let footprint = delta_merge_footprint();
    assert_eq!(receiver.scheduled, vec![event]);
    assert_eq!(
        receiver.scheduled.as_ptr(),
        incoming_pointer,
        "the first nonempty field must transfer its owned buffer without copying"
    );
    assert_eq!(receiver.scheduled.capacity(), incoming_capacity);
    assert_eq!(footprint.empty_receiver_buffer_transfers, 1);
    assert!(footprint.transferred_incoming_capacity_bytes > 0);
}

#[test]
fn preflighted_merge_avoids_a_temporary_synthetic_lifecycle_vector() {
    let mut receiver = TransitionDelta {
        boundary: BoundaryReason::PolicyDecision,
        diagnostic_boundaries: Vec::with_capacity(2),
        ..TransitionDelta::default()
    };
    receiver
        .diagnostic_boundaries
        .push(BoundaryReason::PolicyDecision);
    let receiver_span = CanonicalLifecycleSpan::full(&receiver);
    receiver.canonical_lifecycle_spans = Vec::with_capacity(2);
    receiver.canonical_lifecycle_spans.push(receiver_span);
    let incoming = TransitionDelta {
        boundary: BoundaryReason::ResourceInternal,
        diagnostic_boundaries: vec![BoundaryReason::ResourceInternal],
        ..TransitionDelta::default()
    };
    reset_delta_merge_footprint();
    let before = crate::test_allocator::snapshot();

    receiver.merge_preflighted(incoming);

    let allocation = crate::test_allocator::snapshot().delta_since(before);
    let footprint = delta_merge_footprint();
    assert_eq!(
        allocation.allocation_calls, 0,
        "a synthetic incoming lifecycle span must be pushed directly: {allocation:?}"
    );
    assert_eq!(footprint.synthetic_incoming_lifecycle_spans, 1);
    assert_eq!(footprint.synthetic_incoming_lifecycle_direct_pushes, 1);
    assert_eq!(receiver.canonical_lifecycle_spans.len(), 2);
    assert_eq!(
        receiver.diagnostic_boundaries,
        vec![
            BoundaryReason::PolicyDecision,
            BoundaryReason::ResourceInternal
        ]
    );
}

#[test]
fn known_sequential_merge_preflights_numeric_overflow_transactionally() {
    let receiver = TransitionDelta {
        accounting: AccountingDelta {
            elapsed: DurationTick::new(i128::MAX).unwrap(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    let before = receiver.clone();
    let incoming = TransitionDelta {
        accounting: AccountingDelta {
            elapsed: DurationTick::new(1).unwrap(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };

    assert!(receiver
        .preflight_known_sequential_merge(&incoming)
        .is_err());
    assert_eq!(receiver, before);
}

#[test]
fn merge_rejects_implicit_sequence_issuance_transactionally() {
    let mut receiver = TransitionDelta {
        sequence: Some(ValueChange::new(SequenceId(0), SequenceId(1))),
        scheduled: vec![ScheduledEvent::new(
            Tick::ZERO,
            SequenceId(0),
            EventPayload::Arrive(JobId(1)),
        )],
        ..TransitionDelta::default()
    };
    let before = receiver.clone();
    let incoming = TransitionDelta {
        scheduled: vec![ScheduledEvent::new(
            Tick::ZERO,
            SequenceId(1),
            EventPayload::Arrive(JobId(2)),
        )],
        ..TransitionDelta::default()
    };

    assert!(receiver.merge(incoming).is_err());
    assert_eq!(receiver, before);
}

#[test]
fn merge_rejects_admission_operation_missing_required_report() {
    let mut resources = ResourceCatalog::default();
    resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let mut receiver = TransitionDelta::default();
    let before = receiver.clone();
    let incoming = TransitionDelta {
        resource_operations: vec![admission(&resources, InstanceId(1))],
        ..TransitionDelta::default()
    };

    assert!(receiver.merge(incoming).is_err());
    assert_eq!(receiver, before);
}

#[test]
fn merge_rejects_nonconserving_explicit_sequence_journal() {
    let mut receiver = TransitionDelta::default();
    let before = receiver.clone();
    let incoming = TransitionDelta {
        sequence: Some(ValueChange::new(SequenceId(0), SequenceId(2))),
        scheduled: vec![ScheduledEvent::new(
            Tick::ZERO,
            SequenceId(0),
            EventPayload::Arrive(JobId(1)),
        )],
        ..TransitionDelta::default()
    };

    assert!(receiver.merge(incoming).is_err());
    assert_eq!(receiver, before);
}

#[test]
fn merge_rejects_admission_missing_running_ownership_transactionally() {
    let mut resources = ResourceCatalog::default();
    resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let mut incoming = closed_admission(admission(&resources, InstanceId(1)), InstanceId(1));
    incoming.running.clear();
    let mut receiver = TransitionDelta::default();
    let before = receiver.clone();

    assert!(receiver.merge(incoming).is_err());
    assert_eq!(receiver, before);
}

#[test]
fn merge_rejects_admission_missing_running_instance_transition_transactionally() {
    let mut resources = ResourceCatalog::default();
    resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let mut incoming = closed_admission(admission(&resources, InstanceId(1)), InstanceId(1));
    incoming.instances.clear();
    let mut receiver = TransitionDelta::default();
    let before = receiver.clone();

    assert!(receiver.merge(incoming).is_err());
    assert_eq!(receiver, before);
}

#[test]
fn merge_rejects_admission_mismatched_running_instance_transition_transactionally() {
    let mut resources = ResourceCatalog::default();
    resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let mut incoming = closed_admission(admission(&resources, InstanceId(1)), InstanceId(1));
    incoming.instances[0].after = Some(runtime(InstanceId(1), InstanceStatus::Completed));
    let mut receiver = TransitionDelta::default();
    let before = receiver.clone();

    assert!(receiver.merge(incoming).is_err());
    assert_eq!(receiver, before);
}

#[test]
fn merge_rejects_completion_missing_running_ownership_transactionally() {
    let mut resources = ResourceCatalog::default();
    resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let instance = InstanceId(1);
    let admitted = admission(&resources, instance);
    let allocations = admitted.allocations().to_vec();
    resources.apply_bundle_operation(&admitted).unwrap();
    let completed = resources
        .plan_complete_atomic(instance, &allocations, Tick::ZERO)
        .unwrap();
    let mut incoming = closed_completion(completed, instance);
    incoming.running.clear();
    let mut receiver = TransitionDelta::default();
    let before = receiver.clone();

    assert!(receiver.merge(incoming).is_err());
    assert_eq!(receiver, before);
}

#[test]
fn merge_rejects_completion_with_divergent_allocation_record_transactionally() {
    let mut resources = ResourceCatalog::default();
    resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let instance = InstanceId(1);
    let admitted = admission(&resources, instance);
    let allocations = admitted.allocations().to_vec();
    resources.apply_bundle_operation(&admitted).unwrap();
    let completed = resources
        .plan_complete_atomic(instance, &allocations, Tick::ZERO)
        .unwrap();
    let mut incoming = closed_completion(completed, instance);
    incoming.running[0].before.as_mut().unwrap().allocations[0].started_at = Tick::new(1).unwrap();
    let mut receiver = TransitionDelta::default();
    let before = receiver.clone();

    assert!(receiver.merge(incoming).is_err());
    assert_eq!(receiver, before);
}

#[test]
fn merge_rejects_noncontiguous_instance_edit_chain_transactionally() {
    let instance = InstanceId(1);
    let mut receiver = TransitionDelta {
        instances: vec![InstanceEdit {
            instance,
            before: None,
            after: Some(runtime(instance, InstanceStatus::Ready)),
        }],
        ..TransitionDelta::default()
    };
    let before = receiver.clone();
    let incoming = TransitionDelta {
        instances: vec![InstanceEdit {
            instance,
            before: None,
            after: Some(runtime(instance, InstanceStatus::Queued)),
        }],
        ..TransitionDelta::default()
    };

    assert!(receiver.merge(incoming).is_err());
    assert_eq!(receiver, before);
}

#[test]
fn merge_rejects_noncontiguous_ready_edit_chain_transactionally() {
    let instance = InstanceId(1);
    let ready = ReadyEntry::new(instance, Tick::ZERO, SequenceId(0));
    let mut receiver = TransitionDelta {
        ready: vec![ReadyEdit {
            instance,
            before: Some(ready.clone()),
            after: None,
        }],
        ..TransitionDelta::default()
    };
    let before = receiver.clone();
    let incoming = TransitionDelta {
        ready: vec![ReadyEdit {
            instance,
            before: Some(ready),
            after: None,
        }],
        ..TransitionDelta::default()
    };

    assert!(receiver.merge(incoming).is_err());
    assert_eq!(receiver, before);
}

#[test]
fn merge_rejects_noncontiguous_running_edit_chain_transactionally() {
    let instance = InstanceId(1);
    let first = RunningEntry::new(
        instance,
        vec![Allocation {
            id: AllocationId(1),
            resource: ResourceId(1),
            instance,
            capacity: CapacityVector::new(1, 0, 0, 0, 0),
            lane: None,
            lock: None,
            affinity: None,
            started_at: Tick::ZERO,
        }],
    );
    let second = RunningEntry::new(
        instance,
        vec![Allocation {
            id: AllocationId(2),
            resource: ResourceId(1),
            instance,
            capacity: CapacityVector::new(1, 0, 0, 0, 0),
            lane: None,
            lock: None,
            affinity: None,
            started_at: Tick::ZERO,
        }],
    );
    let mut receiver = TransitionDelta {
        running: vec![RunningEdit {
            instance,
            before: Some(first.clone()),
            after: Some(first),
        }],
        ..TransitionDelta::default()
    };
    let before = receiver.clone();
    let incoming = TransitionDelta {
        running: vec![RunningEdit {
            instance,
            before: Some(second.clone()),
            after: Some(second),
        }],
        ..TransitionDelta::default()
    };

    assert!(receiver.merge(incoming).is_err());
    assert_eq!(receiver, before);
}

#[test]
fn canonical_start_and_complete_chain_is_closed_in_one_delta() {
    let mut resources = ResourceCatalog::default();
    resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let instance = InstanceId(1);
    let admitted = admission(&resources, instance);
    let allocations = admitted.allocations().to_vec();
    resources.apply_bundle_operation(&admitted).unwrap();
    let completed = resources
        .plan_complete_atomic(instance, &allocations, Tick::ZERO)
        .unwrap();
    let mut delta = closed_admission(admitted, instance);
    let mut completion = closed_completion(completed, instance);
    completion.completed[0].operation_index = 1;
    delta
        .resource_operations
        .append(&mut completion.resource_operations);
    delta.completed.append(&mut completion.completed);
    delta.instances.append(&mut completion.instances);
    delta.running.append(&mut completion.running);

    delta.validate_canonical_structure().unwrap();
}

#[test]
fn sequential_admission_and_completion_deltas_merge_as_one_closed_chain() {
    let mut resources = ResourceCatalog::default();
    resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let instance = InstanceId(1);
    let admitted = admission(&resources, instance);
    let allocations = admitted.allocations().to_vec();
    resources.apply_bundle_operation(&admitted).unwrap();
    let completed = resources
        .plan_complete_atomic(instance, &allocations, Tick::ZERO)
        .unwrap();
    let mut receiver = closed_admission(admitted, instance);
    let incoming = closed_completion(completed, instance);

    receiver.merge(incoming).unwrap();

    assert_eq!(receiver.resource_operations.len(), 2);
    assert_eq!(receiver.completed[0].operation_index, 1);
    receiver.validate_canonical_structure().unwrap();
}

#[test]
fn edit_chain_validation_preserves_ordered_endpoints_after_inline_capacity() {
    let absent = None;
    let one = Some(1_u64);
    let two = Some(2_u64);

    validate_edit_chain(
        "test",
        [
            (1_u64, &absent, &one),
            (2_u64, &absent, &one),
            (1_u64, &one, &two),
        ],
    )
    .unwrap();

    validate_edit_chain("test spill", (0_u64..17).map(|key| (key, &absent, &one))).unwrap();

    assert!(
        validate_edit_chain("test", [(1_u64, &absent, &one), (1_u64, &absent, &two),],).is_err()
    );
}

#[test]
#[ignore = "release-only common-shape canonical edit-chain allocation gate"]
fn common_shape_edit_chain_validation_is_allocation_free() {
    use std::hint::black_box;

    const ITERATIONS: usize = 10_000;
    let absent = None;
    let one = Some(1_u64);
    let two = Some(2_u64);
    let bindings = (0_i64..4)
        .map(|job| ResourceBindingEdit {
            key: ResourceBindingKey::new(JobId(job), format!("resource-{job}")),
            before: None,
            after: Some(ResourceId(u32::try_from(job).unwrap())),
        })
        .collect::<Vec<_>>();

    validate_edit_chain(
        "selector warmup",
        [(1_u64, &absent, &one), (1_u64, &one, &two)],
    )
    .unwrap();
    validate_binding_chain(&bindings).unwrap();
    let before = crate::test_allocator::snapshot();
    for _ in 0..ITERATIONS {
        validate_edit_chain(
            "allocation gate",
            black_box([
                (1_u64, &absent, &one),
                (2_u64, &absent, &one),
                (3_u64, &absent, &one),
                (4_u64, &absent, &one),
                (1_u64, &one, &two),
            ]),
        )
        .unwrap();
        validate_binding_chain(black_box(&bindings)).unwrap();
    }
    let allocation = crate::test_allocator::snapshot().delta_since(before);

    assert_eq!(allocation.allocation_calls, 0, "{allocation:?}");
    assert_eq!(allocation.allocated_bytes, 0, "{allocation:?}");
}

#[test]
#[ignore = "release-only common scalar lifecycle-closure allocation gate"]
fn common_scalar_lifecycle_closure_validation_is_allocation_free() {
    use std::hint::black_box;

    const ITERATIONS: usize = 10_000;
    let mut resources = ResourceCatalog::default();
    resources
        .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let delta = closed_admission(admission(&resources, InstanceId(1)), InstanceId(1));
    delta.validate_lifecycle_closure_unsegmented().unwrap();

    let before = crate::test_allocator::snapshot();
    for _ in 0..ITERATIONS {
        black_box(&delta)
            .validate_lifecycle_closure_unsegmented()
            .unwrap();
    }
    let allocation = crate::test_allocator::snapshot().delta_since(before);

    assert_eq!(allocation.allocation_calls, 0, "{allocation:?}");
    assert_eq!(allocation.allocated_bytes, 0, "{allocation:?}");
}

#[test]
#[ignore = "release-only resource-operation chain streaming allocation gate"]
fn single_noop_resource_operation_validation_is_allocation_free() {
    use std::hint::black_box;

    const ITERATIONS: usize = 10_000;
    let resources = ResourceCatalog::default();
    let delta = TransitionDelta {
        resource_operations: vec![resources.plan_advance_to(Tick::ZERO).unwrap()],
        ..TransitionDelta::default()
    };
    delta.validate_canonical_structure().unwrap();

    let before = crate::test_allocator::snapshot();
    for _ in 0..ITERATIONS {
        black_box(&delta).validate_canonical_structure().unwrap();
    }
    let allocation = crate::test_allocator::snapshot().delta_since(before);

    assert_eq!(allocation.allocation_calls, 0, "{allocation:?}");
    assert_eq!(allocation.allocated_bytes, 0, "{allocation:?}");
}

#[test]
fn lifecycle_closure_spills_arbitrary_instance_cardinality_exactly() {
    let mut resources = ResourceCatalog::default();
    resources
        .insert_capacity(ResourceId(1), CapacityVector::new(17, 0, 0, 0, 0))
        .unwrap();
    let mut delta = TransitionDelta::default();

    for raw in 1_u64..=17 {
        let instance = InstanceId(raw);
        let operation = admission(&resources, instance);
        resources.apply_bundle_operation(&operation).unwrap();
        let mut admission = closed_admission(operation, instance);
        admission.started[0].operation_index = raw - 1;
        delta
            .resource_operations
            .append(&mut admission.resource_operations);
        delta.started.append(&mut admission.started);
        delta.instances.append(&mut admission.instances);
        delta.running.append(&mut admission.running);
    }

    delta.validate_lifecycle_closure_unsegmented().unwrap();

    let mut malformed = delta;
    malformed.running[16].after.as_mut().unwrap().allocations[0].id = AllocationId(u64::MAX);
    assert!(malformed.validate_lifecycle_closure_unsegmented().is_err());
}
