use super::*;

fn dense_test_instance(ordinal: u64) -> RuntimeInstance {
    RuntimeInstance {
        id: InstanceId(ordinal),
        identity: LogicalOpId::new(JobId(7), TemplateId(11), 0, 0, 0, ordinal),
        template: TemplateId(11),
        status: InstanceStatus::Ready,
        remaining_work: WorkAmount::new(13),
    }
}

#[test]
fn arbitrary_membership_changes_materialize_one_exact_ordered_view() {
    let mut index = DenseIndex::default();
    let mut inserted = Vec::new();
    for key in [7_u64, 2, 11, 3, 5] {
        inserted.push((key, index.insert(key).unwrap()));
    }

    assert_eq!(index.ordered_keys(), &[2, 3, 5, 7, 11]);
    for (key, handle) in inserted {
        assert_eq!(index.handle(&key), Some(handle));
        assert_eq!(index.resolve(handle), Some(&key));
    }

    assert!(index.remove(&3).is_some());
    assert!(index.remove(&11).is_some());
    index.insert(1).unwrap();
    index.insert(13).unwrap();
    assert_eq!(index.ordered_keys(), &[1, 2, 5, 7, 13]);
}

#[test]
fn reused_slots_reject_every_stale_generation() {
    let mut index = DenseIndex::default();
    let stale = index.insert(7_u64).unwrap();
    assert_eq!(index.remove(&7), Some(stale));
    let current = index.insert(9).unwrap();

    assert_eq!(current.index, stale.index);
    assert_ne!(current.generation, stale.generation);
    assert_eq!(index.resolve(stale), None);
    assert_eq!(index.resolve(current), Some(&9));
}

#[test]
fn generation_wrap_is_rejected_before_any_index_mutation() {
    let mut index = DenseIndex::default();
    let handle = index.insert(7_u64).unwrap();
    index.remove(&7).unwrap();
    index.force_generation_for_test(handle.index, u32::MAX);
    let before = index.clone();

    let error = index.insert(9).unwrap_err().to_string();

    assert!(error.contains("dense slot generation"), "{error}");
    assert_eq!(index, before);
}

#[test]
fn identical_membership_history_has_identical_slots_and_iteration() {
    fn run() -> (Vec<SlotId>, DenseIndex<(u64, u64)>) {
        let mut index = DenseIndex::default();
        let mut handles = Vec::new();
        for key in [(5, 3), (5, 1), (5, 2), (7, 0)] {
            handles.push(index.insert(key).unwrap());
        }
        index.remove(&(5, 2)).unwrap();
        handles.push(index.insert((5, 4)).unwrap());
        (handles, index)
    }

    let (first_handles, first) = run();
    let (second_handles, second) = run();
    assert_eq!(first_handles, second_handles);
    assert_eq!(first, second);
    assert_eq!(first.ordered_keys(), &[(5, 1), (5, 3), (5, 4), (7, 0)]);
}

#[test]
fn slot_operands_cross_the_inline_boundary_without_a_cardinality_limit() {
    let mut operands = SlotIdList::default();
    for index in 0..INLINE_SLOT_IDS {
        operands.push(SlotId::new(index as u32, 0));
    }
    assert!(!operands.spilled());

    operands.push(SlotId::new(INLINE_SLOT_IDS as u32, 0));
    assert!(operands.spilled());
    assert_eq!(operands.len(), INLINE_SLOT_IDS + 1);
    assert_eq!(operands.as_slice()[INLINE_SLOT_IDS].index, 4);
}

#[test]
fn dynamic_synchronization_retains_live_handles_and_invalidates_removed_ones() {
    let mut index = DenseIndex::default();
    index.synchronize_from_ordered([1_u64, 3, 5, 8]).unwrap();
    let one = index.handle(&1).unwrap();
    let removed = index.handle(&3).unwrap();
    let five = index.handle(&5).unwrap();

    index
        .synchronize_from_ordered([1_u64, 2, 5, 13, 21])
        .unwrap();

    assert_eq!(index.handle(&1), Some(one));
    assert_eq!(index.handle(&5), Some(five));
    assert_eq!(index.resolve(removed), None);
    assert_eq!(index.ordered_keys(), &[1, 2, 5, 13, 21]);
}

#[test]
fn synchronization_failure_is_atomic_across_generation_wrap() {
    let mut index = DenseIndex::default();
    index.synchronize_from_ordered([1_u64]).unwrap();
    let handle = index.handle(&1).unwrap();
    index.remove(&1).unwrap();
    index.force_generation_for_test(handle.index, u32::MAX);
    let before = index.clone();

    assert!(index.synchronize_from_ordered([2_u64]).is_err());
    assert_eq!(index, before);
}

#[test]
fn forward_and_reverse_membership_restore_the_exact_canonical_view() {
    let mut index = DenseIndex::default();
    let before = [2_u64, 3, 7, 11];
    let after = [2_u64, 5, 7, 13];
    index.synchronize_from_ordered(before).unwrap();

    index.synchronize_from_ordered(after).unwrap();
    assert_eq!(index.ordered_keys(), &after);
    index.synchronize_from_ordered(before).unwrap();

    assert_eq!(index.ordered_keys(), &before);
    for key in before {
        let handle = index.handle(&key).unwrap();
        assert_eq!(index.resolve(handle), Some(&key));
    }
}

#[test]
fn long_churn_is_bounded_by_peak_live_identity_count() {
    let mut index = DenseIndex::default();
    let mut previous = None;
    for key in 0_u64..100_000 {
        if let Some(previous) = previous {
            index.remove(&previous).unwrap();
        }
        index.insert(key).unwrap();
        previous = Some(key);
        assert_eq!(index.live_slots(), 1);
        assert_eq!(index.allocated_slots(), 1);
    }
}

#[test]
fn scheduler_sidecar_matches_every_canonical_hot_store_identity() {
    let (mut state, delta) = resource_lifecycle_fixture();
    for edit in &delta.instances {
        state.instances.0.insert(
            edit.instance,
            edit.after.clone().expect("fixture inserts an instance"),
        );
    }
    for edit in &delta.ready {
        state.ready.0.remove(&edit.instance);
    }
    for edit in &delta.running {
        state.running.0.insert(
            edit.instance,
            edit.after.clone().expect("fixture inserts a running row"),
        );
    }
    for edit in &delta.ownerships {
        state.ownerships.0.insert(
            edit.key.clone(),
            edit.after.clone().expect("fixture inserts ownership"),
        );
    }
    let mut indexes = DenseSchedulerIndexes::default();

    indexes.synchronize_from_state(&state).unwrap();

    assert!(indexes.exactly_matches_state(&state));
    assert!(indexes.instances.handle(&InstanceId(1)).is_some());
    assert!(indexes.running.handle(&InstanceId(1)).is_some());
    assert!(indexes
        .ownerships
        .handle(&OwnershipKey::new(JobId(7), ResourceId(3)))
        .is_some());

    for edit in delta.ownerships.iter().rev() {
        state.ownerships.0.remove(&edit.key);
    }
    for edit in delta.running.iter().rev() {
        state.running.0.remove(&edit.instance);
    }
    for edit in delta.ready.iter().rev() {
        state.ready.0.insert(
            edit.instance,
            edit.before.clone().expect("fixture removes a ready row"),
        );
    }
    for edit in delta.instances.iter().rev() {
        state.instances.0.insert(
            edit.instance,
            edit.before.clone().expect("fixture updates an instance"),
        );
    }
    indexes.synchronize_from_state(&state).unwrap();
    assert!(indexes.exactly_matches_state(&state));
    assert_eq!(indexes.instances.ordered_keys(), &[InstanceId(1)]);
    assert!(indexes.running.ordered_keys().is_empty());
    assert!(indexes.ownerships.ordered_keys().is_empty());
}

#[test]
fn dense_delta_plan_addresses_every_hot_edit_endpoint_in_effect_order() {
    let (state, delta) = resource_lifecycle_fixture();
    let mut indexes = DenseSchedulerIndexes::default();
    indexes.synchronize_from_state(&state).unwrap();

    let plan = indexes.plan_delta(&delta, true).unwrap();

    assert_eq!(
        plan.bindings()
            .iter()
            .map(|binding| binding.store)
            .collect::<Vec<_>>(),
        vec![
            DenseStore::Instances,
            DenseStore::Ready,
            DenseStore::Running,
            DenseStore::Ownerships,
        ]
    );
    assert!(plan.bindings()[0].before.is_some());
    assert_eq!(plan.bindings()[0].before, plan.bindings()[0].after);
    assert!(plan.bindings()[1].before.is_some());
    assert!(plan.bindings()[1].after.is_none());
    assert!(plan.bindings()[2].before.is_none());
    assert!(plan.bindings()[2].after.is_some());
    assert!(plan.bindings()[3].before.is_none());
    assert!(plan.bindings()[3].after.is_some());
}

#[test]
fn failed_dense_plan_restores_generations_free_list_and_order_bit_for_bit() {
    let first = dense_test_instance(1);
    let missing_source = dense_test_instance(2);
    let delta = TransitionDelta {
        instances: vec![
            InstanceEdit {
                instance: first.id,
                before: None,
                after: Some(first),
            },
            InstanceEdit {
                instance: missing_source.id,
                before: Some(missing_source),
                after: None,
            },
        ],
        ..TransitionDelta::default()
    };
    let mut indexes = DenseSchedulerIndexes::default();
    indexes
        .synchronize_from_state(&SchedulerState::default())
        .unwrap();
    let before = indexes.clone();

    let error = indexes.plan_delta(&delta, true).unwrap_err().to_string();

    assert!(error.contains("source membership mismatch"), "{error}");
    assert_eq!(indexes, before);
}

#[test]
fn dense_validator_restores_indexes_after_success_and_every_projected_failure() {
    let delta = TransitionDelta {
        instances: (1..=4)
            .map(|ordinal| {
                let instance = dense_test_instance(ordinal);
                InstanceEdit {
                    instance: instance.id,
                    before: None,
                    after: Some(instance),
                }
            })
            .collect(),
        ..TransitionDelta::default()
    };
    let state = SchedulerState::default();
    let mut indexes = DenseSchedulerIndexes::default();
    indexes.synchronize_from_state(&state).unwrap();
    let mut columns = DenseSchedulerColumns::default();
    columns.synchronize_from_state(&indexes, &state).unwrap();
    let plan = indexes.plan_delta(&delta, true).unwrap();
    let program = lower_shadow_effects_with_dense(&delta, &plan).unwrap();
    let before = indexes.clone();

    validate_shadow_effects_with_dense(&state, &delta, &program, &mut indexes, &columns, &plan)
        .unwrap();
    assert_eq!(indexes, before);

    for ordinal in 0..program.dense_bindings.len() {
        let mut corrupted = program.clone();
        let handle = corrupted.dense_bindings[ordinal]
            .after
            .expect("fixture inserts every projected identity");
        corrupted.dense_bindings[ordinal].after = Some(SlotId::new(
            handle.index,
            handle.generation.checked_add(1).unwrap(),
        ));

        let error = validate_shadow_effects_with_dense(
            &state,
            &delta,
            &corrupted,
            &mut indexes,
            &columns,
            &plan,
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains("stale dense binding"), "{error}");
        assert_eq!(indexes, before, "failure at binding {ordinal} leaked state");
    }
}

#[test]
fn dynamic_dense_binding_spills_are_exact_and_bounded_by_peak_live_identities() {
    const IDENTITIES: u64 = 40;
    let delta = TransitionDelta {
        instances: (1..=IDENTITIES)
            .map(|ordinal| {
                let instance = dense_test_instance(ordinal);
                InstanceEdit {
                    instance: instance.id,
                    before: None,
                    after: Some(instance),
                }
            })
            .collect(),
        ..TransitionDelta::default()
    };
    let mut indexes = DenseSchedulerIndexes::default();
    indexes
        .synchronize_from_state(&SchedulerState::default())
        .unwrap();

    for _ in 0..64 {
        let before_apply = indexes.clone();
        let apply = indexes.plan_delta(&delta, true).unwrap();
        assert!(apply.bindings_spilled());
        assert_eq!(indexes, before_apply);
        indexes.commit_planned_delta(&delta, true, apply.bindings());
        assert_eq!(indexes.instances.live_slots(), IDENTITIES as usize);

        let before_revert = indexes.clone();
        let revert = indexes.plan_delta(&delta, false).unwrap();
        assert!(revert.bindings_spilled());
        assert_eq!(indexes, before_revert);
        indexes.commit_planned_delta(&delta, false, revert.bindings());
        assert_eq!(indexes.instances.live_slots(), 0);
        assert_eq!(indexes.instances.allocated_slots(), IDENTITIES as usize);
    }
}

#[test]
fn chained_insert_update_delete_reuses_one_live_handle_then_invalidates_it() {
    let instance = RuntimeInstance {
        id: InstanceId(41),
        identity: LogicalOpId::new(JobId(7), TemplateId(11), 0, 0, 0, 41),
        template: TemplateId(11),
        status: InstanceStatus::Ready,
        remaining_work: WorkAmount::new(13),
    };
    let mut updated = instance.clone();
    updated.remaining_work = WorkAmount::new(8);
    let delta = TransitionDelta {
        instances: vec![
            InstanceEdit {
                instance: instance.id,
                before: None,
                after: Some(instance.clone()),
            },
            InstanceEdit {
                instance: instance.id,
                before: Some(instance),
                after: Some(updated.clone()),
            },
            InstanceEdit {
                instance: updated.id,
                before: Some(updated),
                after: None,
            },
        ],
        ..TransitionDelta::default()
    };
    let mut indexes = DenseSchedulerIndexes::default();
    indexes
        .synchronize_from_state(&SchedulerState::default())
        .unwrap();
    let original = indexes.clone();

    let plan = indexes.plan_delta(&delta, true).unwrap();
    let inserted = plan.bindings()[0].after.unwrap();

    assert_eq!(plan.bindings()[1].before, Some(inserted));
    assert_eq!(plan.bindings()[1].after, Some(inserted));
    assert_eq!(plan.bindings()[2].before, Some(inserted));
    assert!(plan.bindings()[2].after.is_none());
    assert_eq!(indexes, original);

    indexes.commit_planned_delta(&delta, true, plan.bindings());
    assert!(indexes.instances.ordered_keys().is_empty());
    assert_eq!(indexes.instances.resolve(inserted), None);
    assert_eq!(indexes.instances.live_slots(), 0);
    assert_eq!(indexes.instances.allocated_slots(), 1);
}

#[test]
fn dense_aware_lowering_and_independent_validation_cover_every_binding() {
    let (state, delta) = resource_lifecycle_fixture();
    let mut indexes = DenseSchedulerIndexes::default();
    indexes.synchronize_from_state(&state).unwrap();
    let mut columns = DenseSchedulerColumns::default();
    columns.synchronize_from_state(&indexes, &state).unwrap();
    let plan = indexes.plan_delta(&delta, true).unwrap();

    let program = lower_shadow_effects_with_dense(&delta, &plan).unwrap();

    assert!(program.dense_bindings_complete);
    assert_eq!(program.dense_bindings.as_slice(), plan.bindings());
    validate_shadow_effects_with_dense(&state, &delta, &program, &mut indexes, &columns, &plan)
        .unwrap();
}

#[test]
fn dense_validator_rejects_missing_wrong_store_and_stale_bindings() {
    let (state, delta) = resource_lifecycle_fixture();
    let mut indexes = DenseSchedulerIndexes::default();
    indexes.synchronize_from_state(&state).unwrap();
    let mut columns = DenseSchedulerColumns::default();
    columns.synchronize_from_state(&indexes, &state).unwrap();
    let plan = indexes.plan_delta(&delta, true).unwrap();
    let program = lower_shadow_effects_with_dense(&delta, &plan).unwrap();

    let mut missing = program.clone();
    missing.dense_bindings.pop();
    let error =
        validate_shadow_effects_with_dense(&state, &delta, &missing, &mut indexes, &columns, &plan)
            .unwrap_err()
            .to_string();
    assert!(error.contains("dense binding count"), "{error}");

    let mut wrong_store = program.clone();
    wrong_store.dense_bindings[0].store = DenseStore::Ready;
    let error = validate_shadow_effects_with_dense(
        &state,
        &delta,
        &wrong_store,
        &mut indexes,
        &columns,
        &plan,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("dense binding store"), "{error}");

    let mut stale = program;
    let handle = stale.dense_bindings[0].before.unwrap();
    stale.dense_bindings[0].before = Some(SlotId::new(handle.index, handle.generation + 1));
    let error =
        validate_shadow_effects_with_dense(&state, &delta, &stale, &mut indexes, &columns, &plan)
            .unwrap_err()
            .to_string();
    assert!(error.contains("stale dense binding"), "{error}");
}

#[test]
fn dense_validator_restores_indexes_after_success_and_every_binding_failure() {
    let (state, delta) = resource_lifecycle_fixture();
    let mut indexes = DenseSchedulerIndexes::default();
    indexes.synchronize_from_state(&state).unwrap();
    let mut columns = DenseSchedulerColumns::default();
    columns.synchronize_from_state(&indexes, &state).unwrap();
    let plan = indexes.plan_delta(&delta, true).unwrap();
    let program = lower_shadow_effects_with_dense(&delta, &plan).unwrap();
    let before = indexes.clone();

    validate_shadow_effects_with_dense(&state, &delta, &program, &mut indexes, &columns, &plan)
        .unwrap();
    assert_eq!(indexes, before);

    for ordinal in 0..program.dense_bindings.len() {
        let mut corrupted = program.clone();
        let binding = &mut corrupted.dense_bindings[ordinal];
        if let Some(handle) = binding.after {
            binding.after = Some(SlotId::new(handle.index, handle.generation.wrapping_add(1)));
        } else {
            let handle = binding.before.unwrap();
            binding.before = Some(SlotId::new(handle.index, handle.generation.wrapping_add(1)));
        }

        validate_shadow_effects_with_dense(
            &state,
            &delta,
            &corrupted,
            &mut indexes,
            &columns,
            &plan,
        )
        .unwrap_err();
        assert_eq!(indexes, before, "binding failure {ordinal} leaked mutation");
    }
}

#[test]
fn dense_columns_materialize_exact_order_and_reject_stale_addresses() {
    let (state, _) = resource_lifecycle_fixture();
    let mut indexes = DenseSchedulerIndexes::default();
    indexes.synchronize_from_state(&state).unwrap();
    let mut columns = DenseSchedulerColumns::default();
    columns.synchronize_from_state(&indexes, &state).unwrap();
    let handle = indexes.instances.handle(&InstanceId(1)).unwrap();

    assert_eq!(
        columns.instances.get(&indexes.instances, handle),
        state.instances.0.get(&InstanceId(1))
    );
    assert_eq!(
        columns.instances.materialize_ordered(&indexes.instances),
        state
            .instances
            .0
            .iter()
            .map(|(key, value)| (*key, value.clone()))
            .collect::<Vec<_>>()
    );

    indexes.instances.remove(&InstanceId(1)).unwrap();
    assert_eq!(columns.instances.get(&indexes.instances, handle), None);
}

#[test]
fn dense_validator_rejects_rich_value_drift_before_mutation() {
    let (state, delta) = resource_lifecycle_fixture();
    let mut indexes = DenseSchedulerIndexes::default();
    indexes.synchronize_from_state(&state).unwrap();
    let mut columns = DenseSchedulerColumns::default();
    columns.synchronize_from_state(&indexes, &state).unwrap();
    let plan = indexes.plan_delta(&delta, true).unwrap();
    let program = lower_shadow_effects_with_dense(&delta, &plan).unwrap();
    let handle = indexes.instances.handle(&InstanceId(1)).unwrap();
    columns
        .instances
        .get_mut(&indexes.instances, handle)
        .unwrap()
        .remaining_work = WorkAmount::new(99);

    let error =
        validate_shadow_effects_with_dense(&state, &delta, &program, &mut indexes, &columns, &plan)
            .unwrap_err()
            .to_string();

    assert!(error.contains("dense source columns"), "{error}");
    assert_eq!(
        state.instances.0[&InstanceId(1)].remaining_work,
        WorkAmount::new(13)
    );
}

#[test]
fn dense_sidecar_is_excluded_from_canonical_scheduler_signatures() {
    let (mut state, _) = resource_lifecycle_fixture();
    let before = state.normalized_signature();

    state.synchronize_dense_indexes_for_test().unwrap();

    assert_eq!(state.normalized_signature(), before);
    assert!(state.dense_indexes.exactly_matches_state(&state));
    assert!(state
        .dense_columns
        .exactly_matches_state(&state.dense_indexes, &state));
}

#[test]
fn administrative_apply_and_revert_keep_the_persistent_sidecar_exact() {
    let (mut state, mut delta) = materialization_fixture();
    let template = TemplateId(11);
    state
        .program
        .insert(
            template,
            NodeTemplate::Operation(OperationTemplate::new("dense-commit", WorkAmount::new(13))),
        )
        .unwrap();
    state.program.set_root(JobId(7), template).unwrap();
    delta.time = None;
    delta.cursors.clear();
    state.synchronize_dense_indexes_for_test().unwrap();
    let before = state.normalized_signature();

    state.apply_delta(&delta).unwrap();

    assert!(state.dense_indexes.exactly_matches_state(&state));
    assert!(state
        .dense_columns
        .exactly_matches_state(&state.dense_indexes, &state));
    let applied = state
        .dense_indexes
        .instances
        .handle(&InstanceId(1))
        .unwrap();
    state.revert_delta(&delta).unwrap();

    assert_eq!(state.normalized_signature(), before);
    assert!(state.dense_indexes.exactly_matches_state(&state));
    assert!(state
        .dense_columns
        .exactly_matches_state(&state.dense_indexes, &state));
    assert_eq!(state.dense_indexes.instances.resolve(applied), None);
}

#[test]
#[ignore = "release-only equal-work BTreeMap versus dense-slot lookup/update ablation"]
fn dense_slot_lookup_and_value_update_ablation() {
    use std::{hint::black_box, time::Instant};

    const IDENTITIES: usize = 4_096;
    const OPERATIONS: usize = 1_000_000;
    const REPETITIONS: usize = 5;

    let mut canonical_seed = BTreeMap::new();
    for ordinal in 0..IDENTITIES {
        let id = InstanceId(u64::try_from(ordinal + 1).unwrap());
        canonical_seed.insert(
            id,
            RuntimeInstance {
                id,
                identity: LogicalOpId::new(
                    JobId(i64::try_from(ordinal % 17).unwrap()),
                    TemplateId(u32::try_from(ordinal % 31 + 1).unwrap()),
                    u64::try_from(ordinal / 17).unwrap(),
                    u32::try_from(ordinal % 7).unwrap(),
                    u32::try_from(ordinal % 5).unwrap(),
                    u64::try_from(ordinal + 1).unwrap(),
                ),
                template: TemplateId(u32::try_from(ordinal % 31 + 1).unwrap()),
                status: InstanceStatus::Ready,
                remaining_work: WorkAmount::new(13),
            },
        );
    }
    let mut index = DenseIndex::default();
    index
        .synchronize_from_ordered(canonical_seed.keys().copied())
        .unwrap();
    let mut dense_seed = DenseColumn::default();
    dense_seed
        .synchronize_from_map(&index, &canonical_seed)
        .unwrap();
    let handles = canonical_seed
        .keys()
        .map(|key| (*key, index.handle(key).unwrap()))
        .collect::<Vec<_>>();
    let probe = |step: usize| {
        // A full-period permutation because IDENTITIES is a power of two and
        // the multiplier is odd. The workload visits every arbitrary identity.
        step.wrapping_mul(2_654_435_761) & (IDENTITIES - 1)
    };

    let mut tree_times = Vec::with_capacity(REPETITIONS);
    let mut dense_times = Vec::with_capacity(REPETITIONS);
    let mut tree_allocations = Vec::with_capacity(REPETITIONS);
    let mut dense_allocations = Vec::with_capacity(REPETITIONS);
    let mut final_tree = None;
    let mut final_dense = None;
    for repetition in 0..REPETITIONS {
        let mut tree = canonical_seed.clone();
        let mut dense = dense_seed.clone();

        let run_tree = |tree: &mut BTreeMap<InstanceId, RuntimeInstance>| {
            let allocation_before = crate::test_allocator::snapshot();
            let started = Instant::now();
            for step in 0..OPERATIONS {
                let (key, _) = handles[probe(step)];
                let row = tree.get_mut(&key).unwrap();
                row.remaining_work = if row.remaining_work == WorkAmount::new(13) {
                    WorkAmount::new(17)
                } else {
                    WorkAmount::new(13)
                };
                black_box(row.remaining_work);
            }
            (
                started.elapsed().as_nanos(),
                crate::test_allocator::snapshot().delta_since(allocation_before),
            )
        };
        let run_dense = |dense: &mut DenseColumn<RuntimeInstance>| {
            let allocation_before = crate::test_allocator::snapshot();
            let started = Instant::now();
            for step in 0..OPERATIONS {
                let (_, handle) = handles[probe(step)];
                let row = dense.get_mut(&index, handle).unwrap();
                row.remaining_work = if row.remaining_work == WorkAmount::new(13) {
                    WorkAmount::new(17)
                } else {
                    WorkAmount::new(13)
                };
                black_box(row.remaining_work);
            }
            (
                started.elapsed().as_nanos(),
                crate::test_allocator::snapshot().delta_since(allocation_before),
            )
        };

        let (tree_ns, tree_allocation, dense_ns, dense_allocation) = if repetition % 2 == 0 {
            let (tree_ns, tree_allocation) = run_tree(&mut tree);
            let (dense_ns, dense_allocation) = run_dense(&mut dense);
            (tree_ns, tree_allocation, dense_ns, dense_allocation)
        } else {
            let (dense_ns, dense_allocation) = run_dense(&mut dense);
            let (tree_ns, tree_allocation) = run_tree(&mut tree);
            (tree_ns, tree_allocation, dense_ns, dense_allocation)
        };
        tree_times.push(tree_ns);
        dense_times.push(dense_ns);
        tree_allocations.push(tree_allocation);
        dense_allocations.push(dense_allocation);
        final_tree = Some(tree);
        final_dense = Some(dense);
    }
    tree_times.sort_unstable();
    dense_times.sort_unstable();
    let tree_median = tree_times[REPETITIONS / 2];
    let dense_median = dense_times[REPETITIONS / 2];
    let materialization_allocation_before = crate::test_allocator::snapshot();
    let materialization_started = Instant::now();
    let materialized = final_dense.as_ref().unwrap().materialize_ordered(&index);
    let materialization_ns = materialization_started.elapsed().as_nanos();
    let materialization_allocation =
        crate::test_allocator::snapshot().delta_since(materialization_allocation_before);
    let expected = final_tree
        .unwrap()
        .into_iter()
        .collect::<Vec<(InstanceId, RuntimeInstance)>>();

    assert_eq!(materialized, expected);
    assert!(
        dense_median < tree_median,
        "dense lookup/update median {dense_median} ns did not beat tree median {tree_median} ns"
    );
    assert!(tree_allocations
        .iter()
        .all(|snapshot| snapshot.allocation_calls == 0));
    assert!(dense_allocations
        .iter()
        .all(|snapshot| snapshot.allocation_calls == 0));
    println!(
        "dense_slot_ablation identities={IDENTITIES} operations={OPERATIONS} repetitions={REPETITIONS} tree_median_ns={tree_median} dense_median_ns={dense_median} speedup={:.6} tree_allocations={tree_allocations:?} dense_allocations={dense_allocations:?} materialization_ns={materialization_ns} materialization_allocation={materialization_allocation:?}",
        tree_median as f64 / dense_median as f64,
    );
}
