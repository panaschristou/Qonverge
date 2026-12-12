use super::*;

#[test]
fn scheduler_state_applies_accounting_from_the_canonical_transition_delta() {
    let mut state = crate::engine_v2::SchedulerState::default();
    let delta = TransitionDelta {
        accounting: AccountingDelta {
            elapsed: DurationTick::new(17).unwrap(),
            stage_service: [("CPU_PRE".to_string(), 11)].into(),
            stage_wait: [("CPU_PRE".to_string(), 3)].into(),
            resource_busy: [(ResourceId(1), 22)].into(),
            queue_area: [(ResourceId(1), 3)].into(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };

    state.apply_delta(&delta).unwrap();

    assert_eq!(state.accounting.elapsed_ticks(), 17);
    assert_eq!(state.accounting.stage_service_ticks("CPU_PRE"), 11);
    assert_eq!(state.accounting.stage_wait_ticks("CPU_PRE"), 3);
    assert_eq!(
        state.accounting.resource_busy_capacity_ticks(ResourceId(1)),
        22
    );
    assert_eq!(state.accounting.queue_area_ticks(ResourceId(1)), 3);
}

#[test]
fn scheduler_hot_paths_never_clone_the_complete_state() {
    let state_source = [
        include_str!("../../../../scheduler/state/mod.rs"),
        include_str!("../../../../scheduler/state/batch_provenance.rs"),
        include_str!("../../../../scheduler/state/binding.rs"),
        include_str!("../../../../scheduler/state/commit.rs"),
        include_str!("../../../../scheduler/state/edit_projection.rs"),
        include_str!("../../../../scheduler/state/executable.rs"),
        include_str!("../../../../scheduler/state/indexes.rs"),
        include_str!("../../../../scheduler/state/invariants.rs"),
        include_str!("../../../../scheduler/state/lookup.rs"),
        include_str!("../../../../scheduler/state/model.rs"),
        include_str!("../../../../scheduler/state/projection.rs"),
        include_str!("../../../../scheduler/state/queue_identity.rs"),
        include_str!("../../../../scheduler/state/runtime.rs"),
        include_str!("../../../../scheduler/state/signature.rs"),
        include_str!("../../../../scheduler/state/stores.rs"),
        include_str!("../../../../scheduler/state/preflight/delta.rs"),
        include_str!("../../../../scheduler/state/preflight/projected.rs"),
        include_str!("../../../../scheduler/state/preflight/resources.rs"),
        include_str!("../../../../scheduler/state/preflight/structural.rs"),
    ]
    .join("\n");
    let projected_source = include_str!("../../../../scheduler/state/preflight/projected.rs");
    let kernel_source = include_str!("../../../../scheduler/kernel/mod.rs");
    let phases_source = include_str!("../../../../scheduler/kernel/phases.rs");
    let admission_source = include_str!("../../../../scheduler/kernel/admission.rs");
    let projected_invariants = projected_source
        .split("fn preflight_projected_invariants")
        .nth(1)
        .unwrap()
        .split("fn projected_running_allocation_count")
        .next()
        .unwrap()
        .split_whitespace()
        .collect::<String>();

    assert!(!state_source.contains("let mut projected = self.clone()"));
    assert!(!kernel_source.contains("let mut projected = state.clone()"));
    assert!(!phases_source.contains("state.running.0.iter().find_map"));
    assert!(!admission_source.contains("pub scheduling: OperationScheduling"));
    assert!(!projected_invariants.contains("self.running.0.values()"));
}

#[test]
fn resource_journal_builds_have_no_snapshot_or_diff_fallback() {
    let arbiter_source = include_str!("../../../../resource/arbiter.rs");
    let operation_source = include_str!("../../../../resource/operation.rs");
    let kernel_source = include_str!("../../../../scheduler/kernel/mod.rs");
    let compact_kernel_source = kernel_source.split_whitespace().collect::<String>();

    assert!(!arbiter_source.contains("snapshot_for_planning"));
    assert!(!arbiter_source.contains("ResourceEffect::prepare("));
    assert!(!arbiter_source.contains("fn projected_batch_timeout_event("));
    assert!(!arbiter_source.contains("fn plan_batch_timeout_token_reconciliation("));
    assert!(!arbiter_source.contains("projected_batch_clones"));
    assert!(!operation_source.contains("fn snapshot_for_planning"));
    assert!(!operation_source.contains("pub(super) fn prepare("));
    assert!(!operation_source.contains("fn reserved_record_edits("));
    assert!(!operation_source.contains("fn set_edits<"));
    assert!(!operation_source.contains("fn sequence_edits<"));
    assert!(!operation_source.contains("fn map_edits<"));
    assert!(!operation_source.contains("fn projected_batch_required_timeout_tokens("));
    assert!(!operation_source.contains("let mut queue = server.queue.clone()"));
    assert!(!operation_source.contains("let mut records = server.records.clone()"));
    assert!(!operation_source.contains("let mut receipts = server.active_receipts.clone()"));
    assert!(!operation_source.contains("let mut witnesses = server.formation_witnesses.clone()"));
    assert!(!compact_kernel_source.contains("exact_frontier:BTreeSet<super::ScheduledEvent>"));
    assert!(!compact_kernel_source.contains(".batch_timeout_events(*resource).cloned()"));
}

#[test]
fn batch_lifecycle_hot_paths_have_no_global_dependency_or_issuance_planners() {
    let state_source = [
        include_str!("../../../../scheduler/state/mod.rs"),
        include_str!("../../../../scheduler/state/batch_provenance.rs"),
        include_str!("../../../../scheduler/state/edit_projection.rs"),
        include_str!("../../../../scheduler/state/model.rs"),
        include_str!("../../../../scheduler/state/queue_identity.rs"),
        include_str!("../../../../scheduler/state/stores.rs"),
    ]
    .join("\n");
    let phases_source = include_str!("../../../../scheduler/kernel/phases.rs");
    let completion_source = include_str!("../../../../scheduler/kernel/completion.rs");

    assert!(!state_source.contains("fn plan_batch_completion_dependency_creation"));
    assert!(!state_source.contains("fn plan_batch_completion_dependency_removal"));
    assert!(!state_source.contains("fn plan_batch_completion_issuance_gc"));
    assert!(!phases_source.contains("plan_batch_completion_dependency_creation"));
    assert!(!completion_source.contains("plan_batch_completion_dependency_removal"));
    assert!(!completion_source.contains("plan_batch_completion_issuance_gc"));
}

#[test]
fn operation_fifo_orders_continuations_by_arrival() {
    let policy = fixtures::policy(PolicyKind::OperationFifoV1);
    let context = fixtures::context(&policy, 10 * SCALE, 0, 0);
    let mut older = fixtures::candidate(2, 2);
    older.enqueued_at = Tick::new(SCALE).unwrap();
    let mut later = fixtures::candidate(1, 1);
    later.enqueued_at = Tick::new(2 * SCALE).unwrap();
    later.class = CandidateClass::OwnershipContinuation;
    let ranked = fixtures::rank(&policy, &context, vec![later, older]);
    assert_eq!(ranked[0].instance, InstanceId(2));
}

#[test]
fn fifo_and_gmp_ranks_match_existing_policy_contract() {
    let fifo_policy = fixtures::policy(PolicyKind::Fifo);
    let context = fixtures::context(&fifo_policy, 10 * SCALE, 0, 0);
    let mut first = fixtures::candidate(1, 1);
    first.enqueued_at = Tick::new(SCALE).unwrap();
    let mut second = fixtures::candidate(2, 2);
    second.enqueued_at = Tick::new(2 * SCALE).unwrap();
    let fifo = fixtures::rank(&fifo_policy, &context, vec![second, first]);
    assert_eq!(fifo[0].instance, InstanceId(1));

    first.task_device_workload = DurationTick::new(SCALE).unwrap();
    first.next_node_workload = DurationTick::new(10 * SCALE).unwrap();
    second.enqueued_at = first.enqueued_at;
    second.task_device_workload = DurationTick::new(10 * SCALE).unwrap();
    second.next_node_workload = DurationTick::new(SCALE).unwrap();
    let gmp_policy = fixtures::policy(PolicyKind::Gmp);
    let gmp_context = fixtures::context(&gmp_policy, 10 * SCALE, 0, 0);
    let gmp = fixtures::rank(&gmp_policy, &gmp_context, vec![first, second]);
    assert_eq!(gmp[0].instance, InstanceId(2));
}

#[test]
fn full_width_sequences_are_panic_free_and_lower_sequence_wins_every_policy_tie() {
    for kind in [
        PolicyKind::Fifo,
        PolicyKind::OperationFifoV1,
        PolicyKind::TimeoutBatch,
        PolicyKind::Abo,
        PolicyKind::MaxPressure,
        PolicyKind::Hoba,
        PolicyKind::Gmp,
        PolicyKind::Unknown,
    ] {
        let policy = fixtures::policy(kind);
        let context = fixtures::context(&policy, SCALE, 4, 4);
        let lower = fixtures::candidate(9, 1_u64 << 63);
        let higher = fixtures::candidate(1, u64::MAX);
        let ranked =
            std::panic::catch_unwind(|| fixtures::rank(&policy, &context, vec![higher, lower]))
                .expect("valid full-width sequence IDs must not panic");

        assert_eq!(ranked[0].queue_sequence, SequenceId(1_u64 << 63));
    }
}

#[test]
fn raw_ticks_above_f64_integer_precision_remain_distinct_in_pressure_and_age_ordering() {
    let base = 1_i128 << 53;
    let mut lower_pressure = fixtures::candidate(1, 1);
    lower_pressure.task_device_workload = DurationTick::new(base).unwrap();
    let mut higher_pressure = fixtures::candidate(2, 2);
    higher_pressure.task_device_workload = DurationTick::new(base + 1).unwrap();
    let max_pressure = fixtures::policy(PolicyKind::MaxPressure);
    let max_pressure_context = fixtures::context(&max_pressure, 0, 4, 4);
    assert_eq!(
        fixtures::rank(
            &max_pressure,
            &max_pressure_context,
            vec![lower_pressure, higher_pressure],
        )[0]
        .instance,
        InstanceId(2)
    );

    let mut older = fixtures::candidate(3, 2);
    older.enqueued_at = Tick::new(base).unwrap();
    let mut newer = fixtures::candidate(4, 1);
    newer.enqueued_at = Tick::new(base + 1).unwrap();
    let fifo = fixtures::policy(PolicyKind::Fifo);
    let fifo_context = fixtures::context(&fifo, base + 1, 4, 4);
    assert_eq!(
        fixtures::rank(&fifo, &fifo_context, vec![newer, older])[0].instance,
        InstanceId(3)
    );

    older.enqueued_at = Tick::ZERO;
    newer.enqueued_at = Tick::new(1).unwrap();
    let gmp = fixtures::policy(PolicyKind::Gmp);
    let gmp_context = fixtures::context(&gmp, base + 1, 4, 4);
    assert_eq!(
        fixtures::rank(&gmp, &gmp_context, vec![newer, older])[0].instance,
        InstanceId(3)
    );
}

#[test]
fn gmp_qa_and_dqc_resources_prioritize_batches_then_use_fifo() {
    for resource in [
        ResourceClass::Qa,
        ResourceClass::Dqc,
        ResourceClass::QaCtrl,
        ResourceClass::DqcCtrl,
    ] {
        let mut first = fixtures::candidate(1, 1);
        first.resource = resource;
        first.enqueued_at = Tick::new(10).unwrap();
        first.task_device_workload = DurationTick::new(1000).unwrap();
        let mut second = fixtures::candidate(2, 2);
        second.resource = resource;
        second.enqueued_at = Tick::new(20).unwrap();
        let mut batch = fixtures::candidate(3, 3);
        batch.resource = resource;
        batch.class = CandidateClass::Batch;

        let policy = fixtures::policy(PolicyKind::Gmp);
        let context = fixtures::context(&policy, 100, 0, 0);
        let ranked = fixtures::rank(&policy, &context, vec![second, batch, first]);
        assert_eq!(
            ranked
                .iter()
                .map(|candidate| candidate.instance)
                .collect::<Vec<_>>(),
            vec![InstanceId(3), InstanceId(1), InstanceId(2)]
        );
    }
}

#[test]
fn hoba_qa_and_dqc_resources_use_duration_minus_point_zero_five_age_and_fifo_ties() {
    for resource in [ResourceClass::Qa, ResourceClass::DqcCtrl] {
        let mut older = fixtures::candidate(1, 2);
        older.resource = resource;
        older.enqueued_at = Tick::ZERO;
        older.duration = DurationTick::new(500).unwrap();
        let mut newer = fixtures::candidate(2, 1);
        newer.resource = resource;
        newer.enqueued_at = Tick::new(1_000).unwrap();
        newer.duration = DurationTick::new(450).unwrap();
        let mut slower = fixtures::candidate(3, 0);
        slower.resource = resource;
        slower.enqueued_at = Tick::new(10_000).unwrap();
        slower.duration = DurationTick::new(1).unwrap();
        let mut batch = fixtures::candidate(4, 4);
        batch.resource = resource;
        batch.class = CandidateClass::Batch;

        let policy = fixtures::policy(PolicyKind::Hoba);
        let context = fixtures::context(&policy, 10_000, 0, 0);
        let ranked = fixtures::rank(&policy, &context, vec![slower, newer, older, batch]);
        assert_eq!(ranked[0].instance, InstanceId(4));
        assert_eq!(ranked[1].instance, InstanceId(1));
        assert_eq!(ranked[2].instance, InstanceId(2));
    }
}

#[test]
fn max_pressure_batches_use_device_workload_without_downstream_subtraction() {
    let mut regular = fixtures::candidate(1, 1);
    regular.task_device_workload = DurationTick::new(10).unwrap();
    regular.next_node_workload = DurationTick::new(9).unwrap();
    let mut batch = fixtures::candidate(2, 2);
    batch.class = CandidateClass::Batch;
    batch.task_device_workload = DurationTick::new(5).unwrap();
    batch.next_node_workload = DurationTick::new(1_000).unwrap();

    let policy = fixtures::policy(PolicyKind::MaxPressure);
    let context = fixtures::context(&policy, 0, 0, 0);
    let ranked = fixtures::rank(&policy, &context, vec![regular, batch]);
    assert_eq!(ranked[0].instance, InstanceId(2));
}

#[test]
fn max_pressure_dqc_gate_can_dispatch_none_or_choose_an_alternative() {
    let policy = PolicyState {
        kind: PolicyKind::MaxPressure,
        params: fixtures::params(&[
            ("gate_dqc_ctrl", json!(true)),
            ("gate_min_tasks", json!(2)),
            ("gate_max_wait_s", json!(0.0000000001)),
        ]),
        version: 1,
    };
    let mut gated = fixtures::candidate(1, 1);
    gated.resource = ResourceClass::DqcCtrl;
    gated.class = CandidateClass::DqcControlStage;
    let gated_context =
        fixtures::context(&policy, 100, 0, 0).with_dqc_gate(1, DurationTick::new(50).unwrap());

    assert_eq!(
        policy.eligibility(&gated, &gated_context),
        CandidateEligibility::Gated
    );
    assert!(fixtures::rank(&policy, &gated_context, vec![gated]).is_empty());

    let mut alternative = fixtures::candidate(2, 2);
    alternative.resource = ResourceClass::DqcCtrl;
    assert_eq!(
        fixtures::rank(&policy, &gated_context, vec![gated, alternative])[0].instance,
        InstanceId(2)
    );

    let timeout_context =
        fixtures::context(&policy, 100, 0, 0).with_dqc_gate(1, DurationTick::new(100).unwrap());
    assert_eq!(
        policy.eligibility(&gated, &timeout_context),
        CandidateEligibility::Eligible
    );
}

#[test]
fn max_pressure_qec_drain_overage_applies_the_stall_weight_bonus() {
    let mut drain = fixtures::candidate(1, 2);
    drain.qec_drain_overage = 2;
    let mut ordinary = fixtures::candidate(2, 1);
    ordinary.task_device_workload = DurationTick::new(15 * SCALE).unwrap();

    let policy = fixtures::policy(PolicyKind::MaxPressure);
    let context = fixtures::context(&policy, 0, 0, 0);
    let ranked = fixtures::rank(&policy, &context, vec![ordinary, drain]);
    assert_eq!(ranked[0].instance, InstanceId(1));
}

#[test]
fn fixed_point_parameter_overrides_defaults_and_malformed_values_are_deterministic() {
    let candidate = {
        let mut candidate = fixtures::candidate(1, 1);
        candidate.feeds_qa = true;
        candidate
    };
    let other = fixtures::candidate(2, 2);
    let defaults = fixtures::policy(PolicyKind::Hoba);
    let default_context = fixtures::context(&defaults, 10 * SCALE, 0, 0);
    assert_eq!(
        fixtures::rank(&defaults, &default_context, vec![other, candidate])[0].instance,
        InstanceId(1)
    );

    let override_policy = PolicyState {
        kind: PolicyKind::Hoba,
        params: fixtures::params(&[("w_feed_qa", json!(0.5))]),
        version: 1,
    };
    let override_context = fixtures::context(&override_policy, 10 * SCALE, 0, 0);
    assert_eq!(
        fixtures::rank(&override_policy, &override_context, vec![other, candidate])[0].instance,
        InstanceId(2)
    );

    for malformed in [
        Value::String("NaN".to_string()),
        Value::String("Infinity".to_string()),
        Value::Bool(true),
        Value::Null,
    ] {
        let malformed_policy = PolicyState {
            kind: PolicyKind::Hoba,
            params: fixtures::params(&[("w_feed_qa", malformed)]),
            version: 1,
        };
        let malformed_context = fixtures::context(&malformed_policy, 10 * SCALE, 0, 0);
        assert_eq!(
            malformed_policy.rank(&candidate, &malformed_context),
            defaults.rank(&candidate, &default_context)
        );
    }
}

#[test]
fn extreme_fixed_point_parameters_saturate_without_panicking() {
    for value in [json!(1.0e300), json!(-1.0e300)] {
        let policy = PolicyState {
            kind: PolicyKind::Gmp,
            params: fixtures::params(&[("aging_weight", value)]),
            version: 1,
        };
        let mut candidate = fixtures::candidate(1, u64::MAX);
        candidate.enqueued_at = Tick::ZERO;
        let context = fixtures::context(&policy, i128::MAX, u64::MAX, u64::MAX);
        let rank = std::panic::catch_unwind(|| policy.rank(&candidate, &context))
            .expect("extreme fixed-point parameters must saturate");
        assert!(rank.primary == OrderedScore::MAX || rank.primary == OrderedScore::MIN);
    }
}

#[test]
fn backfill_is_conservative_globally_and_resource_sensitive_for_gmp() {
    fn trait_backfill(policy: &impl SchedulingPolicy, resource: ResourceClass) -> bool {
        policy.permits_backfill_for(resource)
    }

    let gmp = fixtures::policy(PolicyKind::Gmp);
    assert!(!gmp.permits_backfill());
    assert!(trait_backfill(&gmp, ResourceClass::Cpu));
    assert!(trait_backfill(&gmp, ResourceClass::Gpu));
    assert!(trait_backfill(&gmp, ResourceClass::Other));
    assert!(!trait_backfill(&gmp, ResourceClass::Qa));
    assert!(!trait_backfill(&gmp, ResourceClass::DqcCtrl));

    assert!(fixtures::policy(PolicyKind::MaxPressure).permits_backfill());
    assert!(fixtures::policy(PolicyKind::Hoba).permits_backfill());
    for kind in [
        PolicyKind::Fifo,
        PolicyKind::TimeoutBatch,
        PolicyKind::Abo,
        PolicyKind::Unknown,
    ] {
        assert!(!fixtures::policy(kind).permits_backfill());
    }
}

#[test]
fn u64_backlog_thresholds_have_platform_independent_boundary_semantics() {
    let policy = PolicyState {
        kind: PolicyKind::Hoba,
        params: fixtures::params(&[("qa_min_backlog", json!(u64::MAX))]),
        version: 1,
    };
    let mut feeder = fixtures::candidate(1, 2);
    feeder.feeds_qa = true;
    let ordinary = fixtures::candidate(2, 1);

    let under_context = fixtures::context(&policy, 0, u64::MAX - 1, 0);
    assert_eq!(
        fixtures::rank(&policy, &under_context, vec![ordinary, feeder])[0].instance,
        InstanceId(1)
    );
    let at_context = fixtures::context(&policy, 0, u64::MAX, 0);
    assert_eq!(
        fixtures::rank(&policy, &at_context, vec![ordinary, feeder])[0].instance,
        InstanceId(2)
    );
}

#[test]
fn policy_context_is_bound_to_the_signed_policy_and_mismatches_fail_closed() {
    let fifo = fixtures::policy(PolicyKind::Fifo);
    let max_pressure = fixtures::policy(PolicyKind::MaxPressure);
    let context = fixtures::context(&fifo, 0, 0, 0);
    let candidate = fixtures::candidate(1, 1);

    assert_eq!(
        max_pressure.eligibility(&candidate, &context),
        CandidateEligibility::PolicyMismatch
    );
}

#[test]
fn candidate_rank_shape_is_larger_is_better_with_reverse_total_order_keys() {
    let better = CandidateRank {
        primary: OrderedScore::from_raw(1_250_000_000_000),
        secondary: OrderedScore::from_raw(-500_000_000_000),
        queue_sequence: Reverse(SequenceId(3)),
        instance: Reverse(InstanceId(7)),
    };
    let worse = CandidateRank {
        primary: OrderedScore::from_raw(1_125_000_000_000),
        ..better
    };

    assert!(better > worse);
    assert_eq!(better.primary.raw(), 1_250_000_000_000);
    assert_eq!(better.secondary.raw(), -500_000_000_000);
}

#[test]
fn same_sequence_candidates_use_lower_instance_as_the_defensive_final_tie() {
    let policy = fixtures::policy(PolicyKind::Unknown);
    let context = fixtures::context(&policy, 0, 0, 0);
    let lower_instance = fixtures::candidate(1, u64::MAX);
    let higher_instance = fixtures::candidate(u64::MAX, u64::MAX);

    let ranked = fixtures::rank(&policy, &context, vec![higher_instance, lower_instance]);
    assert_eq!(ranked[0].instance, InstanceId(1));
}

#[test]
fn policy_serde_shape_and_signature_remain_compatible_and_complete() {
    let policy = PolicyState {
        kind: PolicyKind::Gmp,
        params: fixtures::params(&[
            ("aging_weight", json!(0.02)),
            ("gate_dqc_ctrl", json!(true)),
            ("stall_weight", json!(10.0)),
        ]),
        version: 7,
    };
    let encoded = serde_json::to_value(&policy).unwrap();

    assert_eq!(
        encoded,
        json!({
            "kind": "gmp",
            "params": {
                "aging_weight": 0.02,
                "gate_dqc_ctrl": true,
                "stall_weight": 10.0
            },
            "version": 7
        })
    );
    assert_eq!(
        serde_json::from_value::<PolicyState>(encoded).unwrap(),
        policy
    );

    for (key, value) in [
        ("aging_weight", json!(0.03)),
        ("gate_dqc_ctrl", json!(false)),
        ("gate_min_tasks", json!(3)),
        ("gate_max_wait_s", json!(0.5)),
        ("stall_weight", json!(11.0)),
    ] {
        let mut changed = policy.clone();
        changed.params.insert(key.to_string(), value);
        assert_ne!(
            policy.normalized_signature(),
            changed.normalized_signature()
        );
    }
}
