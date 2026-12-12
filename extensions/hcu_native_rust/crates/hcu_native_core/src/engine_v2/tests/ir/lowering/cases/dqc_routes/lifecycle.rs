use super::*;

#[test]
fn typed_routes_and_dqc_sources_lower_to_explicit_compact_lifecycle_templates() {
    let mut job = four_stage_job(41, 0.0);
    job.tasks[1].meta.extend(map(&[
        ("route_src", json!("CPU_0")),
        ("route_dst", json!("DQC_0")),
        ("route_mode", json!("shortest_path_latency")),
    ]));

    let lowered = lower_native_jobs(&config(), vec![job]).unwrap();
    let route = lowered.mappings.task_templates[&(JobId(41), 1)];
    let dqc = lowered.mappings.task_templates[&(JobId(41), 2)];
    assert!(matches!(
        lowered.program.template(route).unwrap(),
        NodeTemplate::Transfer(_)
    ));
    let root = lowered.mappings.job_roots[&JobId(41)];
    let NodeTemplate::Sequence(sequence) = lowered.program.template(root).unwrap() else {
        panic!("job root was not a compact sequence");
    };
    let dqc_position = sequence
        .children
        .iter()
        .position(|child| *child == dqc)
        .unwrap();
    assert!(matches!(
        lowered
            .program
            .template(sequence.children[dqc_position - 1])
            .unwrap(),
        NodeTemplate::Acquire(_)
    ));
    assert!(matches!(
        lowered
            .program
            .template(sequence.children[dqc_position + 1])
            .unwrap(),
        NodeTemplate::Release(_)
    ));
    assert_eq!(sequence.children.len(), 6);
    assert_eq!(lowered.materialized_instance_count(), 0);
}

#[test]
fn timeout_policy_lowers_controller_membership_with_exact_member_work() {
    let mut source = config();
    source.policy.name = "timeout_batch".to_string();
    source
        .policy
        .params
        .insert("dqc_max_wait_s".to_string(), json!(0.025));
    source
        .policy
        .params
        .insert("dqc_max_batch_tasks".to_string(), json!(4));

    let lowered = lower_native_jobs(&source, vec![four_stage_job(41, 0.0)]).unwrap();
    let controller = lowered.mappings.task_templates[&(JobId(41), 1)];
    let NodeTemplate::Operation(controller) = lowered.program.template(controller).unwrap() else {
        panic!("controller task was not an operation");
    };
    let batch = controller.scheduling.demands[1].batch.unwrap();
    assert_eq!(batch.work.raw(), controller.work.raw());
    assert_eq!(lowered.resources.resource_count(), 7);
}

#[test]
fn one_lane_controller_batch_uses_one_calibrated_service_and_one_trace_row() {
    let mut source = config();
    source.policy.name = "timeout_batch".to_string();
    source
        .graph
        .nodes
        .iter_mut()
        .find(|node| node.id == "DQC_CTRL_0")
        .unwrap()
        .num_devices = 1;
    source
        .policy
        .params
        .insert("dqc_max_wait_s".to_string(), json!(0.010));
    source
        .policy
        .params
        .insert("dqc_max_batch_tasks".to_string(), json!(2));
    source
        .metadata
        .insert("dqc_subjob_overhead_s".to_string(), json!(0.005));
    let controller_job = |job_id| NativeJobSpec {
        job_id,
        arrive_time_s: 0.0,
        workload: "controller-batch".to_string(),
        tasks: vec![task!(
            "DQC_CTRL_STAGE",
            "DQC_CTRL_0",
            0.100,
            0.0,
            0,
            0,
            0,
            0,
            HashMap::new()
        )],
        meta: HashMap::new(),
        quality_load_shedding: None,
    };
    let state = run_lowered(&source, vec![controller_job(1), controller_job(2)]);
    use crate::engine_v2::TraceSink;
    let rows = state.trace.retained_records();

    assert_eq!(state.accounting.batch_count()["DQC_BATCH"], 1);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].stage, "DQC_BATCH");
    assert_eq!(rows[0].service_ticks().unwrap(), 5_000_000_000);
    assert_eq!(rows[0].capacity_units, 1);
}

#[test]
fn timeout_arrival_tie_admits_arrival_before_forming_controller_batch() {
    let mut source = config();
    source.policy.name = "timeout_batch".to_string();
    source
        .graph
        .nodes
        .iter_mut()
        .find(|node| node.id == "DQC_CTRL_0")
        .unwrap()
        .num_devices = 1;
    source
        .policy
        .params
        .insert("dqc_max_wait_s".to_string(), json!(0.010));
    source
        .policy
        .params
        .insert("dqc_max_batch_tasks".to_string(), json!(4));
    source
        .metadata
        .insert("dqc_subjob_overhead_s".to_string(), json!(0.001));
    let controller_job = |job_id, arrival| NativeJobSpec {
        job_id,
        arrive_time_s: arrival,
        workload: "controller-timeout-tie".to_string(),
        tasks: vec![task!(
            "DQC_CTRL_STAGE",
            "DQC_CTRL_0",
            0.100,
            0.0,
            0,
            0,
            0,
            0,
            HashMap::new()
        )],
        meta: HashMap::new(),
        quality_load_shedding: None,
    };
    let state = run_lowered_with_roundtrips(
        &source,
        vec![controller_job(1, 0.0), controller_job(2, 0.010)],
    );

    assert_eq!(state.accounting.batch_count()["DQC_BATCH"], 1);
    assert_eq!(state.accounting.stage_count()["DQC_BATCH"], 1);
}

#[test]
fn zero_timeout_zero_work_controller_batch_completes_same_tick_once() {
    let mut source = config();
    source.policy.name = "timeout_batch".to_string();
    source
        .graph
        .nodes
        .iter_mut()
        .find(|node| node.id == "DQC_CTRL_0")
        .unwrap()
        .num_devices = 1;
    source
        .policy
        .params
        .insert("dqc_max_wait_s".to_string(), json!(0.0));
    source
        .policy
        .params
        .insert("dqc_max_batch_tasks".to_string(), json!(2));
    source
        .metadata
        .insert("dqc_subjob_overhead_s".to_string(), json!(0.0));
    let controller_job = |job_id| NativeJobSpec {
        job_id,
        arrive_time_s: 0.0,
        workload: "zero-controller-batch".to_string(),
        tasks: vec![task!(
            "DQC_CTRL_STAGE",
            "DQC_CTRL_0",
            0.0,
            0.0,
            0,
            0,
            0,
            0,
            HashMap::new()
        )],
        meta: HashMap::new(),
        quality_load_shedding: None,
    };
    let state = run_lowered(&source, vec![controller_job(1), controller_job(2)]);
    use crate::engine_v2::TraceSink;

    assert_eq!(state.now, crate::engine_v2::Tick::ZERO);
    assert_eq!(state.accounting.batch_count()["DQC_BATCH"], 1);
    assert_eq!(state.trace.retained_records().len(), 1);
    assert_eq!(
        state.trace.retained_records()[0].service_ticks().unwrap(),
        0
    );
}

#[test]
fn incompatible_controller_replica_groups_form_distinct_single_services() {
    let mut source = config();
    source.policy.name = "timeout_batch".to_string();
    source
        .graph
        .nodes
        .push(node("DQC_CTRL_1", "DQC_CTRL", 1, 8.0, 0));
    source
        .policy
        .params
        .insert("dqc_max_wait_s".to_string(), json!(0.0));
    source
        .policy
        .params
        .insert("dqc_max_batch_tasks".to_string(), json!(2));
    source
        .metadata
        .insert("dqc_subjob_overhead_s".to_string(), json!(0.001));
    let controller_job = |job_id, device: &str| NativeJobSpec {
        job_id,
        arrive_time_s: 0.0,
        workload: "controller-replica-group".to_string(),
        tasks: vec![task!(
            "DQC_CTRL_STAGE",
            device,
            0.100,
            0.0,
            0,
            0,
            0,
            0,
            map(&[("bind_exact_device", json!(true))]),
        )],
        meta: HashMap::new(),
        quality_load_shedding: None,
    };
    let state = run_lowered(
        &source,
        vec![
            controller_job(1, "DQC_CTRL_0"),
            controller_job(2, "DQC_CTRL_1"),
        ],
    );
    use crate::engine_v2::TraceSink;
    let rows = state.trace.retained_records();

    assert_eq!(state.accounting.batch_count()["DQC_BATCH"], 2);
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|record| record.stage == "DQC_BATCH"));
    assert_ne!(rows[0].resource, rows[1].resource);
}

#[test]
fn due_controller_batch_retries_when_an_ordinary_controller_service_releases_the_lane() {
    let mut source = config();
    source.policy.name = "timeout_batch".to_string();
    source
        .graph
        .nodes
        .iter_mut()
        .find(|node| node.id == "DQC_CTRL_0")
        .unwrap()
        .num_devices = 1;
    source
        .policy
        .params
        .insert("dqc_max_wait_s".to_string(), json!(0.0));
    source
        .policy
        .params
        .insert("dqc_max_batch_tasks".to_string(), json!(2));
    source
        .metadata
        .insert("dqc_subjob_overhead_s".to_string(), json!(0.001));
    let job = |job_id, stage: &str, duration| NativeJobSpec {
        job_id,
        arrive_time_s: 0.0,
        workload: "controller-lane-retry".to_string(),
        tasks: vec![task!(
            stage,
            "DQC_CTRL_0",
            duration,
            0.0,
            0,
            0,
            0,
            0,
            HashMap::new()
        )],
        meta: HashMap::new(),
        quality_load_shedding: None,
    };
    let state = run_lowered(
        &source,
        vec![
            job(1, "DQC_CTRL_READOUT", 0.010),
            job(2, "DQC_CTRL_STAGE", 0.100),
        ],
    );
    use crate::engine_v2::TraceSink;
    let batch = state
        .trace
        .retained_records()
        .iter()
        .find(|record| record.stage == "DQC_BATCH")
        .unwrap();

    assert_eq!(batch.started_at.raw(), 10_000_000_000);
    assert_eq!(batch.completed_at.raw(), 11_000_000_000);
    assert_eq!(state.accounting.batch_count()["DQC_BATCH"], 1);
}

#[test]
fn lowered_controller_batch_and_cohort_dqc_lifecycle_run_end_to_end() {
    let mut source = config();
    source.policy.name = "timeout_batch".to_string();
    source
        .policy
        .params
        .insert("dqc_max_wait_s".to_string(), json!(0.025));
    source
        .policy
        .params
        .insert("dqc_max_batch_tasks".to_string(), json!(2));
    let lowered = lower_native_jobs(
        &source,
        vec![four_stage_job(41, 0.0), four_stage_job(42, 0.0)],
    )
    .unwrap();
    let events = lowered.initial_arrival_events().unwrap();
    let next_sequence = SequenceId(u64::try_from(events.len()).unwrap());
    let mut state = SchedulerState {
        program: lowered.program,
        resources: lowered.resources,
        ..SchedulerState::default()
    };
    for event in events {
        state.events.push(event);
    }
    state.next_sequence = next_sequence;

    engine_fixtures::run_microsteps(&mut state);
    assert_eq!(state.accounting.batch_count()["DQC_BATCH"], 1);
    assert!(state.ownerships.0.is_empty());
    assert_eq!(state.running_count(), 0);
}

#[test]
fn dqc_acquire_preserves_sticky_same_base_replica_candidates() {
    let mut source = config();
    source.graph.nodes.push(node("DQC_1", "DQC", 1, 0.0, 127));
    let lowered = lower_native_jobs(&source, vec![four_stage_job(41, 0.0)]).unwrap();
    let dqc = lowered.mappings.task_templates[&(JobId(41), 2)];
    let root = lowered.mappings.job_roots[&JobId(41)];
    let NodeTemplate::Sequence(sequence) = lowered.program.template(root).unwrap() else {
        panic!("job root was not a sequence");
    };
    let position = sequence
        .children
        .iter()
        .position(|child| *child == dqc)
        .unwrap();
    assert_eq!(
        lowered
            .program
            .acquire_eligibility(sequence.children[position - 1])
            .unwrap(),
        ResourceEligibility::SameBase {
            base: "DQC".to_string(),
            candidates: vec![
                lowered.mappings.resources["DQC_0"],
                lowered.mappings.resources["DQC_1"],
            ],
            sticky: true,
        }
    );
}

#[test]
fn lowered_same_base_dqc_acquire_applies_and_runs_on_two_replicas_without_migration() {
    let mut source = protected_mode_config("monolithic_exclusive");
    source.graph.nodes.push(node("DQC_1", "DQC", 1, 0.0, 127));
    let state = run_lowered(
        &source,
        vec![
            protected_job(1, 0.0, 31, 0.001, 0.001),
            protected_job(2, 0.0, 31, 0.001, 0.001),
        ],
    );
    use crate::engine_v2::TraceSink;
    let resources = state
        .trace
        .retained_records()
        .iter()
        .filter(|record| record.stage == "DQC")
        .map(|record| record.resource)
        .collect::<std::collections::BTreeSet<_>>();

    assert_eq!(resources.len(), 2);
    assert!(state.ownerships.0.is_empty());
}

#[test]
fn partitioned_lowering_rejects_a_segment_larger_than_one_partition() {
    let mut source = config();
    source.sim.dqc_allocation_mode = "partitioned_exclusive".to_string();
    source.sim.dqc_partition_count = 2;
    source.sim.dqc_partition_qubits = 40;
    let lowered = lower_native_jobs(&source, vec![four_stage_job(41, 0.0)]).unwrap();
    assert_eq!(
        lowered
            .resources
            .capacity(lowered.mappings.resources["DQC_0"])
            .unwrap(),
        None
    );

    let mut oversized = four_stage_job(42, 0.0);
    oversized.tasks[2].qubits = 41;
    assert!(matches!(
        lower_native_jobs(&source, vec![oversized]),
        Err(EngineV2Error::ModelValidation(message)) if message.contains("partition capacity")
    ));
}

#[test]
fn exclusive_ownership_holds_through_nonzero_controller_readout() {
    let source = protected_mode_config("monolithic_exclusive");
    let state = run_lowered(
        &source,
        vec![
            protected_job(1, 0.0, 31, 0.001, 0.010),
            protected_job(2, 0.0005, 31, 0.001, 0.001),
        ],
    );

    assert_eq!(dqc_starts(&state), vec![(1, 0), (2, 11_000_000_000)]);
}

#[test]
fn cohort_ownership_blocks_mid_readout_refill_until_every_member_drains() {
    let source = protected_mode_config("monolithic_cohort");
    let state = run_lowered(
        &source,
        vec![
            protected_job(1, 0.0, 60, 0.001, 0.010),
            protected_job(2, 0.0, 60, 0.002, 0.012),
            protected_job(3, 0.0005, 60, 0.001, 0.001),
        ],
    );

    assert_eq!(
        dqc_starts(&state),
        vec![(1, 0), (2, 0), (3, 14_000_000_000)]
    );
}

#[test]
fn multiprogrammed_ownership_reuses_footprint_only_after_readout() {
    let source = protected_mode_config("monolithic_multiprogramming");
    let state = run_lowered(
        &source,
        vec![
            protected_job(1, 0.0, 70, 0.001, 0.010),
            protected_job(2, 0.0, 57, 0.002, 0.012),
            protected_job(3, 0.0005, 70, 0.001, 0.001),
        ],
    );

    assert_eq!(
        dqc_starts(&state),
        vec![(1, 0), (2, 0), (3, 11_000_000_000)]
    );
}

#[test]
fn partitioned_ownership_reuses_lane_only_after_readout() {
    let mut source = protected_mode_config("partitioned_exclusive");
    source.sim.dqc_partition_count = 2;
    source.sim.dqc_partition_qubits = 60;
    let state = run_lowered(
        &source,
        vec![
            protected_job(1, 0.0, 60, 0.001, 0.010),
            protected_job(2, 0.0, 60, 0.002, 0.012),
            protected_job(3, 0.0005, 60, 0.001, 0.001),
        ],
    );

    assert_eq!(
        dqc_starts(&state),
        vec![(1, 0), (2, 0), (3, 11_000_000_000)]
    );
}

#[test]
fn ownership_release_follows_readout_or_established_end_of_job_fallback() {
    let mut source = protected_mode_config("monolithic_exclusive");
    let lowered =
        lower_native_jobs(&source, vec![protected_job(1, 0.0, 31, 0.001, 0.010)]).unwrap();
    let root = lowered.mappings.job_roots[&JobId(1)];
    let dqc = lowered.mappings.task_templates[&(JobId(1), 0)];
    let readout = lowered.mappings.task_templates[&(JobId(1), 1)];
    let sequence_root = match lowered.program.template(root).unwrap() {
        NodeTemplate::Spawn(spawn) => spawn.child,
        NodeTemplate::Sequence(_) => root,
        _ => panic!("protected job root was not a QEC scope or sequence"),
    };
    let NodeTemplate::Sequence(sequence) = lowered.program.template(sequence_root).unwrap() else {
        panic!("protected job scope did not contain a sequence");
    };
    let qec_root = lowered.program.qec_process_for_dqc_round(dqc).unwrap().root;
    let qec_position = sequence
        .children
        .iter()
        .position(|child| *child == qec_root)
        .unwrap();
    let readout_position = sequence
        .children
        .iter()
        .position(|child| *child == readout)
        .unwrap();
    let release_position = sequence
        .children
        .iter()
        .position(|child| {
            matches!(
                lowered.program.template(*child).unwrap(),
                NodeTemplate::Release(_)
            )
        })
        .unwrap();
    assert!(qec_position < readout_position && readout_position < release_position);

    let mut no_readout = protected_job(2, 0.0, 31, 0.001, 0.010);
    no_readout.tasks.pop();
    let lowered = lower_native_jobs(&source, vec![no_readout]).unwrap();
    let root = lowered.mappings.job_roots[&JobId(2)];
    let sequence_root = match lowered.program.template(root).unwrap() {
        NodeTemplate::Spawn(spawn) => spawn.child,
        NodeTemplate::Sequence(_) => root,
        _ => panic!("missing-readout root was not a QEC scope or sequence"),
    };
    let NodeTemplate::Sequence(sequence) = lowered.program.template(sequence_root).unwrap() else {
        panic!("missing-readout QEC scope did not contain a sequence");
    };
    assert!(matches!(
        lowered
            .program
            .template(*sequence.children.last().unwrap())
            .unwrap(),
        NodeTemplate::Release(_)
    ));

    source.runtime.qec.enabled = false;
    let lowered =
        lower_native_jobs(&source, vec![protected_job(3, 0.0, 31, 0.001, 0.010)]).unwrap();
    let root = lowered.mappings.job_roots[&JobId(3)];
    let NodeTemplate::Sequence(sequence) = lowered.program.template(root).unwrap() else {
        panic!("non-QEC root was not a sequence");
    };
    assert!(matches!(
        lowered.program.template(sequence.children[2]).unwrap(),
        NodeTemplate::Release(_)
    ));
}

#[test]
fn multiple_dqc_services_share_one_protected_ownership_in_every_allocation_mode() {
    for mode in [
        "monolithic_exclusive",
        "monolithic_cohort",
        "monolithic_multiprogramming",
        "partitioned_exclusive",
    ] {
        let mut source = protected_mode_config(mode);
        if mode == "partitioned_exclusive" {
            source.sim.dqc_partition_count = 2;
            source.sim.dqc_partition_qubits = 63;
        }
        for include_readout in [true, false] {
            let state = run_lowered_with_roundtrips(
                &source,
                vec![multi_dqc_protected_job(1, include_readout)],
            );
            assert_eq!(
                dqc_starts(&state).len(),
                2,
                "mode {mode}, readout {include_readout}"
            );
            assert!(
                state.ownerships.0.is_empty(),
                "mode {mode}, readout {include_readout}"
            );
            assert_eq!(
                state.resources.allocation_count(),
                0,
                "mode {mode}, readout {include_readout}"
            );
        }
    }
}

#[test]
fn public_qec_backlog_limit_lowers_to_per_process_buffers() {
    let mut source = protected_mode_config("monolithic_cohort");
    source.runtime.qec.rounds = 7;
    source.runtime.qec.window_rounds = 5;
    source.runtime.qec.overlap_rounds = 2;
    source.runtime.qec.commit_delay_rounds = 2;
    source.runtime.qec.parallel_windows = 3;
    source.runtime.qec.backlog_limit = 4;
    source.runtime.qec.code_family = "surface_rotated".to_string();
    source.runtime.qec.code_distance = 5;
    source.runtime.qec.decode_device = "DQC_CTRL".to_string();
    source.runtime.qec.ctrl_readout_s = 0.5e-6;
    source.runtime.qec.ctrl_apply_s = 0.25e-6;
    source.runtime.qec.syndrome_bytes = 256;
    source.runtime.qec.feedback_bytes = 64;
    source.runtime.qec.decode_scale = 1.0;
    source.runtime.qec.transfer_scale = 1.0;
    source.runtime.qec.controller_scale = 1.0;
    source.runtime.qec.calibrated_decode_intercept_s = 1.0e-6;
    let lowered = lower_native_jobs(
        &source,
        vec![four_stage_job(1, 0.0), four_stage_job(2, 0.0)],
    )
    .unwrap();
    let first = lowered
        .program
        .qec_process_for_dqc_round(dqc_template(&lowered, 1))
        .unwrap();
    let second = lowered
        .program
        .qec_process_for_dqc_round(dqc_template(&lowered, 2))
        .unwrap();
    let first_syndrome = first.profile.binding.syndrome_buffer.unwrap();
    let first_feedback = first.profile.binding.feedback_buffer.unwrap();
    let second_syndrome = second.profile.binding.syndrome_buffer.unwrap();
    let second_feedback = second.profile.binding.feedback_buffer.unwrap();

    assert_eq!(first_syndrome.capacity_tokens, 5);
    assert_eq!(first_feedback.capacity_tokens, 5);
    assert_eq!(second_syndrome.capacity_tokens, 5);
    assert_eq!(second_feedback.capacity_tokens, 5);
    assert_ne!(first_syndrome.resource, second_syndrome.resource);
    assert_ne!(first_feedback.resource, second_feedback.resource);
    for resource in [
        first_syndrome.resource,
        first_feedback.resource,
        second_syndrome.resource,
        second_feedback.resource,
    ] {
        assert!(lowered.resources.contains(resource));
    }
}

#[test]
fn distinct_protected_segments_acquire_independently_and_every_step_round_trips() {
    let source = protected_mode_config("monolithic_exclusive");
    let mut job = multi_dqc_protected_job(1, true);
    job.tasks.extend([
        task!("DQC", "DQC_0", 0.001, 0.0, 31, 0, 0, 0, HashMap::new()),
        task!(
            "DQC_CTRL_READOUT",
            "DQC_CTRL_0",
            0.001,
            0.0,
            0,
            0,
            0,
            0,
            HashMap::new(),
        ),
    ]);
    let lowered = lower_native_jobs(&source, vec![job]).unwrap();
    let first = lowered.mappings.task_templates[&(JobId(1), 0)];
    let second = lowered.mappings.task_templates[&(JobId(1), 2)];
    let third = lowered.mappings.task_templates[&(JobId(1), 4)];
    let first_lifecycle = lowered.program.dqc_lifecycle(first).unwrap();
    assert_eq!(first_lifecycle.services, vec![first, second]);
    assert_eq!(
        lowered.program.dqc_lifecycle(second).unwrap(),
        first_lifecycle
    );
    assert_ne!(
        lowered.program.dqc_lifecycle(third).unwrap().acquire,
        first_lifecycle.acquire
    );

    let mut state = SchedulerState {
        program: lowered.program,
        resources: lowered.resources,
        ..SchedulerState::default()
    };
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(JobId(1)),
    ));
    state.next_sequence = SequenceId(1);
    while crate::engine_v2::Kernel::peek_next_boundary(&state).is_some() {
        let before = state.normalized_signature();
        let delta = crate::engine_v2::Kernel::step(&mut state).unwrap();
        let after = state.normalized_signature();
        state.revert_delta(&delta).unwrap();
        assert_eq!(state.normalized_signature(), before);
        state.apply_delta(&delta).unwrap();
        assert_eq!(state.normalized_signature(), after);
    }
    assert_eq!(dqc_starts(&state).len(), 3);
    assert!(state.ownerships.0.is_empty());
    assert_eq!(state.resources.allocation_count(), 0);
}

#[test]
fn repeated_same_job_dqc_reservation_is_idempotent_across_footprint_changes() {
    let source = protected_mode_config("monolithic_multiprogramming");
    let mut job = multi_dqc_protected_job(1, true);
    job.tasks[2].qubits = 63;

    let state = run_lowered(&source, vec![job]);
    assert_eq!(dqc_starts(&state).len(), 2);
    use crate::engine_v2::TraceSink;
    let capacities = state
        .trace
        .retained_records()
        .iter()
        .filter(|record| record.stage == "DQC")
        .map(|record| record.capacity_units)
        .collect::<Vec<_>>();
    assert_eq!(capacities, vec![31, 63]);
    assert_eq!(
        state.accounting.resource_busy_capacity_ticks(
            state
                .trace
                .retained_records()
                .iter()
                .find(|record| record.stage == "DQC")
                .unwrap()
                .resource
        ),
        94_000_000_000
    );
    assert!(state.ownerships.0.is_empty());
    assert_eq!(state.resources.allocation_count(), 0);
}
