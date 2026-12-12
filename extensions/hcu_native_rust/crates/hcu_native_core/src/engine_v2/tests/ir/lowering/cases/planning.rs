use super::fixtures::*;
use super::*;

#[test]
fn planning_manifest_rederives_ffd_and_orders_same_tick_materialization() {
    let jobs = vec![
        planning_job(1, 0.0, 2, 1, 150_000.0),
        planning_job(2, 0.0, 1, 1, 100_000.0),
        planning_job(3, 0.0, 3, 1, 70_000.0),
    ];
    let mut reversed = jobs.clone();
    reversed.reverse();

    let forward = lower_native_jobs(&planning_config(), jobs).unwrap();
    let backward = lower_native_jobs(&planning_config(), reversed).unwrap();
    assert!(forward.planning_authority.is_enabled());
    assert_eq!(
        forward.planning_authority.batches(),
        &[vec![JobId(1), JobId(2)], vec![JobId(3)]]
    );
    assert_eq!(forward.planning_authority.batch_order(), &[1, 0]);
    assert_eq!(
        forward
            .initial_arrival_events()
            .unwrap()
            .into_iter()
            .map(|event| event.payload)
            .collect::<Vec<_>>(),
        vec![
            EventPayload::Arrive(JobId(3)),
            EventPayload::Arrive(JobId(1)),
            EventPayload::Arrive(JobId(2)),
        ]
    );
    assert_eq!(
        forward.normalized_signature().unwrap(),
        backward.normalized_signature().unwrap()
    );
}

#[test]
fn planning_batch_order_ties_use_canonical_membership() {
    let jobs = vec![
        planning_job(9, 0.0, 1, 1, 250_000.0),
        planning_job(2, 0.0, 1, 1, 125_000.0),
        planning_job(1, 0.0, 1, 1, 125_000.0),
    ];

    let lowered = lower_native_jobs(&tied_planning_config(), jobs).unwrap();

    assert_eq!(
        lowered.planning_authority.batches(),
        &[vec![JobId(9)], vec![JobId(1), JobId(2)]]
    );
    assert_eq!(lowered.planning_authority.batch_order(), &[1, 0]);
    assert_eq!(
        lowered
            .initial_arrival_events()
            .unwrap()
            .into_iter()
            .map(|event| event.payload)
            .collect::<Vec<_>>(),
        vec![
            EventPayload::Arrive(JobId(1)),
            EventPayload::Arrive(JobId(2)),
            EventPayload::Arrive(JobId(9)),
        ]
    );
}

#[test]
fn planning_manifest_is_required_for_enabled_transport() {
    let jobs = || {
        vec![
            planning_job(1, 0.0, 2, 1, 150_000.0),
            planning_job(2, 0.0, 1, 1, 100_000.0),
            planning_job(3, 0.0, 3, 1, 70_000.0),
        ]
    };
    let mut omitted_source = serde_json::to_value(planning_config()).unwrap();
    omitted_source["runtime"]["planning"]
        .as_object_mut()
        .unwrap()
        .remove("manifest");
    let omitted_config = serde_json::from_value(omitted_source).unwrap();
    let omitted = lower_native_jobs(&omitted_config, jobs()).unwrap_err();

    let mut null_source = serde_json::to_value(planning_config()).unwrap();
    null_source["runtime"]["planning"]["manifest"] = Value::Null;
    let null_config = serde_json::from_value(null_source).unwrap();
    let null = lower_native_jobs(&null_config, jobs()).unwrap_err();

    assert!(omitted
        .to_string()
        .contains("enabled planning requires a signed planning manifest"));
    assert!(null
        .to_string()
        .contains("enabled planning requires a signed planning manifest"));
}

#[test]
fn planning_derives_batches_once_and_reuses_authenticated_authority() {
    let jobs = vec![
        planning_job(1, 0.0, 2, 1, 150_000.0),
        planning_job(2, 0.0, 1, 1, 100_000.0),
        planning_job(3, 0.0, 3, 1, 70_000.0),
    ];
    PlanningAuthority::testing_reset_derivation_counts();

    let lowered = lower_native_jobs(&planning_config(), jobs).unwrap();
    assert_eq!(PlanningAuthority::testing_derivation_counts(), (1, 1));

    lowered.validate().unwrap();
    lowered.normalized_signature().unwrap();
    lowered.initial_arrival_events().unwrap();
    assert_eq!(PlanningAuthority::testing_derivation_counts(), (1, 1));
}

#[test]
fn planning_rejects_negative_zero_even_when_source_and_manifest_match() {
    let negative_zero = "8000000000000000";
    let mut config_source = serde_json::to_value(planning_config()).unwrap();
    config_source["runtime"]["planning"]["manifest"]["job_facts"][0]
        ["per_circuit_overhead_us_f64_bits"] = json!(negative_zero);
    let config = serde_json::from_value(config_source).unwrap();
    let mut jobs = vec![
        planning_job(1, 0.0, 2, 1, 150_000.0),
        planning_job(2, 0.0, 1, 1, 100_000.0),
        planning_job(3, 0.0, 3, 1, 70_000.0),
    ];
    jobs[0].meta.insert(
        "planning_per_circuit_overhead_us_f64_bits".to_string(),
        json!(negative_zero),
    );

    let error = lower_native_jobs(&config, jobs).unwrap_err();
    assert!(error
        .to_string()
        .contains("must encode zero as positive zero"));
}

#[test]
fn planned_program_state_conversion_is_atomic_and_authority_bound() {
    let jobs = || {
        vec![
            planning_job(1, 0.0, 2, 1, 150_000.0),
            planning_job(2, 0.0, 1, 1, 100_000.0),
            planning_job(3, 0.0, 3, 1, 70_000.0),
        ]
    };
    let lowered = lower_native_jobs(&planning_config(), jobs()).unwrap();
    let expected_events = lowered.initial_arrival_events().unwrap();
    let expected_program = lowered.program.clone();
    let expected_resources = lowered.resources.clone();
    let expected_authority = lowered.planning_authority.clone();

    let state = lowered.into_scheduler_state(91).unwrap();
    assert_eq!(state.program, expected_program);
    assert_eq!(state.resources, expected_resources);
    assert_eq!(state.planning_authority(), &expected_authority);
    assert_eq!(
        state.events.iter().cloned().collect::<Vec<_>>(),
        expected_events
    );
    assert_eq!(state.next_sequence, SequenceId(3));
    assert_eq!(state.random_seed_authority, 91);

    let lowered = lower_native_jobs(&planning_config(), jobs()).unwrap();
    let mut dropped = lowered.into_scheduler_state(91).unwrap();
    dropped.planning_authority = PlanningAuthority::Disabled;
    let before = dropped.normalized_signature();
    assert!(crate::engine_v2::Kernel::step(&mut dropped).is_err());
    assert_eq!(dropped.normalized_signature(), before);

    let lowered = lower_native_jobs(&planning_config(), jobs()).unwrap();
    let mut swapped = lowered.into_scheduler_state(91).unwrap();
    let other = lower_native_jobs(
        &tied_planning_config(),
        vec![
            planning_job(1, 0.0, 1, 1, 125_000.0),
            planning_job(2, 0.0, 1, 1, 125_000.0),
            planning_job(9, 0.0, 1, 1, 250_000.0),
        ],
    )
    .unwrap();
    swapped.planning_authority = other.planning_authority;
    let before = swapped.normalized_signature();
    assert!(crate::engine_v2::Kernel::step(&mut swapped).is_err());
    assert_eq!(swapped.normalized_signature(), before);
}

#[test]
fn planning_manifest_rejects_missing_duplicate_and_forged_derived_facts() {
    let jobs = || {
        vec![
            planning_job(1, 0.0, 2, 1, 150_000.0),
            planning_job(2, 0.0, 1, 1, 100_000.0),
            planning_job(3, 0.0, 3, 1, 70_000.0),
        ]
    };

    let mut missing = serde_json::to_value(planning_config()).unwrap();
    missing["runtime"]["planning"]["manifest"]["source_job_ids"] = json!([1, 2]);
    let missing = serde_json::from_value(missing).unwrap();
    assert!(lower_native_jobs(&missing, jobs()).is_err());

    let mut duplicate = serde_json::to_value(planning_config()).unwrap();
    duplicate["runtime"]["planning"]["manifest"]["batches"] = json!([[1, 2], [2, 3]]);
    let duplicate = serde_json::from_value(duplicate).unwrap();
    assert!(lower_native_jobs(&duplicate, jobs()).is_err());

    let mut forged = serde_json::to_value(planning_config()).unwrap();
    forged["runtime"]["planning"]["manifest"]["job_facts"][0]["predicted_work_s_f64_bits"] =
        json!(planning_bits(0.4));
    let forged = serde_json::from_value(forged).unwrap();
    assert!(lower_native_jobs(&forged, jobs()).is_err());
}

#[test]
fn planning_disabled_is_a_noop_and_planned_arrival_is_reversible() {
    let jobs = vec![
        planning_job(1, 0.0, 2, 1, 150_000.0),
        planning_job(2, 0.0, 1, 1, 100_000.0),
        planning_job(3, 0.0, 3, 1, 70_000.0),
    ];
    let disabled = lower_native_jobs(&config(), jobs.clone()).unwrap();
    assert!(!disabled.planning_authority.is_enabled());
    assert_eq!(
        disabled
            .initial_arrival_events()
            .unwrap()
            .into_iter()
            .map(|event| event.payload)
            .collect::<Vec<_>>(),
        vec![
            EventPayload::Arrive(JobId(1)),
            EventPayload::Arrive(JobId(2)),
            EventPayload::Arrive(JobId(3)),
        ]
    );

    let lowered = lower_native_jobs(&planning_config(), jobs).unwrap();
    let mut events = lowered.initial_arrival_events().unwrap();
    let first = events.remove(0);
    let mut state = SchedulerState {
        program: lowered.program,
        planning_authority: lowered.planning_authority,
        resources: lowered.resources,
        ..SchedulerState::default()
    };
    state.events.push(first);
    state.next_sequence = SequenceId(1);
    let before = state.normalized_signature();
    let delta = crate::engine_v2::Kernel::step(&mut state).unwrap();
    let after = state.normalized_signature();
    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
}
