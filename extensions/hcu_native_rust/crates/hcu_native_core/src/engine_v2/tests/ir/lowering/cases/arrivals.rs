use super::fixtures::*;
use super::*;

#[test]
fn arrivals_and_generated_ids_are_input_order_independent() {
    let jobs = vec![
        four_stage_job(9, 2.0e-6),
        four_stage_job(3, 2.0e-6),
        four_stage_job(7, 1.0e-6),
    ];
    let mut reversed = jobs.clone();
    reversed.reverse();

    let forward = lower_native_jobs(&config(), jobs).unwrap();
    let backward = lower_native_jobs(&config(), reversed).unwrap();

    assert_eq!(
        forward
            .arrivals
            .iter()
            .map(|arrival| (arrival.at.raw(), arrival.job.0))
            .collect::<Vec<_>>(),
        vec![(1_000_000, 7), (2_000_000, 3), (2_000_000, 9)]
    );
    assert_eq!(forward.mappings, backward.mappings);
    assert_eq!(forward.arrival_authority, ArrivalAuthority::Static);
    assert_eq!(
        forward.initial_arrival_events().unwrap(),
        backward.initial_arrival_events().unwrap()
    );
    assert_eq!(
        forward.normalized_signature().unwrap(),
        backward.normalized_signature().unwrap()
    );
}

#[test]
fn keyed_poisson_arrivals_are_stable_authenticated_and_input_order_independent() {
    let mut source = config();
    source.runtime.arrival.mode = "poisson".to_string();
    source.runtime.arrival.seed_authority = Some(42);
    source.runtime.arrival.stream = 17;
    source.runtime.arrival.job_count_bound = 3;
    source.runtime.arrival.horizon_s = 10.0;
    source.runtime.arrival.rate_per_s = 4.0;
    let jobs = vec![
        four_stage_job(9, 99.0),
        four_stage_job(3, 88.0),
        four_stage_job(7, 77.0),
    ];
    let mut reversed = jobs.clone();
    reversed.reverse();

    let forward = lower_native_jobs(&source, jobs).unwrap();
    let backward = lower_native_jobs(&source, reversed).unwrap();

    let ArrivalAuthority::KeyedProcessV1(authority) = &forward.arrival_authority else {
        panic!("expected keyed arrival authority")
    };
    assert_eq!(authority.seed_authority, 42);
    assert_eq!(authority.stream, 17);
    assert_eq!(authority.job_count_bound, 3);
    assert_eq!(authority.horizon, Tick::from_seconds(10.0).unwrap());
    assert!(matches!(authority.process, ArrivalProcessV1::Poisson(_)));
    assert_eq!(
        forward
            .arrivals
            .iter()
            .map(|arrival| (arrival.at.raw(), arrival.job.0))
            .collect::<Vec<_>>(),
        vec![
            (160_043_714_520, 3),
            (163_545_528_630, 7),
            (216_871_769_539, 9),
        ]
    );
    assert_eq!(forward.arrivals, backward.arrivals);
    assert_eq!(
        forward.normalized_signature().unwrap(),
        backward.normalized_signature().unwrap()
    );
    let mut forged = forward.clone();
    forged.arrivals[0].at = Tick::new(forged.arrivals[0].at.raw() + 1).unwrap();
    assert!(forged.validate().is_err());
    assert!(forged.normalized_signature().is_err());

    let mut wrong_mode = forward.clone();
    wrong_mode.arrival_authority = ArrivalAuthority::Static;
    assert!(wrong_mode.validate().is_err());

    let mut alternate_source = source.clone();
    alternate_source.runtime.arrival.seed_authority = Some(43);
    let alternate = lower_native_jobs(
        &alternate_source,
        vec![
            four_stage_job(9, 99.0),
            four_stage_job(3, 88.0),
            four_stage_job(7, 77.0),
        ],
    )
    .unwrap();
    let mut coordinated = forward;
    coordinated.arrival_authority = alternate.arrival_authority;
    coordinated.arrivals = alternate.arrivals;
    for (job, alternate_job) in &alternate.source_catalog.jobs {
        coordinated
            .source_catalog
            .jobs
            .get_mut(job)
            .unwrap()
            .arrival = alternate_job.arrival;
    }
    assert!(coordinated.validate().is_err());
}

#[test]
fn keyed_poisson_fails_closed_on_invalid_rate_bound_horizon_and_tick_overflow() {
    let jobs = vec![
        four_stage_job(1, 0.0),
        four_stage_job(2, 0.0),
        four_stage_job(3, 0.0),
    ];

    let mut zero_rate = config();
    zero_rate.runtime.arrival.mode = "poisson".to_string();
    zero_rate.runtime.arrival.horizon_s = 10.0;
    zero_rate.runtime.arrival.rate_per_s = 0.0;
    assert!(lower_native_jobs(&zero_rate, jobs.clone()).is_err());

    let mut invalid_rate = zero_rate.clone();
    invalid_rate.runtime.arrival.rate_per_s = f64::NAN;
    assert!(lower_native_jobs(&invalid_rate, jobs.clone()).is_err());

    let mut short_bound = zero_rate.clone();
    short_bound.runtime.arrival.rate_per_s = 4.0;
    short_bound.runtime.arrival.job_count_bound = 2;
    assert!(lower_native_jobs(&short_bound, jobs.clone()).is_err());

    let mut exhausted = short_bound.clone();
    exhausted.runtime.arrival.job_count_bound = 3;
    exhausted.runtime.arrival.horizon_s = 1.0e-12;
    assert!(lower_native_jobs(&exhausted, jobs.clone()).is_err());

    let mut no_horizon = exhausted.clone();
    no_horizon.runtime.arrival.horizon_s = 0.0;
    no_horizon.sim.horizon_s = 0.0;
    assert!(lower_native_jobs(&no_horizon, jobs.clone()).is_err());

    let mut overflow = exhausted;
    overflow.runtime.arrival.horizon_s = f64::MAX;
    overflow.runtime.arrival.rate_per_s = f64::MIN_POSITIVE;
    assert!(lower_native_jobs(&overflow, jobs).is_err());
}

#[test]
fn keyed_mmpp2_arrivals_are_stable_and_input_order_independent() {
    let mut source = config();
    source.runtime.arrival.mode = "mmpp2".to_string();
    source.runtime.arrival.seed_authority = Some(42);
    source.runtime.arrival.stream = 17;
    source.runtime.arrival.job_count_bound = 4;
    source.runtime.arrival.horizon_s = 10.0;
    source.runtime.arrival.mmpp_lambda0 = 4.0;
    source.runtime.arrival.mmpp_lambda1 = 8.0;
    source.runtime.arrival.mmpp_q01 = 20.0;
    source.runtime.arrival.mmpp_q10 = 30.0;
    let jobs = vec![
        four_stage_job(9, 99.0),
        four_stage_job(3, 88.0),
        four_stage_job(7, 77.0),
        four_stage_job(5, 66.0),
    ];
    let mut reversed = jobs.clone();
    reversed.reverse();

    let forward = lower_native_jobs(&source, jobs).unwrap();
    let backward = lower_native_jobs(&source, reversed).unwrap();

    let ArrivalAuthority::KeyedProcessV1(authority) = &forward.arrival_authority else {
        panic!("expected keyed arrival authority")
    };
    assert!(matches!(authority.process, ArrivalProcessV1::Mmpp2(_)));
    assert_eq!(
        forward
            .arrivals
            .iter()
            .map(|arrival| (arrival.at.raw(), arrival.job.0))
            .collect::<Vec<_>>(),
        vec![
            (57_913_403_257, 3),
            (218_188_126_472, 5),
            (278_738_102_195, 7),
            (289_960_410_400, 9),
        ]
    );
    assert_eq!(forward.arrivals, backward.arrivals);
    assert_eq!(
        forward.normalized_signature().unwrap(),
        backward.normalized_signature().unwrap()
    );

    let mut forged = forward;
    let ArrivalAuthority::KeyedProcessV1(authority) = &mut forged.arrival_authority else {
        unreachable!()
    };
    let ArrivalProcessV1::Mmpp2(params) = &mut authority.process else {
        unreachable!()
    };
    params.lambda1_per_s = SourceF64::positive(9.0, "forged MMPP rate").unwrap();
    assert!(forged.validate().is_err());
    assert!(forged.normalized_signature().is_err());
}

#[test]
fn keyed_mmpp2_fails_closed_on_invalid_rates_and_exhaustion() {
    let jobs = vec![four_stage_job(1, 0.0), four_stage_job(2, 0.0)];
    let mut source = config();
    source.runtime.arrival.mode = "mmpp2".to_string();
    source.runtime.arrival.horizon_s = 10.0;
    source.runtime.arrival.mmpp_lambda0 = 1.0;
    source.runtime.arrival.mmpp_lambda1 = 2.0;
    source.runtime.arrival.mmpp_q01 = 3.0;
    source.runtime.arrival.mmpp_q10 = 4.0;

    let mut negative_lambda = source.clone();
    negative_lambda.runtime.arrival.mmpp_lambda0 = -1.0;
    assert!(lower_native_jobs(&negative_lambda, jobs.clone()).is_err());

    let mut invalid_switch = source.clone();
    invalid_switch.runtime.arrival.mmpp_q10 = 0.0;
    assert!(lower_native_jobs(&invalid_switch, jobs.clone()).is_err());

    let mut nan_switch = source.clone();
    nan_switch.runtime.arrival.mmpp_q01 = f64::NAN;
    assert!(lower_native_jobs(&nan_switch, jobs.clone()).is_err());

    let mut exhausted = source;
    exhausted.runtime.arrival.mmpp_lambda0 = 0.0;
    exhausted.runtime.arrival.mmpp_lambda1 = 0.0;
    exhausted.runtime.arrival.horizon_s = 1.0;
    assert!(lower_native_jobs(&exhausted, jobs.clone()).is_err());

    let mut strict_horizon = exhausted;
    strict_horizon.runtime.arrival.mmpp_lambda0 = 4.0;
    strict_horizon.runtime.arrival.mmpp_lambda1 = 8.0;
    strict_horizon.runtime.arrival.mmpp_q01 = 20.0;
    strict_horizon.runtime.arrival.mmpp_q10 = 30.0;
    strict_horizon.runtime.arrival.seed_authority = Some(42);
    strict_horizon.runtime.arrival.stream = 17;
    strict_horizon.runtime.arrival.horizon_s = 57_913_403_257_f64 / 1.0e12;
    assert!(lower_native_jobs(&strict_horizon, vec![jobs[0].clone()]).is_err());
}

#[test]
fn legacy_arrival_replay_is_authenticated_and_input_order_independent() {
    let mut source = config();
    source.runtime.arrival.mode = "legacy_replay_v1".to_string();
    source.runtime.arrival.horizon_s = 10.0;
    source.runtime.arrival.job_count_bound = 3;
    source.runtime.arrival.legacy_replay = vec![
        NativeArrivalReplayEntry {
            job_id: 9,
            arrival_tick: "300000000000".to_string(),
        },
        NativeArrivalReplayEntry {
            job_id: 3,
            arrival_tick: "100000000000".to_string(),
        },
        NativeArrivalReplayEntry {
            job_id: 7,
            arrival_tick: "200000000000".to_string(),
        },
    ];
    let jobs = vec![
        four_stage_job(9, 99.0),
        four_stage_job(3, 88.0),
        four_stage_job(7, 77.0),
    ];
    let mut reversed = jobs.clone();
    reversed.reverse();
    let mut reordered_source = source.clone();
    reordered_source.runtime.arrival.legacy_replay.reverse();
    let mut equivalent_source = reordered_source.clone();
    equivalent_source.runtime.arrival.mode = "  LEGACY_REPLAY  ".to_string();
    for entry in &mut equivalent_source.runtime.arrival.legacy_replay {
        entry.arrival_tick = format!("000{}", entry.arrival_tick);
    }

    let forward = lower_native_jobs(&source, jobs).unwrap();
    let backward = lower_native_jobs(&source, reversed).unwrap();
    let reordered = lower_native_jobs(
        &reordered_source,
        vec![
            four_stage_job(3, 1.0),
            four_stage_job(7, 2.0),
            four_stage_job(9, 3.0),
        ],
    )
    .unwrap();
    let equivalent = lower_native_jobs(
        &equivalent_source,
        vec![
            four_stage_job(7, 4.0),
            four_stage_job(9, 5.0),
            four_stage_job(3, 6.0),
        ],
    )
    .unwrap();

    assert!(matches!(
        forward.arrival_authority,
        ArrivalAuthority::LegacyReplayV1(_)
    ));
    assert_eq!(
        forward
            .arrivals
            .iter()
            .map(|arrival| (arrival.at.raw(), arrival.job.0))
            .collect::<Vec<_>>(),
        vec![
            (100_000_000_000, 3),
            (200_000_000_000, 7),
            (300_000_000_000, 9)
        ]
    );
    assert_eq!(forward.arrivals, backward.arrivals);
    assert_eq!(
        forward.normalized_signature().unwrap(),
        backward.normalized_signature().unwrap()
    );
    assert_eq!(
        forward.normalized_signature().unwrap(),
        reordered.normalized_signature().unwrap()
    );
    assert_eq!(
        forward.normalized_signature().unwrap(),
        equivalent.normalized_signature().unwrap()
    );

    let mut noncanonical_runtime = forward.clone();
    noncanonical_runtime.profile_catalog.runtime["arrival"]["mode"] = json!("legacy_replay");
    assert!(noncanonical_runtime.validate().is_err());
    assert!(noncanonical_runtime.normalized_signature().is_err());

    let mut forged = forward;
    let ArrivalAuthority::LegacyReplayV1(authority) = &mut forged.arrival_authority else {
        unreachable!()
    };
    authority.arrivals[0].at = Tick::new(123).unwrap();
    assert!(forged.validate().is_err());
    assert!(forged.normalized_signature().is_err());
}

#[test]
fn legacy_arrival_replay_rejects_incomplete_duplicate_and_unbounded_transcripts() {
    let jobs = vec![four_stage_job(1, 0.0), four_stage_job(2, 0.0)];
    let mut source = config();
    source.runtime.arrival.mode = "legacy_replay_v1".to_string();
    source.runtime.arrival.horizon_s = 1.0;
    source.runtime.arrival.job_count_bound = 2;
    source.runtime.arrival.legacy_replay = vec![
        NativeArrivalReplayEntry {
            job_id: 1,
            arrival_tick: "100000000000".to_string(),
        },
        NativeArrivalReplayEntry {
            job_id: 2,
            arrival_tick: "200000000000".to_string(),
        },
    ];
    assert!(lower_native_jobs(&source, jobs.clone()).is_ok());

    let mut missing = source.clone();
    missing.runtime.arrival.legacy_replay.pop();
    assert!(lower_native_jobs(&missing, jobs.clone()).is_err());

    let mut duplicate = source.clone();
    duplicate.runtime.arrival.legacy_replay[1].job_id = 1;
    assert!(lower_native_jobs(&duplicate, jobs.clone()).is_err());

    let mut unknown = source.clone();
    unknown.runtime.arrival.legacy_replay[1].job_id = 3;
    assert!(lower_native_jobs(&unknown, jobs.clone()).is_err());

    let mut short_bound = source.clone();
    short_bound.runtime.arrival.job_count_bound = 1;
    assert!(lower_native_jobs(&short_bound, jobs.clone()).is_err());

    let mut at_horizon = source.clone();
    at_horizon.runtime.arrival.legacy_replay[1].arrival_tick = "1000000000000".to_string();
    assert!(lower_native_jobs(&at_horizon, jobs.clone()).is_err());

    let mut overflow = source;
    overflow.runtime.arrival.legacy_replay[1].arrival_tick =
        "170141183460469231731687303715884105728".to_string();
    assert!(lower_native_jobs(&overflow, jobs).is_err());
}
