use super::*;

pub(in super::super) fn protected_job(
    job_id: i64,
    arrival_s: f64,
    qubits: i64,
    dqc_s: f64,
    readout_s: f64,
) -> NativeJobSpec {
    NativeJobSpec {
        job_id,
        arrive_time_s: arrival_s,
        workload: "protected-dqc".to_string(),
        tasks: vec![
            task!("DQC", "DQC_0", dqc_s, 0.0, qubits, 0, 0, 0, HashMap::new(),),
            task!(
                "DQC_CTRL_READOUT",
                "DQC_CTRL_0",
                readout_s,
                0.0,
                0,
                0,
                0,
                0,
                HashMap::new(),
            ),
        ],
        meta: HashMap::new(),
        quality_load_shedding: None,
    }
}

pub(in super::super) fn multi_dqc_protected_job(
    job_id: i64,
    include_readout: bool,
) -> NativeJobSpec {
    let mut tasks = vec![
        task!("DQC", "DQC_0", 0.001, 0.0, 31, 0, 0, 0, HashMap::new()),
        task!(
            "QEC_DECODE",
            "CPU_0",
            0.001,
            0.0,
            0,
            0,
            0,
            0,
            HashMap::new(),
        ),
        task!("DQC", "DQC_0", 0.001, 0.0, 31, 0, 0, 0, HashMap::new()),
    ];
    if include_readout {
        tasks.push(task!(
            "DQC_CTRL_READOUT",
            "DQC_CTRL_0",
            0.001,
            0.0,
            0,
            0,
            0,
            0,
            HashMap::new(),
        ));
    }
    NativeJobSpec {
        job_id,
        arrive_time_s: 0.0,
        workload: "multi-dqc-protected".to_string(),
        tasks,
        meta: HashMap::new(),
        quality_load_shedding: None,
    }
}

pub(in super::super) fn run_lowered(
    config: &NativeConfig,
    jobs: Vec<NativeJobSpec>,
) -> SchedulerState {
    let lowered = lower_native_jobs(config, jobs).unwrap();
    let mut state = lowered.into_scheduler_state(config.sim.seed).unwrap();
    engine_fixtures::run_microsteps(&mut state);
    state
}

pub(in super::super) fn run_lowered_with_roundtrips(
    config: &NativeConfig,
    jobs: Vec<NativeJobSpec>,
) -> SchedulerState {
    run_lowered_with_roundtrips_and_ownerships(config, jobs).0
}

pub(in super::super) fn run_lowered_with_roundtrips_and_ownerships(
    config: &NativeConfig,
    jobs: Vec<NativeJobSpec>,
) -> (
    SchedulerState,
    Vec<(ResourceId, Option<crate::engine_v2::LaneId>, CapacityVector)>,
) {
    let lowered = lower_native_jobs(config, jobs).unwrap();
    let mut state = lowered.into_scheduler_state(config.sim.seed).unwrap();
    let mut ownerships = Vec::new();
    while crate::engine_v2::Kernel::peek_next_boundary(&state).is_some() {
        let before = state.normalized_signature();
        let delta = crate::engine_v2::Kernel::step(&mut state).unwrap();
        let after = state.normalized_signature();
        state.revert_delta(&delta).unwrap();
        assert_eq!(state.normalized_signature(), before);
        if delta.queue_sequence.is_some() {
            let mut malformed = delta.clone();
            malformed.queue_sequence = None;
            assert!(state.apply_delta(&malformed).is_err());
            assert_eq!(state.normalized_signature(), before);
        }
        state.apply_delta(&delta).unwrap();
        assert_eq!(state.normalized_signature(), after);
        if delta.queue_sequence.is_some() {
            let mut malformed = delta.clone();
            malformed.queue_sequence = None;
            assert!(state.revert_delta(&malformed).is_err());
            assert_eq!(state.normalized_signature(), after);
        }
        for record in state.ownerships.0.values() {
            for allocation in record
                .allocations
                .iter()
                .filter(|allocation| allocation.resource == record.key.device)
            {
                ownerships.push((allocation.resource, allocation.lane, allocation.capacity));
            }
        }
    }
    (state, ownerships)
}

pub(in super::super) fn generated_case_seed(seed: &mut u64) -> u64 {
    *seed = seed
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    *seed
}

pub(in super::super) fn summary_metadata(
    lowered: &LoweredProgram,
) -> BTreeMap<ResourceId, ResourceSummaryMetadata> {
    let mut metadata = lowered
        .profile_catalog
        .devices
        .values()
        .map(|profile| {
            (
                profile.resource,
                ResourceSummaryMetadata::new(
                    profile.source_id.clone(),
                    profile.base.clone(),
                    u128::from(profile.lane_capacity),
                )
                .unwrap(),
            )
        })
        .collect::<BTreeMap<_, _>>();
    for resource in lowered.resources.resource_ids() {
        metadata.entry(resource).or_insert_with(|| {
            let name = format!("SYNTHETIC_{}", resource.0);
            ResourceSummaryMetadata::new(name.clone(), name, 1).unwrap()
        });
    }
    metadata
}

pub(in super::super) fn semantic_public_summary(
    state: &SchedulerState,
    resources: &BTreeMap<ResourceId, ResourceSummaryMetadata>,
    jobs: usize,
) -> Value {
    let summary = build_native_summary(
        state,
        resources,
        NativeSchedulerDiagnostics::default(),
        NativeSummary {
            schema_version: 7,
            jobs_submitted: jobs,
            jobs_completed: jobs,
            ..NativeSummary::default()
        },
    )
    .unwrap();
    let mut value = serde_json::to_value(summary).unwrap();
    let object = value.as_object_mut().unwrap();
    // Representation and engine diagnostics may differ while their expanded
    // logical trace and canonical accounting remain identical.
    object.remove("reservation_trace");
    object.remove("reservation_trace_metadata");
    object.remove("scheduler_diagnostics");
    value
}

pub(in super::super) fn assert_generated_lowered_case(
    case: &str,
    config: &NativeConfig,
    jobs: Vec<NativeJobSpec>,
) {
    let scalar = run_lowered(config, jobs.clone());
    let replayed = run_lowered_with_roundtrips(config, jobs.clone());
    let lowered = lower_native_jobs(config, jobs).unwrap();
    let resources = summary_metadata(&lowered);
    let jobs = lowered.program.job_count();
    assert_eq!(
        semantic_public_summary(&replayed, &resources, jobs),
        semantic_public_summary(&scalar, &resources, jobs),
        "{case}: semantic public summary"
    );
}

pub(in super::super) fn dqc_starts(state: &SchedulerState) -> Vec<(i64, i128)> {
    use crate::engine_v2::TraceSink;

    let mut starts = state
        .trace
        .retained_records()
        .iter()
        .filter(|record| record.stage == "DQC")
        .map(|record| (record.job.0, record.started_at.raw()))
        .collect::<Vec<_>>();
    starts.sort_unstable();
    starts
}

pub(in super::super) fn protected_mode_config(mode: &str) -> NativeConfig {
    let mut source = config();
    source.runtime.qec.enabled = true;
    source.runtime.qec.code_family = "surface_rotated".to_string();
    source.runtime.qec.neural_model_params_m = 1.0;
    source.runtime.qec.fluid_max_rho = 0.5;
    source.sim.dqc_allocation_mode = mode.to_string();
    source
}

pub(in super::super) fn dqc_template(
    lowered: &crate::engine_v2::LoweredProgram,
    job: i64,
) -> crate::engine_v2::TemplateId {
    lowered.mappings.task_templates[&(JobId(job), 2)]
}
