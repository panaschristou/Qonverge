use super::fixtures::*;
use super::*;

#[test]
fn repeated_lowering_has_identical_program_resource_profile_and_mapping_signatures() {
    let first = lower_native_jobs(&config(), vec![four_stage_job(8, 0.0)]).unwrap();
    let second = lower_native_jobs(&config(), vec![four_stage_job(8, 0.0)]).unwrap();

    assert_eq!(
        first.program.normalized_signature(),
        second.program.normalized_signature()
    );
    assert_eq!(
        first.resources.normalized_signature(),
        second.resources.normalized_signature()
    );
    assert_eq!(
        first.profile_catalog.normalized_signature(),
        second.profile_catalog.normalized_signature()
    );
    assert_eq!(first.mappings, second.mappings);
}

#[test]
fn billion_scale_dqc_and_qec_counts_remain_compact_and_materialize_nothing() {
    let mut job = four_stage_job(5, 0.0);
    job.meta
        .insert("dqc_pub_count".to_string(), json!(1_000_000_000_u64));
    job.meta
        .insert("dqc_shots_per_pub".to_string(), json!(2_000_000_000_u64));
    job.tasks[2]
        .meta
        .insert("qec_rounds".to_string(), json!(4_000_000_000_u64));

    let lowered = lower_native_jobs(&config(), vec![job]).unwrap();

    assert_eq!(lowered.program.template_count(), 7);
    assert_eq!(lowered.program.operation_template_count(), 4);
    assert_eq!(lowered.materialized_instance_count(), 0);
    let root = lowered.mappings.job_roots[&JobId(5)];
    let dqc_template = lowered.mappings.task_templates[&(JobId(5), 2)];
    assert_eq!(
        lowered.source_catalog.jobs[&JobId(5)].repeat_counts["dqc_pub_count"],
        1_000_000_000
    );
    assert_eq!(
        lowered.source_catalog.tasks[&dqc_template].repeat_counts["qec_rounds"],
        4_000_000_000
    );
    assert!(matches!(
        lowered.program.template(root).unwrap(),
        NodeTemplate::Sequence(_)
    ));
}

#[test]
fn lowered_validation_rejects_extra_resources_and_profile_capacity_mismatches() {
    let lowered = lower_native_jobs(&config(), vec![four_stage_job(41, 0.0)]).unwrap();

    let mut wrong_capacities = lowered.clone();
    let mut contradictory = ResourceCatalog::new();
    for profile in lowered.profile_catalog.devices.values() {
        contradictory
            .insert_capacity(profile.resource, CapacityVector::ZERO)
            .unwrap();
    }
    wrong_capacities.resources = contradictory;
    assert!(wrong_capacities.validate().is_err());

    let mut extra_resource = lowered.clone();
    extra_resource
        .resources
        .insert_capacity(ResourceId(999), CapacityVector::ZERO)
        .unwrap();
    assert!(extra_resource.validate().is_err());

    let mut both = lowered.clone();
    let mut contradictory = ResourceCatalog::new();
    for profile in lowered.profile_catalog.devices.values() {
        contradictory
            .insert_capacity(profile.resource, CapacityVector::ZERO)
            .unwrap();
    }
    contradictory
        .insert_capacity(ResourceId(999), CapacityVector::ZERO)
        .unwrap();
    both.resources = contradictory;
    assert!(both.validate().is_err());
}

#[test]
fn lowered_validation_rederives_every_executable_scheduling_field() {
    let mut lowered = lower_native_jobs(&config(), vec![four_stage_job(41, 0.0)]).unwrap();
    let template = lowered.mappings.task_templates[&(JobId(41), 0)];
    let NodeTemplate::Operation(mut operation) =
        lowered.program.template(template).unwrap().clone()
    else {
        panic!("source task did not lower to an operation");
    };
    operation.scheduling.demands[0].capacity.memory_bytes = 1;
    operation.scheduling.resource = ResourceClass::Gpu;
    lowered
        .program
        .replace(template, NodeTemplate::Operation(operation))
        .unwrap();

    assert!(lowered.validate().is_err());
}

#[test]
fn every_independent_operation_execution_field_is_closed_against_source_and_profiles() {
    let lowered = lower_native_jobs(&config(), vec![four_stage_job(41, 0.0)]).unwrap();
    let template = lowered.mappings.task_templates[&(JobId(41), 0)];
    let cases = [
        "name",
        "work",
        "demand-capacity",
        "eligibility",
        "duration",
        "resource-class",
        "candidate-class",
        "task-workload",
        "next-workload",
        "feeds-qa",
        "feeds-dqc",
        "qec-drain-overage",
    ];
    for case in cases {
        let mut mutated = lowered.clone();
        let NodeTemplate::Operation(mut operation) =
            mutated.program.template(template).unwrap().clone()
        else {
            panic!("source task did not lower to an operation");
        };
        match case {
            "name" => operation.name.push_str("-stale"),
            "work" => operation.work = WorkAmount::new(operation.work.raw() + 1),
            "demand-capacity" => operation.scheduling.demands[0].capacity = CapacityVector::ZERO,
            "eligibility" => {
                operation.scheduling.eligibility = ResourceEligibility::SameBase {
                    base: "CPU".to_string(),
                    candidates: vec![operation.scheduling.demands[0].resource],
                    sticky: true,
                }
            }
            "duration" => {
                operation.scheduling.duration =
                    DurationTick::new(operation.scheduling.duration.raw() + 1).unwrap()
            }
            "resource-class" => operation.scheduling.resource = ResourceClass::Gpu,
            "candidate-class" => operation.scheduling.class = CandidateClass::DqcControlStage,
            "task-workload" => operation.scheduling.task_device_workload = DurationTick::ZERO,
            "next-workload" => operation.scheduling.next_node_workload = DurationTick::ZERO,
            "feeds-qa" => operation.scheduling.feeds_qa = true,
            "feeds-dqc" => operation.scheduling.feeds_dqc = true,
            "qec-drain-overage" => operation.scheduling.qec_drain_overage = 1,
            _ => unreachable!(),
        }
        mutated
            .program
            .replace(template, NodeTemplate::Operation(operation))
            .unwrap();
        assert!(mutated.validate().is_err(), "accepted mutation of {case}");
    }
}

#[test]
fn profile_validation_repeats_positive_route_bandwidth_invariant() {
    let mut lowered = lower_native_jobs(&config(), vec![four_stage_job(41, 0.0)]).unwrap();
    lowered.profile_catalog.routes[0].bandwidth_bytes_per_s =
        SourceF64::nonnegative(0.0, "test route bandwidth").unwrap();

    assert!(lowered.profile_catalog.validate().is_err());
    assert!(lowered.validate().is_err());
}

#[test]
fn profile_validation_repeats_all_source_to_effective_constructor_relations() {
    let lowered = lower_native_jobs(&config(), vec![four_stage_job(41, 0.0)]).unwrap();

    let mut stale_mode = lowered.profile_catalog.clone();
    stale_mode.source_dqc_allocation_mode = "partitioned_exclusive".to_string();
    assert!(stale_mode.validate().is_err());

    let mut stale_count = lowered.profile_catalog.clone();
    stale_count.source_dqc_partition_count = 0;
    stale_count.dqc_partition_count = 2;
    assert!(stale_count.validate().is_err());

    let mut stale_device = lowered.profile_catalog.clone();
    stale_device.devices.get_mut("CPU_0").unwrap().lane_capacity = 2;
    assert!(stale_device.validate().is_err());

    let mut unsorted_routes = lowered.profile_catalog.clone();
    unsorted_routes.routes.reverse();
    assert!(unsorted_routes.validate().is_err());
}

#[test]
fn runtime_probability_and_fraction_fields_reject_values_above_one() {
    let mut invalid = config();
    let cases: [fn(&mut NativeRuntimeConfig); 8] = [
        |runtime| runtime.compilation.cache_hit_rate = 1.5,
        |runtime| runtime.qem.target_confidence = 1.5,
        |runtime| runtime.qem.calibration_failure_rate = 1.5,
        |runtime| runtime.qec.physical_error = 1.5,
        |runtime| runtime.qec.code_rate = 1.5,
        |runtime| runtime.qec.speculation_accuracy = 1.5,
        |runtime| runtime.quality.p1 = 1.5,
        |runtime| runtime.quality.threshold = 1.5,
    ];
    for mutate in cases {
        invalid.runtime = NativeRuntimeConfig::default();
        mutate(&mut invalid.runtime);
        assert!(lower_native_jobs(&invalid, vec![four_stage_job(41, 0.0)]).is_err());
    }
}

#[test]
fn legacy_unbounded_runtime_scalars_accept_large_finite_values_and_reject_invalid_numbers() {
    let setters: [fn(&mut NativeRuntimeConfig, f64); 5] = [
        |runtime, value| runtime.cutting.fragment_heterogeneity = value,
        |runtime, value| runtime.cutting.fidelity_budget = value,
        |runtime, value| runtime.qec.logical_error_per_round = value,
        |runtime, value| runtime.qec.loss_detection_rate = value,
        |runtime, value| runtime.qec.erasure_conversion_gain = value,
    ];
    for set in setters {
        for value in [0.0, 1.0, 2.5, 1.0e100] {
            let mut valid = config();
            set(&mut valid.runtime, value);
            lower_native_jobs(&valid, vec![four_stage_job(41, 0.0)]).unwrap();
        }
        for value in [
            -f64::MIN_POSITIVE,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ] {
            let mut invalid = config();
            set(&mut invalid.runtime, value);
            assert!(lower_native_jobs(&invalid, vec![four_stage_job(41, 0.0)]).is_err());
        }
    }
}

#[test]
fn every_job_and_task_source_field_round_trips_without_string_reconstruction() {
    let original = four_stage_job(12, 0.25);
    let lowered = lower_native_jobs(&config(), vec![original.clone()]).unwrap();
    let job = &lowered.source_catalog.jobs[&JobId(12)];

    assert_eq!(job.workload, original.workload);
    assert_eq!(job.metadata, original.meta.into_iter().collect());
    assert_eq!(job.tasks.len(), original.tasks.len());
    for (ordinal, source) in original.tasks.iter().enumerate() {
        let template = lowered.mappings.task_templates[&(JobId(12), ordinal as u32)];
        let stored = &lowered.source_catalog.tasks[&template];
        assert_eq!(stored.stage, source.stage);
        assert_eq!(stored.device, source.device);
        assert_eq!(
            stored.duration,
            DurationTick::from_seconds(source.duration_s).unwrap()
        );
        assert_eq!(stored.memory_gb.to_f64().to_bits(), source.mem_gb.to_bits());
        assert_eq!(stored.qubits, source.qubits as u32);
        assert_eq!(stored.payload_bytes, source.payload_bytes as u64);
        assert_eq!(stored.stage_id, source.stage_id);
        assert_eq!(stored.device_base_id, source.device_base_id);
        assert_eq!(stored.metadata, source.meta.clone().into_iter().collect());
    }
}

#[test]
fn duplicate_unknown_invalid_overflow_and_malformed_inputs_fail_without_global_effects() {
    let good_signature = lower_native_jobs(&config(), vec![four_stage_job(1, 0.0)])
        .unwrap()
        .normalized_signature();

    let duplicate = vec![four_stage_job(1, 0.0), four_stage_job(1, 1.0)];
    assert!(matches!(
        lower_native_jobs(&config(), duplicate),
        Err(EngineV2Error::ModelValidation(message)) if message.contains("duplicate job")
    ));

    let mut unknown = four_stage_job(2, 0.0);
    unknown.tasks[0].device = "MISSING".to_string();
    assert!(matches!(
        lower_native_jobs(&config(), vec![unknown]),
        Err(EngineV2Error::UnknownResource(name)) if name == "MISSING"
    ));

    let mut invalid_time = four_stage_job(3, 0.0);
    invalid_time.tasks[0].duration_s = f64::NAN;
    assert!(matches!(
        lower_native_jobs(&config(), vec![invalid_time]),
        Err(EngineV2Error::InvalidTime(value)) if value.is_nan()
    ));

    let mut overflow = four_stage_job(4, 0.0);
    overflow.arrive_time_s = f64::MAX;
    assert!(matches!(
        lower_native_jobs(&config(), vec![overflow]),
        Err(EngineV2Error::TickOverflow)
    ));

    let mut malformed = four_stage_job(5, 0.0);
    malformed
        .meta
        .insert("dqc_pub_count".to_string(), json!("many"));
    assert!(matches!(
        lower_native_jobs(&config(), vec![malformed]),
        Err(EngineV2Error::ModelValidation(message)) if message.contains("dqc_pub_count")
    ));

    assert_eq!(
        lower_native_jobs(&config(), vec![four_stage_job(1, 0.0)])
            .unwrap()
            .normalized_signature()
            .unwrap(),
        good_signature.unwrap()
    );
}

#[test]
fn empty_jobs_and_zero_duration_tasks_have_explicit_semantics() {
    let empty = NativeJobSpec {
        job_id: 1,
        arrive_time_s: 0.0,
        workload: "empty".to_string(),
        tasks: Vec::new(),
        meta: HashMap::new(),
        quality_load_shedding: None,
    };
    let zero = NativeJobSpec {
        job_id: 2,
        arrive_time_s: 0.0,
        workload: "zero".to_string(),
        tasks: vec![task!("ZERO", "CPU_0", 0.0, 0.0, 0, 0, 0, 3, HashMap::new())],
        meta: HashMap::new(),
        quality_load_shedding: None,
    };

    let lowered = lower_native_jobs(&config(), vec![zero, empty]).unwrap();
    let empty_root = lowered.mappings.job_roots[&JobId(1)];
    let NodeTemplate::Sequence(empty_sequence) = lowered.program.template(empty_root).unwrap()
    else {
        panic!("empty job root was not a sequence");
    };
    assert!(empty_sequence.children.is_empty());

    let zero_template = lowered.mappings.task_templates[&(JobId(2), 0)];
    let NodeTemplate::Operation(zero_operation) = lowered.program.template(zero_template).unwrap()
    else {
        panic!("zero task was not an operation");
    };
    assert_eq!(zero_operation.scheduling.duration, DurationTick::ZERO);
    assert_eq!(zero_operation.work.raw(), 0);
}

#[test]
fn graph_and_metadata_insertion_order_do_not_change_canonical_output() {
    let first_config = config();
    let mut permuted_config = config();
    permuted_config.graph.nodes.reverse();
    permuted_config.graph.edges.reverse();
    permuted_config.policy.params = map(&[
        ("nested", json!({"a": 1, "b": 2})),
        ("batch_size", json!(8)),
    ]);
    permuted_config.metadata = map(&[("revision", json!(3)), ("experiment", json!("lowering"))]);

    let first = lower_native_jobs(&first_config, vec![four_stage_job(1, 0.0)]).unwrap();
    let second = lower_native_jobs(&permuted_config, vec![four_stage_job(1, 0.0)]).unwrap();

    assert_eq!(
        first.normalized_signature().unwrap(),
        second.normalized_signature().unwrap()
    );
    assert_eq!(first.mappings.resources["CPU_0"], ResourceId(1));
    assert_eq!(first.mappings.resources, second.mappings.resources);
}

#[test]
fn malformed_graph_capacity_and_source_demands_fail_explicitly() {
    let mut duplicate_nodes = config();
    duplicate_nodes
        .graph
        .nodes
        .push(node("CPU_0", "CPU", 1, 1.0, 0));
    assert!(matches!(
        lower_native_jobs(&duplicate_nodes, Vec::new()),
        Err(EngineV2Error::ModelValidation(message)) if message.contains("duplicate device")
    ));

    let mut bad_edge = config();
    bad_edge.graph.edges[0].bandwidth_bps = 0.0;
    assert!(matches!(
        lower_native_jobs(&bad_edge, Vec::new()),
        Err(EngineV2Error::ModelValidation(message)) if message.contains("bandwidth")
    ));

    let mut bad_demand = four_stage_job(4, 0.0);
    bad_demand.tasks[0].payload_bytes = -1;
    assert!(matches!(
        lower_native_jobs(&config(), vec![bad_demand]),
        Err(EngineV2Error::ModelValidation(message)) if message.contains("payload")
    ));
}

#[test]
fn scheduling_metadata_preserves_followup_work_and_does_not_reinterpret_qec_rounds() {
    let mut job = four_stage_job(17, 0.0);
    job.tasks[2]
        .meta
        .insert("qec_drain_overage".to_string(), json!(7));
    let lowered = lower_native_jobs(&config(), vec![job]).unwrap();

    let control = lowered.mappings.task_templates[&(JobId(17), 1)];
    let NodeTemplate::Operation(control) = lowered.program.template(control).unwrap() else {
        panic!("control task was not an operation");
    };
    assert_eq!(control.scheduling.next_node_workload.raw(), 900_000_000);
    assert!(control.scheduling.feeds_dqc);

    let dqc = lowered.mappings.task_templates[&(JobId(17), 2)];
    let NodeTemplate::Operation(dqc) = lowered.program.template(dqc).unwrap() else {
        panic!("DQC task was not an operation");
    };
    assert_eq!(dqc.scheduling.qec_drain_overage, 7);
    assert_eq!(
        lowered.source_catalog.tasks[&dqc_template(&lowered, 17)].repeat_counts["qec_rounds"],
        19
    );
}

#[test]
fn negative_runtime_duration_is_rejected_during_profile_construction() {
    let mut invalid = config();
    invalid.runtime.qec.cycle_s = -1.0e-6;

    assert!(matches!(
        lower_native_jobs(&invalid, Vec::new()),
        Err(EngineV2Error::ModelValidation(message)) if message.contains("cycle_s")
    ));
}

#[test]
fn profile_preserves_source_allocation_fields_and_legacy_capacity_demands() {
    let mut source_config = config();
    source_config.sim.dqc_allocation_mode = "cohort".to_string();
    source_config.sim.dqc_partition_count = 0;
    let lowered = lower_native_jobs(&source_config, vec![four_stage_job(21, 0.0)]).unwrap();

    assert_eq!(lowered.profile_catalog.source_dqc_allocation_mode, "cohort");
    assert_eq!(lowered.profile_catalog.source_dqc_partition_count, 0);
    assert_eq!(lowered.profile_catalog.dqc_partition_count, 1);

    let cpu = lowered.mappings.task_templates[&(JobId(21), 0)];
    let NodeTemplate::Operation(cpu) = lowered.program.template(cpu).unwrap() else {
        panic!("CPU task was not an operation");
    };
    assert_eq!(cpu.scheduling.demands[0].capacity.lanes, 1);
    assert_eq!(
        cpu.scheduling.demands[0].capacity.memory_bytes,
        1_250_000_000
    );

    let dqc = lowered.mappings.task_templates[&(JobId(21), 2)];
    let NodeTemplate::Operation(dqc) = lowered.program.template(dqc).unwrap() else {
        panic!("DQC task was not an operation");
    };
    assert!(dqc.scheduling.demands.is_empty());
    let root = lowered.mappings.job_roots[&JobId(21)];
    let NodeTemplate::Sequence(sequence) = lowered.program.template(root).unwrap() else {
        panic!("job root was not a sequence");
    };
    let position = sequence
        .children
        .iter()
        .position(|child| *child == dqc_template(&lowered, 21))
        .unwrap();
    let NodeTemplate::Acquire(acquire) = lowered
        .program
        .template(sequence.children[position - 1])
        .unwrap()
    else {
        panic!("DQC service was not preceded by acquire");
    };
    assert_eq!(acquire.ownership.qubits(), 31);
}

#[test]
fn ordinary_tasks_lower_to_deterministic_same_base_eligibility_unless_exactly_bound() {
    let mut replicas = config();
    replicas.graph.nodes.push(node("CPU_1", "CPU", 4, 64.0, 0));
    let mut job = four_stage_job(31, 0.0);
    job.tasks.truncate(1);

    let lowered = lower_native_jobs(&replicas, vec![job.clone()]).unwrap();
    let template = lowered.mappings.task_templates[&(JobId(31), 0)];
    let NodeTemplate::Operation(operation) = lowered.program.template(template).unwrap() else {
        panic!("task was not an operation");
    };
    assert_eq!(
        operation.scheduling.eligibility,
        ResourceEligibility::SameBase {
            base: "CPU".to_string(),
            candidates: vec![
                lowered.mappings.resources["CPU_0"],
                lowered.mappings.resources["CPU_1"],
            ],
            sticky: false,
        }
    );

    job.tasks[0]
        .meta
        .insert("bind_exact_device".to_string(), json!(true));
    let exact = lower_native_jobs(&replicas, vec![job]).unwrap();
    let template = exact.mappings.task_templates[&(JobId(31), 0)];
    let NodeTemplate::Operation(operation) = exact.program.template(template).unwrap() else {
        panic!("task was not an operation");
    };
    assert_eq!(
        operation.scheduling.eligibility,
        ResourceEligibility::Exact(exact.mappings.resources["CPU_0"])
    );

    replicas.graph.nodes.reverse();
    let mut permuted_job = four_stage_job(31, 0.0);
    permuted_job.tasks.truncate(1);
    let permuted = lower_native_jobs(&replicas, vec![permuted_job]).unwrap();
    assert_eq!(
        lowered.mappings.resources["CPU_0"],
        permuted.mappings.resources["CPU_0"]
    );
    let template = permuted.mappings.task_templates[&(JobId(31), 0)];
    let NodeTemplate::Operation(operation) = permuted.program.template(template).unwrap() else {
        panic!()
    };
    assert_eq!(
        operation.scheduling.eligibility,
        ResourceEligibility::SameBase {
            base: "CPU".to_string(),
            candidates: vec![
                permuted.mappings.resources["CPU_0"],
                permuted.mappings.resources["CPU_1"],
            ],
            sticky: false,
        }
    );
}

#[test]
fn zero_memory_is_unconstrained_but_positive_memory_remains_cumulative_across_lanes() {
    let mut zero_memory = config();
    zero_memory.graph.nodes[0].memory_gb = 0.0;
    let mut job = four_stage_job(32, 0.0);
    job.tasks.truncate(1);
    job.tasks[0].mem_gb = 10_000.0;
    let lowered = lower_native_jobs(&zero_memory, vec![job]).unwrap();
    let template = lowered.mappings.task_templates[&(JobId(32), 0)];
    let NodeTemplate::Operation(operation) = lowered.program.template(template).unwrap() else {
        panic!("task was not an operation");
    };
    assert_eq!(operation.scheduling.demands[0].capacity.memory_bytes, 0);
    assert_eq!(
        lowered.source_catalog.tasks[&template].memory_bytes,
        10_000_000_000_000
    );
    let unconstrained = operation.scheduling.demands[0].clone();
    let mut zero_resources = lowered.resources.clone();
    zero_resources
        .admit_atomic(
            crate::engine_v2::InstanceId(1),
            std::slice::from_ref(&unconstrained),
            crate::engine_v2::Tick::ZERO,
        )
        .unwrap();
    zero_resources
        .admit_atomic(
            crate::engine_v2::InstanceId(2),
            &[unconstrained],
            crate::engine_v2::Tick::ZERO,
        )
        .unwrap();

    let mut positive = config();
    positive.graph.nodes[0].num_devices = 3;
    positive.graph.nodes[0].memory_gb = 2.0;
    let mut pressure = four_stage_job(33, 0.0);
    pressure.tasks.truncate(1);
    pressure.tasks[0].mem_gb = 1.25;
    let lowered = lower_native_jobs(&positive, vec![pressure]).unwrap();
    let demand = lowered
        .program
        .template(lowered.mappings.task_templates[&(JobId(33), 0)])
        .unwrap();
    let NodeTemplate::Operation(operation) = demand else {
        panic!("task was not an operation")
    };
    let demand = operation.scheduling.demands[0].clone();
    let mut resources = lowered.resources.clone();
    resources
        .admit_atomic(
            crate::engine_v2::InstanceId(1),
            std::slice::from_ref(&demand),
            crate::engine_v2::Tick::ZERO,
        )
        .unwrap();
    assert!(matches!(
        resources.admit_atomic(
            crate::engine_v2::InstanceId(2),
            &[demand],
            crate::engine_v2::Tick::ZERO
        ),
        Err(EngineV2Error::AdmissionRejected(_))
    ));
}

#[test]
fn canonical_stage_and_base_ids_fill_zero_and_reject_stale_or_inconsistent_bindings() {
    let mut fill = four_stage_job(34, 0.0);
    fill.tasks.truncate(1);
    fill.tasks[0].stage_id = 0;
    fill.tasks[0].device_base_id = 0;
    let lowered = lower_native_jobs(&config(), vec![fill]).unwrap();
    let source = &lowered.source_catalog.tasks[&lowered.mappings.task_templates[&(JobId(34), 0)]];
    assert_eq!(source.stage_id, 1);
    assert_eq!(source.device_base_id, 3);

    let mut stale_stage = four_stage_job(35, 0.0);
    stale_stage.tasks[0].stage_id = 12;
    assert!(
        matches!(lower_native_jobs(&config(), vec![stale_stage]), Err(EngineV2Error::ModelValidation(message)) if message.contains("stage id"))
    );

    let mut stale_base = four_stage_job(36, 0.0);
    stale_base.tasks[0].device_base_id = 6;
    assert!(
        matches!(lower_native_jobs(&config(), vec![stale_base]), Err(EngineV2Error::ModelValidation(message)) if message.contains("base id"))
    );

    let mut bad_bind = four_stage_job(37, 0.0);
    bad_bind.tasks[0]
        .meta
        .insert("bind_base".to_string(), json!("MISSING_BASE"));
    assert!(
        matches!(lower_native_jobs(&config(), vec![bad_bind]), Err(EngineV2Error::ModelValidation(message)) if message.contains("bind_base"))
    );

    let mut custom = four_stage_job(38, 0.0);
    custom.tasks.truncate(1);
    custom.tasks[0].stage = "CUSTOM_STAGE".to_string();
    custom.tasks[0].stage_id = 0;
    let mut lowered_custom = lower_native_jobs(&config(), vec![custom.clone()]).unwrap();
    let custom_template = lowered_custom.mappings.task_templates[&(JobId(38), 0)];
    assert_eq!(
        lowered_custom.source_catalog.tasks[&custom_template].stage_id,
        0
    );

    custom.tasks[0].stage_id = 29;
    assert!(
        matches!(lower_native_jobs(&config(), vec![custom]), Err(EngineV2Error::ModelValidation(message)) if message.contains("stage id"))
    );

    lowered_custom
        .source_catalog
        .tasks
        .get_mut(&custom_template)
        .unwrap()
        .stage_id = 29;
    assert!(lowered_custom.validate().is_err());
}

#[test]
fn route_metadata_is_typed_and_closed_against_directed_graph_reachability() {
    let route_job = |job_id: i64, metadata: HashMap<String, Value>| NativeJobSpec {
        job_id,
        arrive_time_s: 0.0,
        workload: "route".to_string(),
        tasks: vec![task!(
            "SEND_DQC", "CPU_0", 1.0e-6, 0.0, 0, 4, 10, 3, metadata
        )],
        meta: HashMap::new(),
        quality_load_shedding: None,
    };
    let absent = lower_native_jobs(&config(), vec![route_job(40, HashMap::new())]).unwrap();
    let source = &absent.source_catalog.tasks[&absent.mappings.task_templates[&(JobId(40), 0)]];
    assert_eq!(source.route, None);

    for (job_id, metadata, needle) in [
        (41, map(&[("route_src", json!("CPU_0"))]), "complete"),
        (
            42,
            map(&[("route_src", json!(7)), ("route_dst", json!("DQC_0"))]),
            "string",
        ),
        (
            43,
            map(&[
                ("route_src", json!("MISSING")),
                ("route_dst", json!("DQC_0")),
            ]),
            "unknown",
        ),
        (
            44,
            map(&[("route_src", json!("DQC_0")), ("route_dst", json!("CPU_0"))]),
            "unreachable",
        ),
        (
            45,
            map(&[
                ("route_src", json!("CPU_0")),
                ("route_dst", json!("DQC_0")),
                ("route_mode", json!("future")),
            ]),
            "mode",
        ),
    ] {
        assert!(
            matches!(lower_native_jobs(&config(), vec![route_job(job_id, metadata)]), Err(EngineV2Error::ModelValidation(message)) if message.contains(needle)),
            "missing {needle}"
        );
    }

    let valid = lower_native_jobs(
        &config(),
        vec![route_job(
            46,
            map(&[
                ("route_src", json!("CPU_0")),
                ("route_dst", json!("DQC_0")),
                ("route_mode", json!("shortest_path_latency")),
            ]),
        )],
    )
    .unwrap();
    let source = &valid.source_catalog.tasks[&valid.mappings.task_templates[&(JobId(46), 0)]];
    let route = source.route.as_ref().unwrap();
    assert_eq!(route.mode, RouteMode::ShortestPathLatency);
    assert_eq!(route.source, valid.mappings.resources["CPU_0"]);
    assert_eq!(route.destination, valid.mappings.resources["DQC_0"]);
}

#[test]
fn every_runtime_duration_has_an_explicit_unit_and_all_runtime_floats_are_lossless_and_finite() {
    let mut source = config();
    source.runtime.qem.calibration_refresh_s = 1.5e-6;
    source.runtime.qem.stabilization_overhead_s = 1.5e-6;
    source.runtime.cutting.cut_search_timeout_s = 1.5e-6;
    source.runtime.qec.cycle_s = 1.5e-6;
    source.runtime.qec.ctrl_readout_s = 1.5e-6;
    source.runtime.qec.decode_s = 1.5e-6;
    source.runtime.qec.ctrl_apply_s = 1.5e-6;
    source.runtime.qec.neural_model_load_s = 1.5e-6;
    source.runtime.qec.calibrated_decode_intercept_s = 1.5e-6;
    source.runtime.qec.stream_latency_s = 1.5e-6;
    source.runtime.qec.feedforward_delay_s = 1.5e-6;
    source.runtime.qec.decoder_timeout_s = 1.5e-6;
    source.runtime.qec.misprediction_penalty_s = 1.5e-6;
    source.runtime.arrival.horizon_s = 1.5e-6;
    source.runtime.planning.max_batch_pred_time_s = 1.5e-6;
    let lowered = lower_native_jobs(&source, Vec::new()).unwrap();
    let expected = [
        "runtime.qem.calibration_refresh_s",
        "runtime.qem.stabilization_overhead_s",
        "runtime.cutting.cut_search_timeout_s",
        "runtime.qec.cycle_s",
        "runtime.qec.ctrl_readout_s",
        "runtime.qec.decode_s",
        "runtime.qec.ctrl_apply_s",
        "runtime.qec.neural_model_load_s",
        "runtime.qec.calibrated_decode_intercept_s",
        "runtime.qec.stream_latency_s",
        "runtime.qec.feedforward_delay_s",
        "runtime.qec.decoder_timeout_s",
        "runtime.qec.misprediction_penalty_s",
        "runtime.arrival.horizon_s",
        "runtime.planning.max_batch_pred_time_s",
    ];
    assert_eq!(lowered.profile_catalog.runtime_times.len(), expected.len());
    for field in expected {
        assert!(
            lowered.profile_catalog.runtime_times.contains_key(field),
            "missing {field}"
        );
        assert_eq!(
            lowered.profile_catalog.runtime_times[field].raw(),
            1_500_000
        );
    }
    assert!(lowered
        .profile_catalog
        .runtime_scalars
        .contains_key("runtime.qec.physical_error"));

    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let mut invalid = config();
        invalid.runtime.qec.physical_error = value;
        assert!(
            matches!(lower_native_jobs(&invalid, Vec::new()), Err(EngineV2Error::ModelValidation(message)) if message.contains("physical_error"))
        );
    }
    let mut negative = config();
    negative.runtime.qec.physical_error = -0.1;
    assert!(
        matches!(lower_native_jobs(&negative, Vec::new()), Err(EngineV2Error::ModelValidation(message)) if message.contains("physical_error"))
    );

    let mut future_unsafe = lowered.clone();
    future_unsafe
        .profile_catalog
        .runtime
        .as_object_mut()
        .unwrap()
        .insert("future_delay_us".to_string(), json!(2.0));
    assert!(future_unsafe.profile_catalog.validate().is_err());
}

#[test]
fn lowered_program_validation_and_signatures_close_all_redundant_relations() {
    let lowered = lower_native_jobs(&config(), vec![four_stage_job(50, 0.0)]).unwrap();
    lowered.validate().unwrap();
    let original = lowered.normalized_signature().unwrap();

    let mut distinct = lowered.clone();
    distinct
        .source_catalog
        .jobs
        .get_mut(&JobId(50))
        .unwrap()
        .metadata
        .insert("signature_probe".to_string(), json!(true));
    distinct.validate().unwrap();
    assert_ne!(distinct.normalized_signature().unwrap(), original);

    let mut route_name = lowered.clone();
    route_name.profile_catalog.routes[0].source_name = "GPU_0".to_string();
    assert!(route_name.validate().is_err());

    let mut embedded_job = lowered.clone();
    embedded_job
        .source_catalog
        .jobs
        .get_mut(&JobId(50))
        .unwrap()
        .job = JobId(999);
    assert!(embedded_job.validate().is_err());
    assert!(embedded_job.normalized_signature().is_err());

    let template = lowered.mappings.task_templates[&(JobId(50), 0)];
    let mut embedded_template = lowered.clone();
    embedded_template
        .source_catalog
        .tasks
        .get_mut(&template)
        .unwrap()
        .template = crate::engine_v2::TemplateId(999);
    assert!(embedded_template.validate().is_err());
    assert!(embedded_template.normalized_signature().is_err());

    let mut arrival = lowered.clone();
    arrival.arrivals[0].job = JobId(999);
    assert!(arrival.validate().is_err());

    let mut mapping = lowered.clone();
    mapping
        .mappings
        .task_templates
        .insert((JobId(50), 0), crate::engine_v2::TemplateId(999));
    assert!(mapping.validate().is_err());

    let mut demand = lowered.clone();
    let NodeTemplate::Operation(mut operation) = demand.program.template(template).unwrap().clone()
    else {
        panic!()
    };
    operation.scheduling.demands[0].resource = ResourceId(999);
    demand
        .program
        .replace(template, NodeTemplate::Operation(operation))
        .unwrap();
    assert!(demand.validate().is_err());

    let mut task_order = lowered.clone();
    task_order
        .source_catalog
        .jobs
        .get_mut(&JobId(50))
        .unwrap()
        .tasks
        .swap(0, 1);
    assert!(task_order.validate().is_err());

    let mut root = lowered.clone();
    root.mappings
        .job_roots
        .insert(JobId(50), crate::engine_v2::TemplateId(999));
    assert!(root.validate().is_err());

    let mut profile_resource = lowered.clone();
    profile_resource
        .profile_catalog
        .devices
        .get_mut("CPU_0")
        .unwrap()
        .resource = ResourceId(999);
    assert!(profile_resource.validate().is_err());

    let mut route_contract = lower_native_jobs(
        &config(),
        vec![NativeJobSpec {
            job_id: 51,
            arrive_time_s: 0.0,
            workload: "route".to_string(),
            tasks: vec![task!(
                "SEND_DQC",
                "CPU_0",
                1.0e-6,
                0.0,
                0,
                4,
                10,
                3,
                map(&[("route_src", json!("CPU_0")), ("route_dst", json!("DQC_0")),])
            )],
            meta: HashMap::new(),
            quality_load_shedding: None,
        }],
    )
    .unwrap();
    let route_template = route_contract.mappings.task_templates[&(JobId(51), 0)];
    route_contract
        .source_catalog
        .tasks
        .get_mut(&route_template)
        .unwrap()
        .metadata
        .insert("route_dst".to_string(), json!("GPU_0"));
    assert!(route_contract.validate().is_err());

    let mut runtime_artifact = lowered.clone();
    runtime_artifact
        .profile_catalog
        .runtime_scalars
        .remove("runtime.qec.physical_error");
    assert!(runtime_artifact.validate().is_err());

    let mut extra_template = lowered.clone();
    extra_template
        .program
        .insert(
            crate::engine_v2::TemplateId(999),
            NodeTemplate::Operation(crate::engine_v2::OperationTemplate::new(
                "extra",
                crate::engine_v2::WorkAmount::new(1),
            )),
        )
        .unwrap();
    assert!(extra_template.validate().is_err());
}
