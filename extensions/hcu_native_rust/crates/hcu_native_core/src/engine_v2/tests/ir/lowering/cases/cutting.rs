use super::fixtures::*;
use super::*;

#[test]
fn multiplier_only_cutting_facts_and_source_identity_match_legacy_oracle() {
    let config = multiplier_only_cutting_config();
    let normalized = lower_raw_jobs(&config, vec![raw_cutting_job(25)]).unwrap();
    let legacy = normalized[0].clone();
    let lowered = lower_native_jobs(&config, normalized).unwrap();
    let source = &lowered.source_catalog.jobs[&JobId(25)];
    let cutting = source.circuit_cutting.as_ref().unwrap();

    assert_eq!(
        cutting.scheduling_mode,
        CircuitCuttingSchedulingMode::MultiplierOnly
    );
    assert_eq!(cutting.cuts, 1);
    assert_eq!(cutting.fragment_count, 2);
    assert_eq!(
        cutting.qpd_gamma,
        SourceF64::nonnegative(4.0, "gamma").unwrap()
    );
    assert_eq!(
        cutting.exec_multiplier,
        SourceF64::positive(16.0, "multiplier").unwrap()
    );
    assert_eq!(cutting.fragment_qubits, 16);
    assert_eq!(cutting.fragment_depth, 600);
    assert_eq!(cutting.scheduler_fragments, 16);
    assert_eq!(cutting.pre_chains.len(), 1);
    assert_eq!(cutting.post_chains.len(), 1);
    assert_eq!(cutting.segments.len(), 1);

    let stages = |templates: &[crate::engine_v2::TemplateId]| {
        templates
            .iter()
            .map(|template| lowered.source_catalog.tasks[template].stage.as_str())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        stages(&cutting.pre_chains[0]),
        ["CUT_SELECT", "CUT_METADATA_TX", "CUT_PREPARE"]
    );
    assert_eq!(
        stages(&cutting.post_chains[0]),
        ["CUT_RESULT_TX", "CUT_RECONSTRUCT"]
    );
    let segment = &cutting.segments[0];
    assert_eq!(
        stages(&[segment.controller, segment.dqc, segment.readout]),
        ["DQC_CTRL_STAGE", "DQC", "DQC_CTRL_READOUT"]
    );

    let legacy_dqc = legacy
        .tasks
        .iter()
        .find(|task| task.stage == "DQC")
        .unwrap();
    let v2_dqc = &lowered.source_catalog.tasks[&segment.dqc];
    assert_eq!(
        v2_dqc.duration,
        DurationTick::from_seconds(legacy_dqc.duration_s).unwrap()
    );
    assert_eq!(v2_dqc.qubits, u32::try_from(legacy_dqc.qubits).unwrap());
    lowered.validate().unwrap();
}

#[test]
fn fragmented_cutting_lowers_one_exact_lazy_fragment_loop() {
    let config = fragmented_cutting_config();
    let mut normalized = lower_raw_jobs(&config, vec![raw_cutting_job(25)]).unwrap();
    normalized[0]
        .tasks
        .iter_mut()
        .find(|task| task.stage == "DQC")
        .unwrap()
        .duration_s = 10.0e-12;
    let legacy = normalized[0].clone();
    let lowered = lower_native_jobs(&config, normalized).unwrap();
    let source = &lowered.source_catalog.jobs[&JobId(25)];
    let cutting = source.circuit_cutting.as_ref().unwrap();
    let segment = &cutting.segments[0];

    assert_eq!(
        cutting.scheduling_mode,
        CircuitCuttingSchedulingMode::Fragmented
    );
    let root = lowered.mappings.job_roots[&JobId(25)];
    let NodeTemplate::Sequence(root) = lowered.program.template(root).unwrap() else {
        panic!("fragmented cutting root must remain a sequence")
    };
    let loops = root
        .children
        .iter()
        .filter_map(
            |template| match lowered.program.template(*template).unwrap() {
                NodeTemplate::Loop(loop_template) => Some((*template, loop_template)),
                _ => None,
            },
        )
        .collect::<Vec<_>>();
    let [(loop_id, fragment_loop)] = loops.as_slice() else {
        panic!("fragmented cutting must lower exactly one lazy loop")
    };
    assert_eq!(
        fragment_loop.bound,
        crate::engine_v2::LoopBound::Count(cutting.scheduler_fragments)
    );

    let NodeTemplate::Sequence(body) = lowered.program.template(fragment_loop.body).unwrap() else {
        panic!("fragment loop body must be a sequence")
    };
    let lifecycle = lowered.program.dqc_lifecycle(segment.dqc).unwrap();
    assert_eq!(
        body.children,
        [
            segment.controller,
            lifecycle.acquire,
            segment.dqc,
            lifecycle.release,
            segment.readout,
        ]
    );
    assert!(root.children.contains(loop_id));
    assert!(!root.children.contains(&segment.controller));
    assert!(!root.children.contains(&segment.dqc));
    assert!(!root.children.contains(&segment.readout));

    let NodeTemplate::Operation(fragment_dqc) = lowered.program.template(segment.dqc).unwrap()
    else {
        panic!("fragment DQC must remain an operation")
    };
    let NodeTemplate::Operation(fragment_controller) =
        lowered.program.template(segment.controller).unwrap()
    else {
        panic!("fragment controller must remain an operation")
    };
    let legacy_dqc = legacy
        .tasks
        .iter()
        .find(|task| task.stage == "DQC")
        .unwrap();
    let source_total = DurationTick::from_seconds(legacy_dqc.duration_s).unwrap();
    assert!(
        source_total.raw() > 0,
        "cutting oracle must carry nonzero DQC work"
    );
    assert_eq!(fragment_dqc.scheduling.duration, source_total);
    assert_eq!(
        fragment_dqc.iteration_partition,
        Some(
            crate::engine_v2::OperationIterationPartition::dqc(cutting.scheduler_fragments)
                .unwrap()
        )
    );
    let effective_fragments = (0..cutting.scheduler_fragments)
        .map(|iteration| fragment_dqc.effective_at(iteration).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        effective_fragments
            .iter()
            .map(|operation| operation.scheduling.duration.raw())
            .sum::<i128>(),
        source_total.raw()
    );
    assert_eq!(
        effective_fragments
            .iter()
            .map(|operation| operation.work.raw())
            .sum::<u128>(),
        fragment_dqc.work.raw()
    );
    assert_eq!(
        effective_fragments
            .iter()
            .map(|operation| operation.scheduling.task_device_workload.raw())
            .sum::<i128>(),
        fragment_dqc.scheduling.task_device_workload.raw()
    );
    assert_eq!(
        fragment_controller.iteration_partition,
        Some(
            crate::engine_v2::OperationIterationPartition::next_node(cutting.scheduler_fragments,)
                .unwrap()
        )
    );
    assert_eq!(
        (0..cutting.scheduler_fragments)
            .map(|iteration| {
                fragment_controller
                    .effective_at(iteration)
                    .unwrap()
                    .scheduling
                    .next_node_workload
                    .raw()
            })
            .sum::<i128>(),
        source_total.raw()
    );
    lowered.validate().unwrap();

    use crate::engine_v2::TraceSink;

    let state = run_lowered_with_roundtrips(&config, vec![legacy]);
    for stage in ["DQC_CTRL_STAGE", "DQC", "DQC_CTRL_READOUT"] {
        assert_eq!(
            state
                .trace
                .retained_records()
                .iter()
                .filter(|record| record.stage == stage)
                .count(),
            usize::try_from(cutting.scheduler_fragments).unwrap(),
            "fragmented cutting must execute every {stage} instance"
        );
    }
    assert_eq!(
        state
            .trace
            .retained_records()
            .iter()
            .filter(|record| record.stage == "DQC")
            .map(|record| record.service_ticks().unwrap())
            .sum::<i128>(),
        source_total.raw()
    );
    assert!(state.ownerships.0.is_empty());
    assert_eq!(state.running_count(), 0);
    assert_eq!(state.resources.allocation_count(), 0);
}

#[test]
fn spawn_child_jobs_lowers_one_exact_bounded_structural_spawn() {
    let config = spawn_child_jobs_cutting_config();
    let mut normalized = lower_raw_jobs(&config, vec![raw_cutting_job(25)]).unwrap();
    normalized[0]
        .tasks
        .iter_mut()
        .find(|task| task.stage == "DQC")
        .unwrap()
        .duration_s = 10.0e-12;
    let legacy = normalized[0].clone();
    let lowered = lower_native_jobs(&config, normalized).unwrap();
    let source = &lowered.source_catalog.jobs[&JobId(25)];
    let cutting = source.circuit_cutting.as_ref().unwrap();
    let segment = &cutting.segments[0];

    assert_eq!(
        cutting.scheduling_mode,
        CircuitCuttingSchedulingMode::SpawnChildJobs
    );
    let controller_ordinal = source
        .tasks
        .iter()
        .position(|template| *template == segment.controller)
        .unwrap();
    let readout_ordinal = source
        .tasks
        .iter()
        .position(|template| *template == segment.readout)
        .unwrap();
    let child_count = u64::try_from(readout_ordinal - controller_ordinal + 1)
        .unwrap()
        .clamp(2, 8);

    let root = lowered.mappings.job_roots[&JobId(25)];
    let NodeTemplate::Sequence(root) = lowered.program.template(root).unwrap() else {
        panic!("spawn-child cutting root must remain a sequence")
    };
    let spawns = root
        .children
        .iter()
        .filter_map(
            |template| match lowered.program.template(*template).unwrap() {
                NodeTemplate::Spawn(spawn) => Some((*template, spawn)),
                _ => None,
            },
        )
        .collect::<Vec<_>>();
    let [(spawn_id, spawn)] = spawns.as_slice() else {
        panic!("spawn-child cutting must lower exactly one structural spawn")
    };
    assert_eq!(
        spawn.spec,
        Some(SpawnSpec::CuttingFragments {
            count: child_count,
            max_in_flight: u32::try_from(child_count).unwrap(),
        })
    );
    assert_eq!(spawn.count, None);

    let NodeTemplate::Sequence(child) = lowered.program.template(spawn.child).unwrap() else {
        panic!("spawn-child cutting child must be a sequence")
    };
    let lifecycle = lowered.program.dqc_lifecycle(segment.dqc).unwrap();
    assert_eq!(
        child.children,
        [
            segment.controller,
            lifecycle.acquire,
            segment.dqc,
            lifecycle.release,
            segment.readout,
        ]
    );
    assert!(root.children.contains(spawn_id));
    assert!(!root.children.contains(&segment.controller));
    assert!(!root.children.contains(&segment.dqc));
    assert!(!root.children.contains(&segment.readout));
    for template in &source.tasks[..controller_ordinal] {
        assert!(root.children.contains(template));
    }
    for template in &source.tasks[readout_ordinal + 1..] {
        assert!(root.children.contains(template));
    }

    let NodeTemplate::Operation(child_dqc) = lowered.program.template(segment.dqc).unwrap() else {
        panic!("spawn-child DQC must remain an operation")
    };
    let NodeTemplate::Operation(child_controller) =
        lowered.program.template(segment.controller).unwrap()
    else {
        panic!("spawn-child controller must remain an operation")
    };
    let legacy_dqc = legacy
        .tasks
        .iter()
        .find(|task| task.stage == "DQC")
        .unwrap();
    let source_total = DurationTick::from_seconds(legacy_dqc.duration_s).unwrap();
    assert!(
        source_total.raw() > 0,
        "cutting oracle must carry nonzero DQC work"
    );
    assert_eq!(child_dqc.scheduling.duration, source_total);
    assert_eq!(
        child_dqc.iteration_partition,
        Some(crate::engine_v2::OperationIterationPartition::dqc(child_count).unwrap())
    );
    let effective_children = (0..child_count)
        .map(|iteration| child_dqc.effective_at(iteration).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        effective_children
            .iter()
            .map(|operation| operation.scheduling.duration.raw())
            .sum::<i128>(),
        source_total.raw()
    );
    assert_eq!(
        effective_children
            .iter()
            .map(|operation| operation.work.raw())
            .sum::<u128>(),
        child_dqc.work.raw()
    );
    assert_eq!(
        child_controller.iteration_partition,
        Some(crate::engine_v2::OperationIterationPartition::next_node(child_count).unwrap())
    );
    assert_eq!(
        (0..child_count)
            .map(|iteration| {
                child_controller
                    .effective_at(iteration)
                    .unwrap()
                    .scheduling
                    .next_node_workload
                    .raw()
            })
            .sum::<i128>(),
        source_total.raw()
    );
    assert_eq!(
        lowered.program.template_count(),
        source.tasks.len() + 5,
        "spawn lowering must remain compact instead of cloning every child"
    );
    lowered.validate().unwrap();
}

#[test]
fn cutting_partition_is_exact_for_every_service_in_a_multi_dqc_segment() {
    for config in [
        fragmented_cutting_config(),
        spawn_child_jobs_cutting_config(),
    ] {
        let mut normalized = lower_raw_jobs(&config, vec![raw_cutting_job(25)]).unwrap();
        let first_dqc_ordinal = normalized[0]
            .tasks
            .iter()
            .position(|task| task.stage == "DQC")
            .unwrap();
        normalized[0].tasks[first_dqc_ordinal].duration_s = 10.0e-12;
        let mut second_dqc = normalized[0].tasks[first_dqc_ordinal].clone();
        second_dqc.duration_s = 11.0e-12;
        normalized[0]
            .tasks
            .insert(first_dqc_ordinal + 1, second_dqc);

        let runtime_job = normalized[0].clone();
        let lowered = lower_native_jobs(&config, normalized).unwrap();
        let source = &lowered.source_catalog.jobs[&JobId(25)];
        let cutting = source.circuit_cutting.as_ref().unwrap();
        let segment = &cutting.segments[0];
        let controller_ordinal = source
            .tasks
            .iter()
            .position(|template| *template == segment.controller)
            .unwrap();
        let readout_ordinal = source
            .tasks
            .iter()
            .position(|template| *template == segment.readout)
            .unwrap();
        let child_count = u64::try_from(readout_ordinal - controller_ordinal + 1)
            .unwrap()
            .clamp(2, 8);
        let count = match cutting.scheduling_mode {
            CircuitCuttingSchedulingMode::Fragmented => cutting.scheduler_fragments,
            CircuitCuttingSchedulingMode::SpawnChildJobs => child_count,
            CircuitCuttingSchedulingMode::MultiplierOnly => {
                panic!("multi-service exact partition test requires structural cutting")
            }
        };
        let dqc_templates = source.tasks[controller_ordinal..=readout_ordinal]
            .iter()
            .copied()
            .filter(|template| lowered.source_catalog.tasks[template].stage == "DQC")
            .collect::<Vec<_>>();
        let [first_dqc, second_dqc] = dqc_templates.as_slice() else {
            panic!("cutting segment must retain both DQC services")
        };

        let root = lowered.mappings.job_roots[&JobId(25)];
        let NodeTemplate::Sequence(root) = lowered.program.template(root).unwrap() else {
            panic!("cutting root must remain a sequence")
        };
        let structural_body = root
            .children
            .iter()
            .find_map(
                |template| match lowered.program.template(*template).unwrap() {
                    NodeTemplate::Loop(template) => Some(template.body),
                    NodeTemplate::Spawn(template) => Some(template.child),
                    _ => None,
                },
            )
            .unwrap();
        let NodeTemplate::Sequence(structural_body) =
            lowered.program.template(structural_body).unwrap()
        else {
            panic!("cutting structural body must be a sequence")
        };
        assert!(structural_body.children.contains(first_dqc));
        assert!(structural_body.children.contains(second_dqc));

        let NodeTemplate::Operation(controller) =
            lowered.program.template(segment.controller).unwrap()
        else {
            panic!("cutting controller must remain an operation")
        };
        let NodeTemplate::Operation(first) = lowered.program.template(*first_dqc).unwrap() else {
            panic!("first cutting DQC must remain an operation")
        };
        let NodeTemplate::Operation(second) = lowered.program.template(*second_dqc).unwrap() else {
            panic!("second cutting DQC must remain an operation")
        };
        assert_eq!(
            controller.iteration_partition,
            Some(crate::engine_v2::OperationIterationPartition::next_node(count).unwrap())
        );
        assert_eq!(
            first.iteration_partition,
            Some(crate::engine_v2::OperationIterationPartition::dqc_with_next_node(count).unwrap())
        );
        assert_eq!(
            second.iteration_partition,
            Some(crate::engine_v2::OperationIterationPartition::dqc(count).unwrap())
        );

        let first_total = DurationTick::from_seconds(10.0e-12).unwrap().raw();
        let second_total = DurationTick::from_seconds(11.0e-12).unwrap().raw();
        assert_eq!(
            (0..count)
                .map(|iteration| {
                    first
                        .effective_at(iteration)
                        .unwrap()
                        .scheduling
                        .duration
                        .raw()
                })
                .sum::<i128>(),
            first_total
        );
        assert_eq!(
            (0..count)
                .map(|iteration| {
                    second
                        .effective_at(iteration)
                        .unwrap()
                        .scheduling
                        .duration
                        .raw()
                })
                .sum::<i128>(),
            second_total
        );
        assert_eq!(
            (0..count)
                .map(|iteration| {
                    controller
                        .effective_at(iteration)
                        .unwrap()
                        .scheduling
                        .next_node_workload
                        .raw()
                })
                .sum::<i128>(),
            first_total
        );
        assert_eq!(
            (0..count)
                .map(|iteration| {
                    first
                        .effective_at(iteration)
                        .unwrap()
                        .scheduling
                        .next_node_workload
                        .raw()
                })
                .sum::<i128>(),
            second_total
        );
        lowered.validate().unwrap();

        if cutting.scheduling_mode == CircuitCuttingSchedulingMode::Fragmented {
            use crate::engine_v2::TraceSink;

            let state = run_lowered_with_roundtrips(&config, vec![runtime_job]);
            let dqc_records = state
                .trace
                .retained_records()
                .iter()
                .filter(|record| record.stage == "DQC")
                .collect::<Vec<_>>();
            assert_eq!(
                dqc_records.len(),
                usize::try_from(count.checked_mul(2).unwrap()).unwrap()
            );
            assert_eq!(
                dqc_records
                    .iter()
                    .map(|record| record.service_ticks().unwrap())
                    .sum::<i128>(),
                first_total + second_total
            );
        }
    }
}

#[test]
fn multiplier_only_cutting_rejects_source_fact_tampering() {
    let config = multiplier_only_cutting_config();
    let normalized = lower_raw_jobs(&config, vec![raw_cutting_job(25)]).unwrap();
    let lowered = lower_native_jobs(&config, normalized).unwrap();

    let mut metadata_tampered = lowered.clone();
    metadata_tampered
        .source_catalog
        .jobs
        .get_mut(&JobId(25))
        .unwrap()
        .metadata
        .insert("cutting_fragment_count".to_string(), json!(3));
    assert!(matches!(
        metadata_tampered.validate(),
        Err(EngineV2Error::ModelValidation(message))
            if message.contains("authenticated source facts")
    ));

    let mut contract_tampered = lowered;
    contract_tampered
        .source_catalog
        .jobs
        .get_mut(&JobId(25))
        .unwrap()
        .circuit_cutting
        .as_mut()
        .unwrap()
        .fragment_count = 3;
    assert!(contract_tampered.normalized_signature().is_err());
}

#[test]
fn fragmented_cutting_rejects_coherently_forged_derived_geometry() {
    let config = fragmented_cutting_config();
    let mut normalized = lower_raw_jobs(&config, vec![raw_cutting_job(25)]).unwrap();
    let job = &mut normalized[0];
    job.meta
        .insert("cutting_scheduler_fragments".to_string(), json!(2));
    job.meta
        .insert("cutting_fragment_qubits".to_string(), json!(1));
    job.tasks
        .iter_mut()
        .find(|task| task.stage == "DQC")
        .unwrap()
        .qubits = 1;

    assert!(matches!(
        lower_native_jobs(&config, normalized),
        Err(EngineV2Error::ModelValidation(message))
            if message.contains("derived facts disagree with runtime and source authority")
    ));
}

#[test]
fn multiplier_only_cutting_rejects_runtime_authority_tampering() {
    let config = multiplier_only_cutting_config();
    let normalized = lower_raw_jobs(&config, vec![raw_cutting_job(25)]).unwrap();
    let mut lowered = lower_native_jobs(&config, normalized).unwrap();
    lowered
        .profile_catalog
        .runtime
        .get_mut("cutting")
        .unwrap()
        .as_object_mut()
        .unwrap()
        .insert("scheduling_mode".to_string(), json!("fragmented"));

    assert!(matches!(
        lowered.validate(),
        Err(EngineV2Error::ModelValidation(message))
            if message.contains("runtime authority")
    ));
}

#[test]
fn cutting_rejects_stale_runtime_authority_and_contradictory_multiplier_facts() {
    let mut source_config = multiplier_only_cutting_config();
    source_config.runtime.cutting.qpd_gamma = 4.0;
    let normalized = lower_raw_jobs(&source_config, vec![raw_cutting_job(25)]).unwrap();

    let mut changed_runtime = source_config.clone();
    changed_runtime.runtime.cutting.qpd_gamma = 2.0;
    assert!(matches!(
        lower_native_jobs(&changed_runtime, normalized.clone()),
        Err(EngineV2Error::ModelValidation(message))
            if message.contains("runtime authority")
    ));

    let mut contradictory = normalized;
    let sampled = contradictory[0].meta["cutting_exec_multiplier_sampled"].clone();
    contradictory[0]
        .meta
        .insert("cutting_exec_multiplier".to_string(), sampled);
    assert_eq!(
        contradictory[0].meta["cutting_runtime_authority"],
        serde_json::to_value(&source_config.runtime.cutting).unwrap()
    );
    let error = lower_native_jobs(&source_config, contradictory).unwrap_err();
    assert!(
        matches!(
            &error,
            EngineV2Error::ModelValidation(message)
                if message.contains("selected execution multiplier")
        ),
        "unexpected error: {error:?}"
    );
}

#[test]
fn disabled_cutting_rejects_previously_normalized_active_structure() {
    let enabled = multiplier_only_cutting_config();
    let normalized = lower_raw_jobs(&enabled, vec![raw_cutting_job(25)]).unwrap();
    let mut disabled = enabled;
    disabled.runtime.cutting.enabled = false;

    assert!(matches!(
        lower_native_jobs(&disabled, normalized),
        Err(EngineV2Error::ModelValidation(message))
            if message.contains("runtime cutting is disabled")
    ));
}

#[test]
fn validation_rejects_a_forged_spawn_mode_without_structural_templates() {
    let config = multiplier_only_cutting_config();
    let normalized = lower_raw_jobs(&config, vec![raw_cutting_job(25)]).unwrap();
    let mut lowered = lower_native_jobs(&config, normalized).unwrap();
    lowered.profile_catalog.runtime["cutting"]["scheduling_mode"] = json!("spawn_child_jobs");
    let source = lowered.source_catalog.jobs.get_mut(&JobId(25)).unwrap();
    source.metadata.insert(
        "cutting_scheduling_mode".to_string(),
        json!("spawn_child_jobs"),
    );
    source
        .metadata
        .get_mut("cutting_runtime_authority")
        .unwrap()["scheduling_mode"] = json!("spawn_child_jobs");
    source.circuit_cutting.as_mut().unwrap().scheduling_mode =
        CircuitCuttingSchedulingMode::SpawnChildJobs;

    assert!(matches!(
        lowered.validate(),
        Err(EngineV2Error::ModelValidation(message))
            if message.contains("program contains templates outside the source catalog closure")
    ));
}

#[test]
fn disabled_cutting_is_a_structural_no_op() {
    let mut config = multiplier_only_cutting_config();
    config.runtime.cutting.enabled = false;
    let normalized = lower_raw_jobs(&config, vec![raw_cutting_job(25)]).unwrap();
    let legacy = normalized[0].clone();
    assert!(legacy
        .tasks
        .iter()
        .all(|task| !task.stage.starts_with("CUT_")));

    let lowered = lower_native_jobs(&config, normalized).unwrap();
    let source = &lowered.source_catalog.jobs[&JobId(25)];
    assert!(source.circuit_cutting.is_none());
    assert!(source
        .tasks
        .iter()
        .all(|template| !lowered.source_catalog.tasks[template]
            .stage
            .starts_with("CUT_")));
    let legacy_dqc = legacy
        .tasks
        .iter()
        .find(|task| task.stage == "DQC")
        .unwrap();
    let source_dqc = source
        .tasks
        .iter()
        .map(|template| &lowered.source_catalog.tasks[template])
        .find(|task| task.stage == "DQC")
        .unwrap();
    assert_eq!(
        source_dqc.duration,
        DurationTick::from_seconds(legacy_dqc.duration_s).unwrap()
    );
    assert_eq!(source_dqc.qubits, u32::try_from(legacy_dqc.qubits).unwrap());
    lowered.validate().unwrap();
}

#[test]
fn cutting_lowering_is_input_order_independent_across_all_modes() {
    for config in [
        multiplier_only_cutting_config(),
        fragmented_cutting_config(),
        spawn_child_jobs_cutting_config(),
    ] {
        let forward =
            lower_raw_jobs(&config, vec![raw_cutting_job(25), raw_cutting_job(7)]).unwrap();
        let backward =
            lower_raw_jobs(&config, vec![raw_cutting_job(7), raw_cutting_job(25)]).unwrap();
        let forward = lower_native_jobs(&config, forward).unwrap();
        let backward = lower_native_jobs(&config, backward).unwrap();

        assert_eq!(forward.mappings, backward.mappings);
        assert_eq!(
            forward.normalized_signature().unwrap(),
            backward.normalized_signature().unwrap()
        );
    }
}
