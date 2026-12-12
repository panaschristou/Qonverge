use super::fixtures::*;
use super::*;

#[test]
fn compilation_cache_lowers_to_one_source_closed_keyed_conditional() {
    let lowered =
        lower_native_jobs(&compilation_config(), vec![compilation_cache_job(18)]).unwrap();
    let source = &lowered.source_catalog.jobs[&JobId(18)];
    let root = lowered.mappings.job_roots[&JobId(18)];
    let NodeTemplate::Sequence(root) = lowered.program.template(root).unwrap() else {
        panic!("compiled job root must be a sequence")
    };
    assert_eq!(root.children[0], source.tasks[0]);

    let conditional_id = root.children[1];
    let NodeTemplate::Conditional(conditional) = lowered.program.template(conditional_id).unwrap()
    else {
        panic!("compilation chain must lower to a conditional")
    };
    let Some(BranchResolver::KeyedRandom {
        site,
        probabilities,
    }) = &conditional.resolver
    else {
        panic!("compilation conditional must carry a keyed resolver")
    };
    assert_eq!(site.0, u64::from(conditional_id.0));
    assert_eq!(
        probabilities,
        &[
            Probability::from_units(250_000_000_000).unwrap(),
            Probability::from_units(750_000_000_000).unwrap(),
        ]
    );

    let NodeTemplate::Sequence(hit) = lowered.program.template(conditional.branches[0]).unwrap()
    else {
        panic!("cache-hit branch must be a sequence")
    };
    let NodeTemplate::Sequence(miss) = lowered.program.template(conditional.branches[1]).unwrap()
    else {
        panic!("cache-miss branch must be a sequence")
    };
    assert_eq!(miss.children, source.tasks[1..4]);
    assert_eq!(hit.children.len(), 3);
    assert!(hit
        .children
        .iter()
        .all(|template| !source.tasks.contains(template)));

    for (template, expected_ticks) in hit.children[..2].iter().zip([2_000_000_000, 3_000_000_000]) {
        let NodeTemplate::Operation(operation) = lowered.program.template(*template).unwrap()
        else {
            panic!("cache-hit compute work must remain an operation")
        };
        assert_eq!(operation.scheduling.duration.raw(), expected_ticks);
        assert_eq!(
            operation.work.raw(),
            u128::try_from(expected_ticks).unwrap()
        );
    }
    assert!(matches!(
        lowered.program.template(hit.children[2]).unwrap(),
        NodeTemplate::Transfer(_)
    ));
    lowered.validate().unwrap();
}

#[test]
fn repeated_compilation_chains_lower_to_independent_source_closed_conditionals() {
    let lowered = lower_native_jobs(
        &compilation_config(),
        vec![repeated_compilation_cache_job(19)],
    )
    .unwrap();
    let source = &lowered.source_catalog.jobs[&JobId(19)];
    assert_eq!(source.compilation_cache_decisions.len(), 2);

    let root = lowered.mappings.job_roots[&JobId(19)];
    let NodeTemplate::Sequence(root) = lowered.program.template(root).unwrap() else {
        panic!("compiled job root must be a sequence")
    };
    let conditionals = root
        .children
        .iter()
        .filter(|template| {
            matches!(
                lowered.program.template(**template).unwrap(),
                NodeTemplate::Conditional(_)
            )
        })
        .copied()
        .collect::<Vec<_>>();
    assert_eq!(conditionals.len(), 2);
    assert_eq!(
        conditionals,
        source
            .compilation_cache_decisions
            .iter()
            .map(|decision| decision.conditional)
            .collect::<Vec<_>>()
    );

    let first = &source.compilation_cache_decisions[0];
    let second = &source.compilation_cache_decisions[1];
    assert!(first
        .source_tasks
        .iter()
        .all(|template| !second.source_tasks.contains(template)));
    assert!(first
        .hit_tasks
        .iter()
        .all(|template| !second.hit_tasks.contains(template)));
    assert_eq!(first.cache_hit_probability, second.cache_hit_probability);
    assert_eq!(first.cache_hit_factor, second.cache_hit_factor);
    lowered.validate().unwrap();
}

#[test]
fn qem_calibration_lowers_to_one_source_closed_success_failure_conditional() {
    let lowered = lower_native_jobs(&qem_config(), vec![qem_calibration_job(20)]).unwrap();
    let source = &lowered.source_catalog.jobs[&JobId(20)];
    assert_eq!(source.qem_calibration_decisions.len(), 1);
    let decision = &source.qem_calibration_decisions[0];
    assert_eq!(decision.source_tasks, source.tasks[1..7]);
    assert_eq!(
        decision.calibration_tasks,
        [source.tasks[1], source.tasks[2]]
    );
    assert_eq!(decision.apply_tasks, [source.tasks[6]]);
    assert_eq!(
        decision.calibration_failure_probability,
        Probability::from_units(200_000_000_000).unwrap()
    );

    let root = lowered.mappings.job_roots[&JobId(20)];
    let NodeTemplate::Sequence(root) = lowered.program.template(root).unwrap() else {
        panic!("QEM job root must be a sequence")
    };
    assert_eq!(
        root.children,
        [source.tasks[0], decision.conditional, source.tasks[7]]
    );
    let NodeTemplate::Conditional(conditional) =
        lowered.program.template(decision.conditional).unwrap()
    else {
        panic!("QEM calibration must lower to a conditional")
    };
    assert_eq!(
        conditional.branches,
        [decision.success_branch, decision.failure_branch]
    );
    assert_eq!(
        conditional.resolver,
        Some(BranchResolver::KeyedRandom {
            site: crate::engine_v2::DecisionSiteId(u64::from(decision.conditional.0)),
            probabilities: vec![
                Probability::from_units(800_000_000_000).unwrap(),
                Probability::from_units(200_000_000_000).unwrap(),
            ],
        })
    );

    let NodeTemplate::Sequence(success) =
        lowered.program.template(decision.success_branch).unwrap()
    else {
        panic!("QEM success branch must be a sequence")
    };
    let NodeTemplate::Sequence(failure) =
        lowered.program.template(decision.failure_branch).unwrap()
    else {
        panic!("QEM failure branch must be a sequence")
    };
    assert!(decision
        .calibration_tasks
        .iter()
        .chain(decision.apply_tasks.iter())
        .all(|template| success.children.contains(template)));
    assert!(decision
        .calibration_tasks
        .iter()
        .all(|template| failure.children.contains(template)));
    assert!(decision
        .apply_tasks
        .iter()
        .all(|template| !failure.children.contains(template)));
    assert!(source.tasks[3..6]
        .iter()
        .all(|template| failure.children.contains(template)));
    lowered.validate().unwrap();
}

#[test]
fn repeated_qem_calibrations_lower_to_independent_conditionals() {
    let mut config = qem_config();
    config.runtime.qem.calibrate_once = false;
    let lowered = lower_native_jobs(&config, vec![repeated_qem_calibration_job(21)]).unwrap();
    let source = &lowered.source_catalog.jobs[&JobId(21)];
    assert_eq!(source.qem_calibration_decisions.len(), 2);
    let root = lowered.mappings.job_roots[&JobId(21)];
    let NodeTemplate::Sequence(root) = lowered.program.template(root).unwrap() else {
        panic!("repeated QEM job root must be a sequence")
    };
    let conditionals = root
        .children
        .iter()
        .filter(|template| {
            matches!(
                lowered.program.template(**template).unwrap(),
                NodeTemplate::Conditional(_)
            )
        })
        .copied()
        .collect::<Vec<_>>();
    assert_eq!(
        conditionals,
        source
            .qem_calibration_decisions
            .iter()
            .map(|decision| decision.conditional)
            .collect::<Vec<_>>()
    );
    let first = &source.qem_calibration_decisions[0];
    let second = &source.qem_calibration_decisions[1];
    assert!(first
        .source_tasks
        .iter()
        .all(|template| !second.source_tasks.contains(template)));
    lowered.validate().unwrap();
}

#[test]
fn qem_failure_draws_once_materializes_attempt_and_common_work_and_round_trips() {
    let mut source = qem_config();
    source.runtime.qem.calibration_failure_rate = 1.0;
    let lowered = lower_native_jobs(&source, vec![qem_calibration_job(22)]).unwrap();
    let random_seed_authority = lowered.profile_catalog.seed;
    let decision = lowered.source_catalog.jobs[&JobId(22)].qem_calibration_decisions[0].clone();
    let common_tasks = lowered.source_catalog.jobs[&JobId(22)].tasks[3..6].to_vec();
    let mut state = SchedulerState {
        random_seed_authority,
        program: lowered.program,
        resources: lowered.resources,
        ..SchedulerState::default()
    };
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(JobId(22)),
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

    let materialized = state
        .instances
        .0
        .values()
        .map(|instance| instance.template)
        .collect::<Vec<_>>();
    assert!(decision
        .calibration_tasks
        .iter()
        .all(|template| materialized.contains(template)));
    assert!(decision
        .apply_tasks
        .iter()
        .all(|template| !materialized.contains(template)));
    assert!(common_tasks
        .iter()
        .all(|template| materialized.contains(template)));
    assert_eq!(
        state
            .diagnostics
            .boundary_reasons
            .get(&BoundaryReason::RandomDraw),
        Some(&1)
    );
}

#[test]
fn qem_validation_rejects_resolver_and_failure_branch_drift() {
    let lowered = lower_native_jobs(&qem_config(), vec![qem_calibration_job(23)]).unwrap();
    let decision = lowered.source_catalog.jobs[&JobId(23)].qem_calibration_decisions[0].clone();

    let mut resolver_drift = lowered.clone();
    let NodeTemplate::Conditional(mut conditional) = resolver_drift
        .program
        .template(decision.conditional)
        .unwrap()
        .clone()
    else {
        panic!("QEM decision must remain a conditional")
    };
    conditional.resolver = Some(BranchResolver::KeyedRandom {
        site: crate::engine_v2::DecisionSiteId(u64::from(decision.conditional.0)),
        probabilities: vec![
            Probability::from_units(500_000_000_000).unwrap(),
            Probability::from_units(500_000_000_000).unwrap(),
        ],
    });
    resolver_drift
        .program
        .replace(decision.conditional, NodeTemplate::Conditional(conditional))
        .unwrap();
    assert!(resolver_drift.validate().is_err());

    let mut branch_drift = lowered;
    let NodeTemplate::Sequence(mut failure) = branch_drift
        .program
        .template(decision.failure_branch)
        .unwrap()
        .clone()
    else {
        panic!("QEM failure branch must remain a sequence")
    };
    failure.children.push(decision.calibration_tasks[0]);
    branch_drift
        .program
        .replace(decision.failure_branch, NodeTemplate::Sequence(failure))
        .unwrap();
    assert!(branch_drift.validate().is_err());
}

#[test]
fn quality_shedding_composes_with_qem_only_on_the_execute_branch() {
    let lowered = lower_native_jobs(&quality_qem_config(), vec![quality_with_qem_job(24)]).unwrap();
    let source = &lowered.source_catalog.jobs[&JobId(24)];
    let qem = &source.qem_calibration_decisions[0];
    let quality = source.quality_load_shedding.as_ref().unwrap();
    let NodeTemplate::Sequence(execute) = lowered.program.template(quality.execute_branch).unwrap()
    else {
        panic!("quality execute branch must be a sequence")
    };
    let NodeTemplate::Sequence(shed) = lowered.program.template(quality.shed_branch).unwrap()
    else {
        panic!("quality shed branch must be a sequence")
    };
    assert!(execute.children.contains(&qem.conditional));
    assert!(!shed.children.contains(&qem.conditional));
    assert!(qem
        .source_tasks
        .iter()
        .all(|template| !shed.children.contains(template)));
    lowered.validate().unwrap();
}

#[test]
fn compilation_cache_validation_rejects_generated_resolver_and_branch_drift() {
    let lowered =
        lower_native_jobs(&compilation_config(), vec![compilation_cache_job(18)]).unwrap();
    let contract = lowered.source_catalog.jobs[&JobId(18)].compilation_cache_decisions[0].clone();

    let mut generated_drift = lowered.clone();
    let generated = contract.hit_tasks[0];
    let NodeTemplate::Operation(mut operation) =
        generated_drift.program.template(generated).unwrap().clone()
    else {
        panic!("generated compilation compute task must be an operation")
    };
    operation.scheduling.duration =
        DurationTick::new(operation.scheduling.duration.raw() + 1).unwrap();
    generated_drift
        .program
        .replace(generated, NodeTemplate::Operation(operation))
        .unwrap();
    assert!(generated_drift.validate().is_err());

    let mut resolver_drift = lowered.clone();
    let NodeTemplate::Conditional(mut conditional) = resolver_drift
        .program
        .template(contract.conditional)
        .unwrap()
        .clone()
    else {
        panic!("compilation decision must remain a conditional")
    };
    conditional.resolver = Some(BranchResolver::KeyedRandom {
        site: crate::engine_v2::DecisionSiteId(u64::from(contract.conditional.0)),
        probabilities: vec![
            Probability::from_units(500_000_000_000).unwrap(),
            Probability::from_units(500_000_000_000).unwrap(),
        ],
    });
    resolver_drift
        .program
        .replace(contract.conditional, NodeTemplate::Conditional(conditional))
        .unwrap();
    assert!(resolver_drift.validate().is_err());

    let mut branch_drift = lowered.clone();
    let NodeTemplate::Sequence(mut hit) = branch_drift
        .program
        .template(contract.hit_branch)
        .unwrap()
        .clone()
    else {
        panic!("cache-hit branch must remain a sequence")
    };
    hit.children.swap(0, 1);
    branch_drift
        .program
        .replace(contract.hit_branch, NodeTemplate::Sequence(hit))
        .unwrap();
    assert!(branch_drift.validate().is_err());
}

#[test]
fn lowered_compilation_cache_draws_once_materializes_only_hit_and_round_trips() {
    let mut source = compilation_config();
    source.runtime.compilation.cache_hit_rate = 1.0;
    let lowered = lower_native_jobs(&source, vec![compilation_cache_job(18)]).unwrap();
    let random_seed_authority = lowered.profile_catalog.seed;
    let contract = lowered.source_catalog.jobs[&JobId(18)].compilation_cache_decisions[0].clone();
    let mut state = SchedulerState {
        random_seed_authority,
        program: lowered.program,
        resources: lowered.resources,
        ..SchedulerState::default()
    };
    assert_eq!(state.random_seed_authority, source.sim.seed);
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        EventPayload::Arrive(JobId(18)),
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

    let materialized = state
        .instances
        .0
        .values()
        .map(|instance| instance.template)
        .collect::<Vec<_>>();
    assert!(contract
        .hit_tasks
        .iter()
        .all(|template| materialized.contains(template)));
    assert!(contract
        .source_tasks
        .iter()
        .all(|template| !materialized.contains(template)));
    assert_eq!(
        state
            .diagnostics
            .boundary_reasons
            .get(&BoundaryReason::RandomDraw),
        Some(&1)
    );
}

#[test]
fn quality_contract_requires_matching_runtime_authority() {
    lower_native_jobs(&quality_config(), vec![quality_load_shedding_job(61)]).unwrap();

    let cases = [
        ("enabled", json!(false)),
        ("mode", json!("threshold")),
        ("target_confidence", json!(0.76)),
        ("reference_threshold", json!(0.8)),
        ("reference_multiplier", json!(5.0)),
        ("max_relative_amplification", json!(4.0)),
        ("size_penalty_alpha", json!(0.25)),
        ("time_advantage_factor", json!(1.25)),
        ("max_dqc_logical_qubits", json!(65)),
        ("max_dqc_shots", json!(501)),
        ("max_dqc_circuits", json!(65)),
    ];
    for (field, replacement) in cases {
        let mut value = serde_json::to_value(quality_config()).unwrap();
        value["runtime"]["quality"] = quality_runtime_authority();
        value["runtime"]["quality"][field] = replacement;
        let invalid: NativeConfig = serde_json::from_value(value).unwrap();

        assert!(
            lower_native_jobs(&invalid, vec![quality_load_shedding_job(61)]).is_err(),
            "accepted quality authority mismatch in {field}"
        );
    }
}

#[test]
fn quality_contract_lowers_to_source_closed_adaptive_conditional() {
    let lowered =
        lower_native_jobs(&quality_config(), vec![quality_load_shedding_job(61)]).unwrap();
    let source = &lowered.source_catalog.jobs[&JobId(61)];
    let root = lowered.mappings.job_roots[&JobId(61)];
    let NodeTemplate::Sequence(root) = lowered.program.template(root).unwrap() else {
        panic!("quality job root must be a sequence")
    };
    assert_eq!(&root.children[..6], &source.tasks[..6]);
    assert_eq!(root.children.len(), 7);

    let conditional_id = root.children[6];
    let NodeTemplate::Conditional(conditional) = lowered.program.template(conditional_id).unwrap()
    else {
        panic!("post-RECV_QA child must be a conditional")
    };
    let Some(BranchResolver::Adaptive {
        site,
        predicate: AdaptivePredicate::QualityLoadShedding(decision),
    }) = &conditional.resolver
    else {
        panic!("quality conditional must carry the adaptive resolver")
    };
    assert_eq!(site.0, u64::from(conditional_id.0));
    assert_eq!(decision.extra_reads, 2);
    assert!(!decision.size_gate_exceeded);
    assert!(!decision.relative_amplification_gate_exceeded);
    assert_eq!(decision.time_advantage_factor_bits, 1.0_f64.to_bits());
    assert_eq!(decision.first_pending_pre_dqc_probe, None);
    assert_eq!(decision.send_dqc, source.tasks[7]);
    assert_eq!(decision.dqc_controller, source.tasks[8]);
    assert_eq!(decision.dqc_service, source.tasks[9]);
    assert_eq!(decision.generated_tasks.len(), 4);

    let lifecycle = lowered.program.dqc_lifecycle(decision.dqc_service).unwrap();
    let NodeTemplate::Sequence(execute) =
        lowered.program.template(conditional.branches[0]).unwrap()
    else {
        panic!("execute branch must be a sequence")
    };
    assert_eq!(
        execute.children,
        vec![
            source.tasks[6],
            source.tasks[7],
            source.tasks[8],
            lifecycle.acquire,
            source.tasks[9],
            lifecycle.release,
        ]
    );

    let NodeTemplate::Sequence(shed) = lowered.program.template(conditional.branches[1]).unwrap()
    else {
        panic!("shed branch must be a sequence")
    };
    assert_eq!(shed.children, decision.generated_tasks);
    for (index, template) in decision.generated_tasks.iter().enumerate() {
        match (index, lowered.program.template(*template).unwrap()) {
            (0, NodeTemplate::Operation(operation)) => {
                assert_eq!(operation.name, "QA_CTRL_PROGRAM")
            }
            (1, NodeTemplate::Operation(operation)) => assert_eq!(operation.name, "QA"),
            (2, NodeTemplate::Operation(operation)) => {
                assert_eq!(operation.name, "QA_CTRL_READOUT")
            }
            (3, NodeTemplate::Transfer(_)) => {}
            _ => panic!("generated quality task has the wrong executable role"),
        }
    }
    lowered.validate().unwrap();
}

#[test]
fn quality_generated_tasks_preserve_complete_source_metadata_and_binding() {
    let lowered =
        lower_native_jobs(&quality_config(), vec![exact_metadata_quality_job(64)]).unwrap();
    let quality = lowered.source_catalog.jobs[&JobId(64)]
        .quality_load_shedding
        .as_ref()
        .unwrap();
    for generated_template in &quality.decision.generated_tasks {
        let generated = &lowered.source_catalog.quality_generated_tasks[generated_template];
        let source = &lowered.source_catalog.tasks[&generated.source_template];
        assert_eq!(generated.task.metadata, source.metadata);
        assert_eq!(generated.task.repeat_counts, source.repeat_counts);
    }
    lowered.validate().unwrap();
}

#[test]
fn zero_extra_quality_still_lowers_a_conditional_without_generated_work() {
    let mut config = serde_json::to_value(quality_config()).unwrap();
    config["runtime"]["quality"]["target_confidence"] = json!(0.5);
    config["runtime"]["quality"]["size_penalty_alpha"] = json!(0.0);
    let config = serde_json::from_value(config).unwrap();
    let lowered = lower_native_jobs(&config, vec![zero_extra_quality_job(62)]).unwrap();
    let source = &lowered.source_catalog.jobs[&JobId(62)];
    let quality = source.quality_load_shedding.as_ref().unwrap();
    assert_eq!(quality.decision.extra_reads, 0);
    assert!(quality.decision.generated_tasks.is_empty());
    assert!(lowered.source_catalog.quality_generated_tasks.is_empty());

    let NodeTemplate::Sequence(shed) = lowered.program.template(quality.shed_branch).unwrap()
    else {
        panic!("zero-extra shed branch must remain explicit")
    };
    assert!(shed.children.is_empty());
    let NodeTemplate::Sequence(execute) = lowered.program.template(quality.execute_branch).unwrap()
    else {
        panic!("zero-extra execute branch must remain explicit")
    };
    assert!(!execute.children.is_empty());
    lowered.validate().unwrap();
}

#[test]
fn quality_probe_is_execute_only_and_post_dqc_continuation_is_shared() {
    let lowered = lower_native_jobs(
        &quality_config(),
        vec![probe_and_continuation_quality_job(63)],
    )
    .unwrap();
    let source = &lowered.source_catalog.jobs[&JobId(63)];
    let quality = source.quality_load_shedding.as_ref().unwrap();
    assert_eq!(
        quality.decision.first_pending_pre_dqc_probe,
        Some(source.tasks[7])
    );
    assert_eq!(quality.decision.send_dqc, source.tasks[10]);
    assert_eq!(quality.decision.dqc_controller, source.tasks[11]);
    assert_eq!(quality.decision.dqc_service, source.tasks[12]);
    let lifecycle = lowered
        .program
        .dqc_lifecycle(quality.decision.dqc_service)
        .unwrap();

    let NodeTemplate::Sequence(execute) = lowered.program.template(quality.execute_branch).unwrap()
    else {
        panic!("quality execute branch must be a sequence")
    };
    assert_eq!(
        execute.children,
        vec![
            source.tasks[6],
            source.tasks[7],
            source.tasks[8],
            source.tasks[9],
            source.tasks[10],
            source.tasks[11],
            lifecycle.acquire,
            source.tasks[12],
            lifecycle.release,
            source.tasks[13],
        ]
    );
    let NodeTemplate::Sequence(shed) = lowered.program.template(quality.shed_branch).unwrap()
    else {
        panic!("quality shed branch must be a sequence")
    };
    let mut expected_shed = quality.decision.generated_tasks.clone();
    expected_shed.push(source.tasks[13]);
    assert_eq!(shed.children, expected_shed);

    let mut drift = lowered.clone();
    let generated = quality.decision.generated_tasks[0];
    drift
        .source_catalog
        .quality_generated_tasks
        .get_mut(&generated)
        .unwrap()
        .source_template = source.tasks[3];
    assert!(drift.validate().is_err());
    lowered.validate().unwrap();
}
