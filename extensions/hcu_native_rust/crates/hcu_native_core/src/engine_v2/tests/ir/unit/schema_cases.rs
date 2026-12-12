use super::*;

#[test]
fn probability_uses_exact_checked_units_and_ratios() {
    assert_eq!(Probability::DENOMINATOR, 1_000_000_000_000);
    assert_eq!(Probability::from_units(7).unwrap().units(), 7);
    assert_eq!(
        Probability::from_ratio(1, 4).unwrap().units(),
        Probability::DENOMINATOR / 4
    );
    assert!(Probability::from_units(Probability::DENOMINATOR + 1).is_err());
    assert!(Probability::from_ratio(1, 0).is_err());
    assert!(Probability::from_ratio(1, 3).is_err());
    assert!(Probability::from_ratio(u64::MAX, 1).is_err());
}

#[test]
fn probability_accepts_exact_wide_u64_ratios() {
    assert_eq!(
        Probability::from_ratio(u64::MAX, u64::MAX).unwrap().units(),
        Probability::DENOMINATOR
    );
    assert_eq!(
        Probability::from_ratio((u64::MAX - 1) / 2, u64::MAX - 1)
            .unwrap()
            .units(),
        Probability::DENOMINATOR / 2
    );
}

#[test]
fn keyed_random_partitions_require_one_exact_weight_per_branch() {
    let child_a = TemplateId(1);
    let child_b = TemplateId(2);
    let denominator = Probability::DENOMINATOR;

    for weights in [
        vec![],
        vec![denominator / 2],
        vec![denominator / 2, denominator / 2 - 1],
        vec![denominator / 2, denominator / 2 + 1],
    ] {
        assert!(ConditionalTemplate::with_resolver(
            vec![child_a, child_b],
            random_resolver(11, &weights),
        )
        .is_err());
    }

    assert!(ConditionalTemplate::with_resolver(
        vec![child_a, child_b],
        random_resolver(11, &[denominator / 2, denominator / 2]),
    )
    .is_ok());
}

#[test]
fn dynamic_template_insertion_and_replacement_are_transactional() {
    let id = TemplateId(1);
    let original = operation("original");
    let mut program = Program::new();
    program.insert(id, original.clone()).unwrap();
    let before = program.normalized_signature();

    let malformed = NodeTemplate::Conditional(ConditionalTemplate {
        branches: vec![TemplateId(2), TemplateId(3)],
        resolver: Some(random_resolver(3, &[Probability::DENOMINATOR])),
    });
    assert!(program.insert(TemplateId(3), malformed.clone()).is_err());
    assert_eq!(program.normalized_signature(), before);
    assert_eq!(program.template(id).unwrap(), &original);

    assert!(program.replace(id, malformed).is_err());
    assert_eq!(program.normalized_signature(), before);
    assert_eq!(program.template(id).unwrap(), &original);
}

#[test]
fn malformed_cutting_spawn_insertion_is_transactional() {
    let child = TemplateId(1);
    let malformed_id = TemplateId(2);
    let mut program = Program::new();
    program.insert(child, operation("child")).unwrap();
    let before = program.clone();
    let before_signature = program.normalized_signature();
    let malformed = NodeTemplate::Spawn(SpawnTemplate {
        child,
        count: Some(3),
        spec: Some(SpawnSpec::CuttingFragments {
            count: 3,
            max_in_flight: 2,
        }),
    });

    assert!(program.insert(malformed_id, malformed).is_err());
    assert!(program.template(malformed_id).is_err());
    assert_eq!(program.normalized_signature(), before_signature);
    assert_eq!(program, before);
}

#[test]
fn malformed_cutting_spawn_replacement_is_transactional() {
    let id = TemplateId(1);
    let original = operation("original");
    let mut program = Program::new();
    program.insert(id, original.clone()).unwrap();
    let before = program.clone();
    let before_signature = program.normalized_signature();
    let malformed = NodeTemplate::Spawn(SpawnTemplate {
        child: id,
        count: Some(3),
        spec: Some(SpawnSpec::CuttingFragments {
            count: 3,
            max_in_flight: 2,
        }),
    });

    assert!(program.replace(id, malformed).is_err());
    assert_eq!(program.template(id).unwrap(), &original);
    assert_eq!(program.normalized_signature(), before_signature);
    assert_eq!(program, before);
}

#[test]
fn program_validation_closes_dynamic_branch_and_spawn_children() {
    let mut branch_program = Program::new();
    branch_program
        .insert(
            TemplateId(1),
            NodeTemplate::Conditional(
                ConditionalTemplate::with_resolver(
                    vec![TemplateId(2)],
                    BranchResolver::Deterministic { branch: 0 },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    branch_program.set_root(JobId(1), TemplateId(1)).unwrap();
    assert!(branch_program.validate().is_err());

    let mut spawn_program = Program::new();
    spawn_program
        .insert(
            TemplateId(1),
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    TemplateId(2),
                    SpawnSpec::CuttingFragments {
                        count: 2,
                        max_in_flight: 1,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    spawn_program.set_root(JobId(1), TemplateId(1)).unwrap();
    assert!(spawn_program.validate().is_err());
}

#[test]
fn dynamic_control_schema_fields_change_the_program_signature() {
    let denominator = Probability::DENOMINATOR;
    let signature = |conditional: ConditionalTemplate, spawn: SpawnTemplate| {
        let mut program = Program::new();
        program.insert(TemplateId(1), operation("left")).unwrap();
        program.insert(TemplateId(2), operation("right")).unwrap();
        program
            .insert(TemplateId(3), NodeTemplate::Conditional(conditional))
            .unwrap();
        program
            .insert(TemplateId(4), NodeTemplate::Spawn(spawn))
            .unwrap();
        program.normalized_signature()
    };
    let conditional = |resolver| {
        ConditionalTemplate::with_resolver(vec![TemplateId(1), TemplateId(2)], resolver).unwrap()
    };
    let spawn = |count, max_in_flight| {
        SpawnTemplate::with_spec(
            TemplateId(1),
            SpawnSpec::CuttingFragments {
                count,
                max_in_flight,
            },
        )
        .unwrap()
    };
    let adaptive = |site, threshold, inclusive| {
        conditional(BranchResolver::Adaptive {
            site: DecisionSiteId(site),
            predicate: AdaptivePredicate::QualityThreshold {
                threshold: Probability::from_units(threshold).unwrap(),
                inclusive,
            },
        })
    };

    let baseline = signature(
        conditional(random_resolver(7, &[denominator / 2, denominator / 2])),
        spawn(3, 2),
    );
    assert_ne!(
        baseline,
        signature(
            conditional(random_resolver(8, &[denominator / 2, denominator / 2])),
            spawn(3, 2),
        )
    );
    assert_ne!(
        signature(
            conditional(BranchResolver::Deterministic { branch: 0 }),
            spawn(3, 2),
        ),
        signature(
            conditional(BranchResolver::Deterministic { branch: 1 }),
            spawn(3, 2),
        )
    );
    assert_ne!(
        baseline,
        signature(
            conditional(random_resolver(
                7,
                &[denominator / 2 - 1, denominator / 2 + 1]
            )),
            spawn(3, 2),
        )
    );
    let adaptive_baseline = signature(adaptive(7, 4, true), spawn(3, 2));
    assert_ne!(baseline, adaptive_baseline);
    assert_ne!(
        adaptive_baseline,
        signature(adaptive(8, 4, true), spawn(3, 2))
    );
    assert_ne!(
        adaptive_baseline,
        signature(adaptive(7, 5, true), spawn(3, 2))
    );
    assert_ne!(
        adaptive_baseline,
        signature(adaptive(7, 4, false), spawn(3, 2))
    );
    assert_ne!(
        adaptive_baseline,
        signature(
            conditional(BranchResolver::Deterministic { branch: 0 }),
            spawn(3, 2),
        )
    );
    assert_ne!(
        baseline,
        signature(
            conditional(random_resolver(7, &[denominator / 2, denominator / 2])),
            spawn(4, 2),
        )
    );
    assert_ne!(
        baseline,
        signature(
            conditional(random_resolver(7, &[denominator / 2, denominator / 2])),
            spawn(3, 1),
        )
    );
}

#[test]
fn adaptive_and_cutting_schemas_have_exact_boolean_and_window_domains() {
    assert!(ConditionalTemplate::with_resolver(
        vec![TemplateId(1)],
        BranchResolver::Adaptive {
            site: DecisionSiteId(1),
            predicate: AdaptivePredicate::QualityThreshold {
                threshold: Probability::from_units(1).unwrap(),
                inclusive: true,
            },
        },
    )
    .is_err());
    assert!(ConditionalTemplate::with_resolver(
        vec![TemplateId(1), TemplateId(2), TemplateId(3)],
        BranchResolver::Adaptive {
            site: DecisionSiteId(1),
            predicate: AdaptivePredicate::QualityThreshold {
                threshold: Probability::from_units(1).unwrap(),
                inclusive: true,
            },
        },
    )
    .is_err());
    for spec in [
        SpawnSpec::CuttingFragments {
            count: 0,
            max_in_flight: 1,
        },
        SpawnSpec::CuttingFragments {
            count: 1,
            max_in_flight: 0,
        },
        SpawnSpec::CuttingFragments {
            count: 1,
            max_in_flight: 2,
        },
    ] {
        assert!(SpawnTemplate::with_spec(TemplateId(1), spec).is_err());
    }
}

#[test]
fn deterministic_resolver_rejects_empty_and_upper_bound_branches() {
    assert!(ConditionalTemplate::with_resolver(
        Vec::new(),
        BranchResolver::Deterministic { branch: 0 },
    )
    .is_err());
    assert!(ConditionalTemplate::with_resolver(
        vec![TemplateId(1)],
        BranchResolver::Deterministic { branch: 1 },
    )
    .is_err());
    assert!(ConditionalTemplate::with_resolver(
        vec![TemplateId(1)],
        BranchResolver::Deterministic { branch: 0 },
    )
    .is_ok());
}
