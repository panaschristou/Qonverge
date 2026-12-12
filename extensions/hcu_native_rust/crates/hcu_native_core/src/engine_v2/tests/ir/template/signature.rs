use super::*;
use crate::engine_v2::foundation::{ids::CohortId, limits::MaterializationLimits};
use crate::engine_v2::resource::RoutePolicy;

const TEST_OPERATION: TemplateId = TemplateId(1);
const TEST_ACQUIRE: TemplateId = TemplateId(2);
const TEST_SERVICE: TemplateId = TemplateId(3);
const TEST_RELEASE: TemplateId = TemplateId(4);
const TEST_DEVICE: ResourceId = ResourceId(7);

fn revision_ready_program() -> (Program, DqcOwnershipLifecycle) {
    let ownership = OwnershipTemplate::DqcExclusive {
        device: TEST_DEVICE,
        qubits: 5,
    };
    let dqc_scheduling = OperationScheduling {
        resource: ResourceClass::Dqc,
        ..OperationScheduling::default()
    };
    let mut program = Program::new();
    program
        .insert(
            TEST_OPERATION,
            NodeTemplate::Operation(OperationTemplate::new("root", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(
            TEST_ACQUIRE,
            NodeTemplate::Acquire(AcquireTemplate {
                ownership: ownership.clone(),
            }),
        )
        .unwrap();
    program
        .insert(
            TEST_SERVICE,
            NodeTemplate::Operation(
                OperationTemplate::new("service", WorkAmount::new(2))
                    .with_scheduling(dqc_scheduling),
            ),
        )
        .unwrap();
    program
        .insert(
            TEST_RELEASE,
            NodeTemplate::Release(ReleaseTemplate { ownership }),
        )
        .unwrap();
    program.set_root(JobId(1), TEST_OPERATION).unwrap();
    (
        program,
        DqcOwnershipLifecycle {
            acquire: TEST_ACQUIRE,
            services: vec![TEST_SERVICE],
            release: TEST_RELEASE,
        },
    )
}

#[test]
fn program_clone_is_allocation_free_and_mutations_remain_isolated() {
    let (program, _) = revision_ready_program();
    let original_signature = program.normalized_signature();
    let before = crate::test_allocator::snapshot();

    let mut cloned = std::hint::black_box(program.clone());

    let clone_allocation = crate::test_allocator::snapshot().delta_since(before);
    assert_eq!(clone_allocation.allocated_bytes, 0, "{clone_allocation:?}");
    assert_eq!(clone_allocation.allocation_calls, 0, "{clone_allocation:?}");
    assert_eq!(cloned.normalized_signature(), original_signature);

    let added = TemplateId(100);
    cloned
        .insert(
            added,
            NodeTemplate::Operation(OperationTemplate::new("clone-only", WorkAmount::new(3))),
        )
        .unwrap();

    assert!(program.template(added).is_err());
    assert!(cloned.template(added).is_ok());
    assert_eq!(program.normalized_signature(), original_signature);
    assert_ne!(cloned.normalized_signature(), original_signature);
}

#[test]
fn program_storage_certificate_covers_every_store_authority_and_revision() {
    let (program, _) = revision_ready_program();
    let cloned = program.clone();

    assert!(program.shares_canonical_storage_with(&cloned));
    assert!(program.has_same_normalized_semantics(&cloned));

    macro_rules! assert_detached_store_is_not_certified {
        ($field:ident) => {{
            let mut detached = program.clone();
            detached.$field = (*detached.$field).clone().into();
            assert!(
                !program.shares_canonical_storage_with(&detached),
                "{} was omitted from the storage certificate",
                stringify!($field)
            );
            assert_eq!(
                program.normalized_signature(),
                detached.normalized_signature(),
                "detaching storage alone must not change semantics"
            );
            assert!(
                program.has_same_normalized_semantics(&detached),
                "normalized-signature fallback must preserve semantic equivalence"
            );
        }};
    }

    assert_detached_store_is_not_certified!(templates);
    assert_detached_store_is_not_certified!(roots);
    assert_detached_store_is_not_certified!(acquire_eligibility);
    assert_detached_store_is_not_certified!(dqc_lifecycles);
    assert_detached_store_is_not_certified!(qec_processes);
    assert_detached_store_is_not_certified!(qec_phases);
    assert_detached_store_is_not_certified!(qec_dqc_rounds);

    let mut different_authority = program.clone();
    different_authority.planning_authority_binding = Some(PlanningAuthority::Disabled);
    assert!(!program.shares_canonical_storage_with(&different_authority));
    assert!(!program.has_same_normalized_semantics(&different_authority));

    let mut different_revision = program.clone();
    different_revision.revision += 1;
    assert!(!program.shares_canonical_storage_with(&different_revision));
    assert!(program.has_same_normalized_semantics(&different_revision));
}

#[test]
fn program_revision_advances_once_per_semantic_mutator_and_not_for_noops_or_errors() {
    let mut program = Program::new();
    assert_eq!(program.revision(), 0);

    program
        .bind_planning_authority(PlanningAuthority::Disabled)
        .unwrap();
    assert_eq!(program.revision(), 1);
    program
        .bind_planning_authority(PlanningAuthority::Disabled)
        .unwrap();
    assert_eq!(program.revision(), 1);

    program
        .insert(
            TEST_OPERATION,
            NodeTemplate::Operation(OperationTemplate::new("root", WorkAmount::new(1))),
        )
        .unwrap();
    assert_eq!(program.revision(), 2);
    assert!(program
        .insert(
            TEST_OPERATION,
            NodeTemplate::Operation(OperationTemplate::new("duplicate", WorkAmount::new(1))),
        )
        .is_err());
    assert_eq!(program.revision(), 2);

    program.set_root(JobId(1), TEST_OPERATION).unwrap();
    assert_eq!(program.revision(), 3);
    program.set_root(JobId(1), TEST_OPERATION).unwrap();
    assert_eq!(program.revision(), 3);

    let unchanged = program.template(TEST_OPERATION).unwrap().clone();
    program.replace(TEST_OPERATION, unchanged).unwrap();
    assert_eq!(program.revision(), 3);
    program
        .replace(
            TEST_OPERATION,
            NodeTemplate::Operation(OperationTemplate::new("changed", WorkAmount::new(2))),
        )
        .unwrap();
    assert_eq!(program.revision(), 4);

    let ownership = OwnershipTemplate::DqcExclusive {
        device: TEST_DEVICE,
        qubits: 5,
    };
    program
        .insert(
            TEST_ACQUIRE,
            NodeTemplate::Acquire(AcquireTemplate {
                ownership: ownership.clone(),
            }),
        )
        .unwrap();
    let before_eligibility = program.revision();
    let eligibility = ResourceEligibility::SameBase {
        base: "dqc".to_string(),
        candidates: vec![TEST_DEVICE, ResourceId(8)],
        sticky: true,
    };
    program
        .set_acquire_eligibility(TEST_ACQUIRE, eligibility.clone())
        .unwrap();
    assert_eq!(program.revision(), before_eligibility + 1);
    program
        .set_acquire_eligibility(TEST_ACQUIRE, eligibility)
        .unwrap();
    assert_eq!(program.revision(), before_eligibility + 1);

    let dqc_scheduling = OperationScheduling {
        resource: ResourceClass::Dqc,
        ..OperationScheduling::default()
    };
    program
        .insert(
            TEST_SERVICE,
            NodeTemplate::Operation(
                OperationTemplate::new("service", WorkAmount::new(2))
                    .with_scheduling(dqc_scheduling),
            ),
        )
        .unwrap();
    program
        .insert(
            TEST_RELEASE,
            NodeTemplate::Release(ReleaseTemplate { ownership }),
        )
        .unwrap();
    let lifecycle = DqcOwnershipLifecycle {
        acquire: TEST_ACQUIRE,
        services: vec![TEST_SERVICE],
        release: TEST_RELEASE,
    };
    let before_lifecycle = program.revision();
    program.register_dqc_lifecycle(lifecycle.clone()).unwrap();
    assert_eq!(program.revision(), before_lifecycle + 1);
    assert!(program.register_dqc_lifecycle(lifecycle).is_err());
    assert_eq!(program.revision(), before_lifecycle + 1);
}

#[test]
fn every_program_revision_overflow_is_transactional() {
    let (baseline, lifecycle) = revision_ready_program();

    let assert_unchanged =
        |mut program: Program, mutate: &dyn Fn(&mut Program) -> Result<(), EngineV2Error>| {
            program.revision = u64::MAX;
            let before = program.clone();
            assert!(matches!(
                mutate(&mut program),
                Err(EngineV2Error::IdentityOverflow("program revision"))
            ));
            assert_eq!(program, before);
        };

    assert_unchanged(baseline.clone(), &|program| {
        program.bind_planning_authority(PlanningAuthority::Disabled)
    });
    assert_unchanged(baseline.clone(), &|program| {
        program.insert(
            TemplateId(99),
            NodeTemplate::Operation(OperationTemplate::new("new", WorkAmount::new(1))),
        )
    });
    assert_unchanged(baseline.clone(), &|program| {
        program
            .replace(
                TEST_OPERATION,
                NodeTemplate::Operation(OperationTemplate::new("replacement", WorkAmount::new(9))),
            )
            .map(|_| ())
    });
    assert_unchanged(baseline.clone(), &|program| {
        program.set_root(JobId(2), TEST_OPERATION)
    });
    assert_unchanged(baseline.clone(), &|program| {
        program.set_acquire_eligibility(
            TEST_ACQUIRE,
            ResourceEligibility::SameBase {
                base: "dqc".to_string(),
                candidates: vec![TEST_DEVICE, ResourceId(8)],
                sticky: true,
            },
        )
    });
    assert_unchanged(baseline, &|program| {
        program.register_dqc_lifecycle(lifecycle.clone())
    });
}

fn quality_load_shedding_decision() -> QualityLoadSheddingDecision {
    QualityLoadSheddingDecision {
        extra_reads: 2,
        size_gate_exceeded: false,
        relative_amplification_gate_exceeded: false,
        time_advantage_factor_bits: 1.5_f64.to_bits(),
        generated_tasks: vec![
            TemplateId(10),
            TemplateId(11),
            TemplateId(12),
            TemplateId(13),
        ],
        first_pending_pre_dqc_probe: Some(TemplateId(17)),
        send_dqc: TemplateId(14),
        dqc_controller: TemplateId(15),
        dqc_service: TemplateId(16),
    }
}

fn quality_resolver(decision: QualityLoadSheddingDecision) -> BranchResolver {
    BranchResolver::Adaptive {
        site: DecisionSiteId(9),
        predicate: AdaptivePredicate::QualityLoadShedding(decision),
    }
}

#[test]
fn keyed_random_validation_checks_the_partition_sum_for_overflow() {
    let resolver = BranchResolver::KeyedRandom {
        site: DecisionSiteId(1),
        probabilities: vec![Probability(u64::MAX), Probability(1)],
    };

    assert!(resolver.validate(2).is_err());
}

#[test]
fn quality_load_shedding_predicate_rejects_intrinsic_corruption() {
    let valid = quality_load_shedding_decision();
    assert!(quality_resolver(valid.clone()).validate(2).is_ok());
    assert!(quality_resolver(valid.clone()).validate(1).is_err());

    let mut invalid = valid.clone();
    invalid.time_advantage_factor_bits = 0.0_f64.to_bits();
    assert!(quality_resolver(invalid).validate(2).is_err());

    let mut invalid = valid.clone();
    invalid.time_advantage_factor_bits = f64::INFINITY.to_bits();
    assert!(quality_resolver(invalid).validate(2).is_err());

    let mut invalid = valid.clone();
    invalid.extra_reads = 0;
    assert!(quality_resolver(invalid).validate(2).is_err());

    let mut invalid = valid.clone();
    invalid.generated_tasks.clear();
    assert!(quality_resolver(invalid).validate(2).is_err());

    let mut invalid = valid.clone();
    invalid.generated_tasks.pop();
    assert!(quality_resolver(invalid).validate(2).is_err());

    let mut invalid = valid.clone();
    invalid.generated_tasks[3] = invalid.generated_tasks[0];
    assert!(quality_resolver(invalid).validate(2).is_err());

    let mut invalid = valid.clone();
    invalid.dqc_service = invalid.send_dqc;
    assert!(quality_resolver(invalid).validate(2).is_err());

    let mut invalid = valid;
    invalid.first_pending_pre_dqc_probe = Some(invalid.generated_tasks[0]);
    assert!(quality_resolver(invalid).validate(2).is_err());

    let mut no_reads = quality_load_shedding_decision();
    no_reads.extra_reads = 0;
    no_reads.generated_tasks.clear();
    assert!(quality_resolver(no_reads).validate(2).is_ok());
}

#[test]
fn quality_load_shedding_signature_covers_every_payload_field() {
    let baseline = quality_load_shedding_decision();
    let mut baseline_bytes = Vec::new();
    quality_resolver(baseline.clone()).append_signature(&mut baseline_bytes);

    let mut mutations = Vec::new();
    let mut changed = baseline.clone();
    changed.extra_reads += 1;
    mutations.push(changed);
    let mut changed = baseline.clone();
    changed.size_gate_exceeded = true;
    mutations.push(changed);
    let mut changed = baseline.clone();
    changed.relative_amplification_gate_exceeded = true;
    mutations.push(changed);
    let mut changed = baseline.clone();
    changed.time_advantage_factor_bits = 2.0_f64.to_bits();
    mutations.push(changed);
    let mut changed = baseline.clone();
    changed.generated_tasks[0] = TemplateId(18);
    mutations.push(changed);
    let mut changed = baseline.clone();
    changed.generated_tasks.swap(0, 1);
    mutations.push(changed);
    let mut changed = baseline.clone();
    changed.first_pending_pre_dqc_probe = None;
    mutations.push(changed);
    let mut changed = baseline.clone();
    changed.first_pending_pre_dqc_probe = Some(TemplateId(18));
    mutations.push(changed);
    let mut changed = baseline.clone();
    changed.send_dqc = TemplateId(18);
    mutations.push(changed);
    let mut changed = baseline.clone();
    changed.dqc_controller = TemplateId(18);
    mutations.push(changed);
    let mut changed = baseline;
    changed.dqc_service = TemplateId(18);
    mutations.push(changed);

    for mutation in mutations {
        let mut bytes = Vec::new();
        quality_resolver(mutation).append_signature(&mut bytes);
        assert_ne!(bytes, baseline_bytes);
    }
}

#[test]
fn program_validation_rejects_conflicting_cutting_spawn_counts() {
    let child = TemplateId(1);
    let spawn = TemplateId(2);
    let program = Program {
        templates: BTreeMap::from([
            (
                child,
                NodeTemplate::Operation(OperationTemplate::new("child", WorkAmount::new(1))),
            ),
            (
                spawn,
                NodeTemplate::Spawn(SpawnTemplate {
                    child,
                    count: Some(3),
                    spec: Some(SpawnSpec::CuttingFragments {
                        count: 3,
                        max_in_flight: 2,
                    }),
                }),
            ),
        ])
        .into(),
        ..Program::new()
    };

    assert!(program.validate().is_err());
}

#[test]
fn resolver_signature_pins_deterministic_and_adaptive_layouts() {
    let mut deterministic = Vec::new();
    BranchResolver::Deterministic { branch: 1 }.append_signature(&mut deterministic);
    let mut expected_deterministic = vec![0];
    expected_deterministic.extend_from_slice(&1_u32.to_le_bytes());
    assert_eq!(deterministic, expected_deterministic);

    let mut adaptive = Vec::new();
    BranchResolver::Adaptive {
        site: DecisionSiteId(7),
        predicate: AdaptivePredicate::QualityThreshold {
            threshold: Probability::from_units(4).unwrap(),
            inclusive: true,
        },
    }
    .append_signature(&mut adaptive);
    let mut expected_adaptive = vec![2];
    expected_adaptive.extend_from_slice(&7_u64.to_le_bytes());
    expected_adaptive.push(0);
    expected_adaptive.extend_from_slice(&4_u64.to_le_bytes());
    expected_adaptive.push(1);
    assert_eq!(adaptive, expected_adaptive);
    assert_ne!(adaptive, deterministic);
}

#[test]
fn program_signature_encodes_templates_and_roots_with_binary_tags() {
    let mut program = Program::new();
    program
        .insert(
            TemplateId(2),
            NodeTemplate::Operation(OperationTemplate::new("x", WorkAmount::new(9))),
        )
        .unwrap();
    program.set_root(JobId(4), TemplateId(2)).unwrap();
    let mut actual = Vec::new();
    program.append_signature(&mut actual);
    let mut expected = b"PRG9".to_vec();
    expected.extend_from_slice(&1_u64.to_le_bytes());
    expected.extend_from_slice(&2_u32.to_le_bytes());
    expected.push(0);
    expected.extend_from_slice(&1_u64.to_le_bytes());
    expected.extend_from_slice(b"x");
    expected.extend_from_slice(&9_u128.to_le_bytes());
    OperationScheduling::default().append_signature(&mut expected);
    expected.push(0);
    expected.extend_from_slice(&1_u64.to_le_bytes());
    expected.extend_from_slice(&4_i64.to_le_bytes());
    expected.extend_from_slice(&2_u32.to_le_bytes());
    expected.extend_from_slice(&0_u64.to_le_bytes());
    expected.extend_from_slice(&0_u64.to_le_bytes());
    expected.extend_from_slice(&0_u64.to_le_bytes());

    assert_eq!(actual, expected);
}

#[test]
fn operation_scheduling_signature_pins_the_ops2_layout() {
    let mut actual = Vec::new();
    OperationScheduling::default().append_signature(&mut actual);

    let mut expected = b"OPS2".to_vec();
    expected.extend_from_slice(&0_u64.to_le_bytes());
    expected.push(0);
    expected.extend_from_slice(&0_u128.to_le_bytes());
    expected.push(6);
    expected.push(0);
    expected.extend_from_slice(&0_u128.to_le_bytes());
    expected.extend_from_slice(&0_u128.to_le_bytes());
    expected.push(0);
    expected.push(0);
    expected.extend_from_slice(&0_u64.to_le_bytes());
    expected.push(0);

    assert_eq!(actual, expected);
}

#[test]
fn every_node_variant_matches_the_frozen_prg9_fixture_and_bounded_paths() {
    let ownership = OwnershipTemplate::DqcCohort {
        device: ResourceId(7),
        cohort: CohortId(9),
        qubits: 5,
    };
    let partition = OperationIterationPartition::dqc(3).unwrap();
    let mut program = Program {
        templates: BTreeMap::from([
            (
                TemplateId(1),
                NodeTemplate::Operation(
                    OperationTemplate::new("op", WorkAmount::new(9))
                        .with_iteration_partition(partition)
                        .unwrap(),
                ),
            ),
            (
                TemplateId(2),
                NodeTemplate::Sequence(SequenceTemplate::new(vec![TemplateId(1), TemplateId(3)])),
            ),
            (
                TemplateId(3),
                NodeTemplate::Fork(ForkTemplate {
                    children: vec![TemplateId(1), TemplateId(2)],
                    join: TemplateId(4),
                }),
            ),
            (
                TemplateId(4),
                NodeTemplate::Join(JoinTemplate {
                    expected_children: 2,
                }),
            ),
            (
                TemplateId(5),
                NodeTemplate::Loop(LoopTemplate::new(TemplateId(1), 7)),
            ),
            (
                TemplateId(6),
                NodeTemplate::Conditional(
                    ConditionalTemplate::with_resolver(
                        vec![TemplateId(1), TemplateId(2)],
                        BranchResolver::Deterministic { branch: 1 },
                    )
                    .unwrap(),
                ),
            ),
            (
                TemplateId(7),
                NodeTemplate::Retry(RetryTemplate {
                    body: TemplateId(1),
                    max_attempts: 3,
                }),
            ),
            (
                TemplateId(8),
                NodeTemplate::Spawn(SpawnTemplate {
                    child: TemplateId(1),
                    count: Some(5),
                    spec: None,
                }),
            ),
            (
                TemplateId(9),
                NodeTemplate::Barrier(BarrierTemplate { participants: 4 }),
            ),
            (
                TemplateId(10),
                NodeTemplate::Window(WindowTemplate {
                    body: TemplateId(1),
                    count: 5,
                    max_in_flight: 2,
                }),
            ),
            (
                TemplateId(11),
                NodeTemplate::Transfer(TransferTemplate {
                    stage: "SEND_DQC".to_string(),
                    source: ResourceId(2),
                    destination: ResourceId(3),
                    payload_bytes: 99,
                    route_policy: RoutePolicy::ShortestPathLatency,
                    duration_override: None,
                    persistent_output_buffer: Some(ResourceId(4)),
                }),
            ),
            (
                TemplateId(12),
                NodeTemplate::Acquire(AcquireTemplate {
                    ownership: ownership.clone(),
                }),
            ),
            (
                TemplateId(13),
                NodeTemplate::Release(ReleaseTemplate { ownership }),
            ),
        ])
        .into(),
        roots: BTreeMap::from([(JobId(4), TemplateId(2))]).into(),
        acquire_eligibility: BTreeMap::from([(
            TemplateId(12),
            ResourceEligibility::SameBase {
                base: "dqc".to_string(),
                candidates: vec![ResourceId(7), ResourceId(8)],
                sticky: true,
            },
        )])
        .into(),
        dqc_lifecycles: BTreeMap::from([(
            TemplateId(12),
            DqcOwnershipLifecycle {
                acquire: TemplateId(12),
                services: vec![TemplateId(1)],
                release: TemplateId(13),
            },
        )])
        .into(),
        qec_processes: BTreeMap::new().into(),
        qec_phases: BTreeMap::new().into(),
        qec_dqc_rounds: BTreeMap::new().into(),
        planning_authority_binding: Some(PlanningAuthority::Disabled),
        revision: 999,
    };

    // PRG9 extends PRG8 with semantic transfer stages and duration authority.
    let mut expected = b"PRG9".to_vec();
    expected.extend_from_slice(&13_u64.to_le_bytes());
    expected.extend_from_slice(&1_u32.to_le_bytes());
    expected.push(0);
    expected.extend_from_slice(&2_u64.to_le_bytes());
    expected.extend_from_slice(b"op");
    expected.extend_from_slice(&9_u128.to_le_bytes());
    OperationScheduling::default().append_signature(&mut expected);
    expected.push(1);
    expected.extend_from_slice(&3_u64.to_le_bytes());
    expected.extend_from_slice(&[1, 1, 1, 0]);
    expected.extend_from_slice(&2_u32.to_le_bytes());
    expected.push(1);
    expected.extend_from_slice(&2_u64.to_le_bytes());
    expected.extend_from_slice(&1_u32.to_le_bytes());
    expected.extend_from_slice(&3_u32.to_le_bytes());
    expected.extend_from_slice(&3_u32.to_le_bytes());
    expected.push(2);
    expected.extend_from_slice(&2_u64.to_le_bytes());
    expected.extend_from_slice(&1_u32.to_le_bytes());
    expected.extend_from_slice(&2_u32.to_le_bytes());
    expected.extend_from_slice(&4_u32.to_le_bytes());
    expected.extend_from_slice(&4_u32.to_le_bytes());
    expected.push(3);
    expected.extend_from_slice(&2_u32.to_le_bytes());
    expected.extend_from_slice(&5_u32.to_le_bytes());
    expected.push(4);
    expected.extend_from_slice(&1_u32.to_le_bytes());
    expected.push(0);
    expected.extend_from_slice(&7_u64.to_le_bytes());
    expected.extend_from_slice(&6_u32.to_le_bytes());
    expected.push(5);
    expected.extend_from_slice(&2_u64.to_le_bytes());
    expected.extend_from_slice(&1_u32.to_le_bytes());
    expected.extend_from_slice(&2_u32.to_le_bytes());
    expected.push(1);
    expected.push(0);
    expected.extend_from_slice(&1_u32.to_le_bytes());
    expected.extend_from_slice(&7_u32.to_le_bytes());
    expected.push(6);
    expected.extend_from_slice(&1_u32.to_le_bytes());
    expected.extend_from_slice(&3_u32.to_le_bytes());
    expected.extend_from_slice(&8_u32.to_le_bytes());
    expected.push(7);
    expected.extend_from_slice(&1_u32.to_le_bytes());
    expected.push(1);
    expected.extend_from_slice(&5_u64.to_le_bytes());
    expected.push(0);
    expected.extend_from_slice(&9_u32.to_le_bytes());
    expected.push(8);
    expected.extend_from_slice(&4_u32.to_le_bytes());
    expected.extend_from_slice(&10_u32.to_le_bytes());
    expected.push(9);
    expected.extend_from_slice(&1_u32.to_le_bytes());
    expected.extend_from_slice(&5_u64.to_le_bytes());
    expected.extend_from_slice(&2_u32.to_le_bytes());
    expected.extend_from_slice(&11_u32.to_le_bytes());
    expected.push(10);
    expected.extend_from_slice(&8_u64.to_le_bytes());
    expected.extend_from_slice(b"SEND_DQC");
    expected.extend_from_slice(&2_u32.to_le_bytes());
    expected.extend_from_slice(&3_u32.to_le_bytes());
    expected.extend_from_slice(&99_u64.to_le_bytes());
    expected.push(0);
    expected.push(0);
    expected.push(1);
    expected.extend_from_slice(&4_u32.to_le_bytes());
    for (template, tag) in [(12_u32, 11_u8), (13_u32, 12_u8)] {
        expected.extend_from_slice(&template.to_le_bytes());
        expected.push(tag);
        expected.push(1);
        expected.extend_from_slice(&7_u32.to_le_bytes());
        expected.extend_from_slice(&5_u32.to_le_bytes());
        expected.push(1);
        expected.extend_from_slice(&9_u64.to_le_bytes());
    }
    expected.extend_from_slice(&1_u64.to_le_bytes());
    expected.extend_from_slice(&4_i64.to_le_bytes());
    expected.extend_from_slice(&2_u32.to_le_bytes());
    expected.extend_from_slice(&1_u64.to_le_bytes());
    expected.extend_from_slice(&12_u32.to_le_bytes());
    expected.push(2);
    expected.extend_from_slice(&3_u64.to_le_bytes());
    expected.extend_from_slice(b"dqc");
    expected.extend_from_slice(&2_u64.to_le_bytes());
    expected.extend_from_slice(&7_u32.to_le_bytes());
    expected.extend_from_slice(&8_u32.to_le_bytes());
    expected.push(1);
    expected.extend_from_slice(&1_u64.to_le_bytes());
    expected.extend_from_slice(&12_u32.to_le_bytes());
    expected.extend_from_slice(&12_u32.to_le_bytes());
    expected.extend_from_slice(&1_u64.to_le_bytes());
    expected.extend_from_slice(&1_u32.to_le_bytes());
    expected.extend_from_slice(&13_u32.to_le_bytes());
    expected.extend_from_slice(&0_u64.to_le_bytes());
    expected.extend_from_slice(b"PLB1PLN1");
    expected.push(0);

    assert_eq!(program.normalized_signature(), expected);
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let bounded = program.bounded_normalized_signature(&context).unwrap();
    assert_eq!(bounded.as_ref(), expected.as_slice());
    program
        .verify_normalized_signature(expected.as_slice(), &context)
        .unwrap();
    let mut corrupted = expected.clone();
    *corrupted.last_mut().unwrap() ^= 1;
    assert!(program
        .verify_normalized_signature(corrupted.as_slice(), &context)
        .is_err());

    program.revision = 1_000;
    assert_eq!(program.normalized_signature(), expected);
}

#[test]
fn program_signature_pins_the_prg9_dynamic_control_layout() {
    let conditional = ConditionalTemplate::with_resolver(
        vec![TemplateId(9)],
        BranchResolver::KeyedRandom {
            site: DecisionSiteId(7),
            probabilities: vec![Probability::from_units(Probability::DENOMINATOR).unwrap()],
        },
    )
    .unwrap();
    let spawn = SpawnTemplate::with_spec(
        TemplateId(10),
        SpawnSpec::CuttingFragments {
            count: 3,
            max_in_flight: 2,
        },
    )
    .unwrap();
    let mut program = Program::new();
    program
        .insert(TemplateId(2), NodeTemplate::Conditional(conditional))
        .unwrap();
    program
        .insert(TemplateId(3), NodeTemplate::Spawn(spawn))
        .unwrap();

    let mut expected = b"PRG9".to_vec();
    expected.extend_from_slice(&2_u64.to_le_bytes());
    expected.extend_from_slice(&2_u32.to_le_bytes());
    expected.push(5);
    expected.extend_from_slice(&1_u64.to_le_bytes());
    expected.extend_from_slice(&9_u32.to_le_bytes());
    expected.push(1);
    expected.push(1);
    expected.extend_from_slice(&7_u64.to_le_bytes());
    expected.extend_from_slice(&1_u64.to_le_bytes());
    expected.extend_from_slice(&Probability::DENOMINATOR.to_le_bytes());
    expected.extend_from_slice(&3_u32.to_le_bytes());
    expected.push(7);
    expected.extend_from_slice(&10_u32.to_le_bytes());
    expected.push(0);
    expected.push(1);
    expected.push(0);
    expected.extend_from_slice(&3_u64.to_le_bytes());
    expected.extend_from_slice(&2_u32.to_le_bytes());
    expected.extend_from_slice(&0_u64.to_le_bytes());
    expected.extend_from_slice(&0_u64.to_le_bytes());
    expected.extend_from_slice(&0_u64.to_le_bytes());
    expected.extend_from_slice(&0_u64.to_le_bytes());

    assert_eq!(program.normalized_signature(), expected);
}
