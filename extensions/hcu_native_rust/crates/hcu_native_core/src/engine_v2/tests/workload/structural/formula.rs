use super::*;
use crate::engine_v2::foundation::limits::{ConstructionContext, MaterializationLimits};
use crate::engine_v2::{
    BranchChoice, CandidateClass, CapacityVector, ConditionalTemplate, CursorState, DurationTick,
    InstanceId, InstanceIdAllocator, InstanceRange, LoopTemplate, MaterializationBlock,
    OperationIterationPartition, OperationScheduling, OperationTemplate, ResourceClass,
    ResourceDemand, ResourceEligibility, ResourceId, RetryTemplate, SequenceId, SequenceRange,
    SequenceTemplate, SpawnSpec, SpawnTemplate, WorkAmount,
};

#[derive(Default)]
struct TestIds {
    next: u64,
}

impl InstanceIdAllocator for TestIds {
    fn allocate_instance(&mut self) -> Result<InstanceId, EngineV2Error> {
        let id = InstanceId(self.next);
        self.next = self
            .next
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("test instance identity"))?;
        Ok(id)
    }
}

fn nested_billion_member_program() -> (Program, JobId, TemplateId, TemplateId) {
    let job = JobId(7);
    let leaf = TemplateId(1);
    let spawn = TemplateId(2);
    let retry = TemplateId(3);
    let conditional = TemplateId(4);
    let loop_template = TemplateId(5);
    let root = TemplateId(6);
    let operation = OperationTemplate::new("partitioned-qec-round", WorkAmount::new(10))
        .with_iteration_partition(OperationIterationPartition::dqc(1_000_000_000).unwrap())
        .unwrap();
    let mut program = Program::new();
    program
        .insert(leaf, NodeTemplate::Operation(operation))
        .unwrap();
    program
        .insert(
            spawn,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    leaf,
                    SpawnSpec::CuttingFragments {
                        count: 1_000_000_000,
                        max_in_flight: 4,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    program
        .insert(
            retry,
            NodeTemplate::Retry(RetryTemplate {
                body: spawn,
                max_attempts: 3,
            }),
        )
        .unwrap();
    program
        .insert(
            conditional,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![retry])),
        )
        .unwrap();
    program
        .insert(
            loop_template,
            NodeTemplate::Loop(LoopTemplate::new(conditional, 1_000_000_000)),
        )
        .unwrap();
    program
        .insert(
            root,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![loop_template])),
        )
        .unwrap();
    program.set_root(job, root).unwrap();
    (program, job, root, leaf)
}

fn nested_billion_member_descriptor(
    program: &Program,
    job: JobId,
    root: TemplateId,
    leaf: TemplateId,
    context: &ConstructionContext<'_>,
) -> StructuralFamilyDescriptor {
    let domain = StructuralDomain::new(17, 1_000_000_000, context).unwrap();
    let authority = StructuralProgramAuthority::new(program, job, context).unwrap();
    let path = StructuralPathFormula::new(
        root,
        domain,
        vec![
            StructuralCoordinateFormula::Sequence {
                template: root,
                index: SelectorFormula::constant(0),
            },
            StructuralCoordinateFormula::Loop {
                template: TemplateId(5),
                iteration: SelectorFormula::affine(0, 1),
            },
            StructuralCoordinateFormula::Conditional {
                template: TemplateId(4),
                choice: SelectorFormula::constant(0),
            },
            StructuralCoordinateFormula::Retry {
                template: TemplateId(3),
                attempt: SelectorFormula::constant(0),
            },
            StructuralCoordinateFormula::Spawn {
                template: TemplateId(2),
                generation: SelectorFormula::affine(0, 1),
            },
        ],
        context,
    )
    .unwrap();
    let leaf_formula = StructuralLeafFormula::new(
        leaf,
        path,
        SelectorFormula::affine(0, 1),
        SelectorFormula::constant(0),
        SelectorFormula::constant(0),
        context,
    )
    .unwrap();
    let binding = ResourceBindingFormula::from_program(program, &authority, leaf, context).unwrap();
    StructuralFamilyDescriptor::new(
        program,
        authority,
        leaf_formula,
        binding,
        InstanceRange::new(InstanceId(101), 1_000_000_000).unwrap(),
        SequenceRange::new(SequenceId(211), 1_000_000_000).unwrap(),
        Some((
            leaf,
            SequenceRange::new(SequenceId(311), 1_000_000_000).unwrap(),
        )),
        context,
    )
    .unwrap()
}

#[test]
fn billion_member_domain_resolves_first_interior_and_final_without_expansion() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(17, 1_000_000_000, &context).unwrap();
    let instances = InstanceRange::new(InstanceId(101), domain.len()).unwrap();
    let sequences = SequenceRange::new(SequenceId(211), domain.len()).unwrap();

    assert_eq!(domain.relative_offset(17).unwrap(), 0);
    assert_eq!(domain.relative_offset(500_000_016).unwrap(), 499_999_999);
    assert_eq!(domain.relative_offset(1_000_000_016).unwrap(), 999_999_999);
    assert_eq!(
        instances.at(999_999_999).unwrap(),
        InstanceId(1_000_000_100)
    );
    assert_eq!(
        sequences.at(999_999_999).unwrap(),
        SequenceId(1_000_000_210)
    );
    assert!(domain.relative_offset(1_000_000_017).is_err());
}

#[test]
fn signed_nested_family_resolves_first_interior_and_final_exactly() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let (program, job, root, leaf) = nested_billion_member_program();
    let descriptor = nested_billion_member_descriptor(&program, job, root, leaf, &context);
    let family = descriptor.validated(&program, &context).unwrap();

    descriptor.validate_against(&program, &context).unwrap();
    for (ordinal, offset) in [
        (17, 0),
        (500_000_016, 499_999_999),
        (1_000_000_016, 999_999_999),
    ] {
        let member = family.resolve(ordinal, &context).unwrap();
        assert_eq!(member.ordinal(), ordinal);
        assert_eq!(member.instance(), InstanceId(101 + offset));
        assert_eq!(member.scheduler_sequence(), SequenceId(211 + offset));
        assert_eq!(
            member.public_sequence(),
            Some((leaf, SequenceId(311 + offset)))
        );
        assert_eq!(member.logical().iteration, offset);
        assert_eq!(member.logical().instance, 101 + offset);
        assert_eq!(member.path().coordinates().len(), 5);
        assert_eq!(
            member.path().coordinates().last(),
            Some(&ControlCoordinate::Spawn {
                template: TemplateId(2),
                generation: offset,
            })
        );
    }
    assert!(family.resolve(1_000_000_017, &context).is_err());
}

#[test]
fn family_rejects_a_stale_program_revision_without_resolving_members() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let (mut program, job, root, leaf) = nested_billion_member_program();
    let descriptor = nested_billion_member_descriptor(&program, job, root, leaf, &context);

    program
        .replace(
            leaf,
            NodeTemplate::Operation(
                OperationTemplate::new("changed-qec-round", WorkAmount::new(11))
                    .with_iteration_partition(
                        OperationIterationPartition::dqc(1_000_000_000).unwrap(),
                    )
                    .unwrap(),
            ),
        )
        .unwrap();

    let error = descriptor.validate_against(&program, &context).unwrap_err();
    assert!(error.to_string().contains("stale program revision"));
    assert!(descriptor.validated(&program, &context).is_err());
}

#[test]
fn validated_family_view_resolves_members_without_revalidating_signatures() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let (program, job, root, leaf) = nested_billion_member_program();
    let descriptor = nested_billion_member_descriptor(&program, job, root, leaf, &context);
    let family = descriptor.validated(&program, &context).unwrap();
    let signatures_before = context.metrics().signature_components;

    assert_eq!(
        family.resolve(17, &context).unwrap().instance(),
        InstanceId(101)
    );
    assert_eq!(
        family.resolve(1_000_000_016, &context).unwrap().instance(),
        InstanceId(1_000_000_100)
    );
    assert_eq!(context.metrics().signature_components, signatures_before);
}

#[test]
fn family_rejects_signature_and_identity_range_corruption() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let (program, job, root, leaf) = nested_billion_member_program();
    let mut descriptor = nested_billion_member_descriptor(&program, job, root, leaf, &context);

    descriptor.instances = InstanceRange::new(InstanceId(101), 9).unwrap();
    assert!(descriptor.validate(&context).is_err());

    let mut descriptor = nested_billion_member_descriptor(&program, job, root, leaf, &context);
    let mut corrupted = descriptor.signature().to_vec();
    *corrupted.last_mut().unwrap() ^= 0x80;
    descriptor.normalized_signature = Arc::from(corrupted);
    assert!(descriptor.validate(&context).is_err());
}

#[test]
fn structural_path_rejects_endpoint_and_nonconstant_branch_corruption() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let (program, job, root, leaf) = nested_billion_member_program();
    let path = StructuralPathFormula::new(
        root,
        StructuralDomain::new(0, 2, &context).unwrap(),
        vec![
            StructuralCoordinateFormula::Sequence {
                template: root,
                index: SelectorFormula::constant(0),
            },
            StructuralCoordinateFormula::Loop {
                template: TemplateId(5),
                iteration: SelectorFormula::affine(0, 1),
            },
            StructuralCoordinateFormula::Conditional {
                template: TemplateId(4),
                choice: SelectorFormula::affine(0, 1),
            },
        ],
        &context,
    )
    .unwrap();
    assert!(path
        .validate_against(&program, job, leaf, &context)
        .is_err());

    let truncated = StructuralPathFormula::new(
        root,
        StructuralDomain::new(0, 2, &context).unwrap(),
        vec![StructuralCoordinateFormula::Sequence {
            template: root,
            index: SelectorFormula::constant(0),
        }],
        &context,
    )
    .unwrap();
    assert!(truncated
        .validate_against(&program, job, leaf, &context)
        .is_err());
}

#[test]
fn nested_cutting_spawns_match_scalar_cursor_local_leaf_identity() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let job = JobId(41);
    let leaf = TemplateId(1);
    let inner_spawn = TemplateId(2);
    let inner_dummy = TemplateId(3);
    let inner_conditional = TemplateId(4);
    let inner_loop = TemplateId(5);
    let outer_spawn = TemplateId(6);
    let outer_dummy = TemplateId(7);
    let outer_conditional = TemplateId(8);
    let root = TemplateId(9);
    let operation =
        |name| NodeTemplate::Operation(OperationTemplate::new(name, WorkAmount::new(1)));
    let cutting_spawn = |child| {
        NodeTemplate::Spawn(
            SpawnTemplate::with_spec(
                child,
                SpawnSpec::CuttingFragments {
                    count: 1,
                    max_in_flight: 1,
                },
            )
            .unwrap(),
        )
    };
    let mut program = Program::new();
    program.insert(leaf, operation("leaf")).unwrap();
    program
        .insert(inner_dummy, operation("inner-dummy"))
        .unwrap();
    program.insert(inner_spawn, cutting_spawn(leaf)).unwrap();
    program
        .insert(
            inner_conditional,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![inner_dummy, inner_spawn])),
        )
        .unwrap();
    program
        .insert(
            inner_loop,
            NodeTemplate::Loop(LoopTemplate::new(inner_conditional, 2)),
        )
        .unwrap();
    program
        .insert(outer_dummy, operation("outer-dummy"))
        .unwrap();
    program
        .insert(outer_spawn, cutting_spawn(inner_loop))
        .unwrap();
    program
        .insert(
            outer_conditional,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![outer_dummy, outer_spawn])),
        )
        .unwrap();
    program
        .insert(
            root,
            NodeTemplate::Loop(LoopTemplate::new(outer_conditional, 2)),
        )
        .unwrap();
    program.set_root(job, root).unwrap();

    let mut ids = TestIds { next: 100 };
    let mut cursor = CursorState::at_root(root);
    assert_eq!(
        cursor
            .materialize_ready(&program, job, &mut ids)
            .unwrap()
            .blocked,
        Some(MaterializationBlock::BranchChoice(outer_conditional))
    );
    cursor.resolve_branch(BranchChoice::Index(0)).unwrap();
    let outer_first = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    cursor
        .complete_instance(outer_first.instances[0].id)
        .unwrap();
    assert_eq!(
        cursor
            .materialize_ready(&program, job, &mut ids)
            .unwrap()
            .blocked,
        Some(MaterializationBlock::BranchChoice(outer_conditional))
    );
    cursor.resolve_branch(BranchChoice::Index(1)).unwrap();
    assert_eq!(
        cursor
            .materialize_ready(&program, job, &mut ids)
            .unwrap()
            .blocked,
        Some(MaterializationBlock::BranchChoice(inner_conditional))
    );
    cursor.resolve_branch(BranchChoice::Index(0)).unwrap();
    let inner_first = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    cursor
        .complete_instance(inner_first.instances[0].id)
        .unwrap();
    assert_eq!(
        cursor
            .materialize_ready(&program, job, &mut ids)
            .unwrap()
            .blocked,
        Some(MaterializationBlock::BranchChoice(inner_conditional))
    );
    cursor.resolve_branch(BranchChoice::Index(1)).unwrap();
    let scalar = cursor.materialize_ready(&program, job, &mut ids).unwrap();
    let scalar = &scalar.instances[0];
    assert_eq!(scalar.identity.iteration, 0);
    assert_eq!(scalar.identity.branch, 0);
    assert_eq!(scalar.identity.attempt, 0);
    assert_eq!(
        scalar.identity.scope.coordinates(),
        &[
            SpawnCoordinate {
                spawn: outer_spawn,
                generation: 0,
            },
            SpawnCoordinate {
                spawn: inner_spawn,
                generation: 0,
            },
        ]
    );

    let domain = StructuralDomain::new(0, 1, &context).unwrap();
    let path = StructuralPathFormula::new(
        root,
        domain,
        vec![
            StructuralCoordinateFormula::Loop {
                template: root,
                iteration: SelectorFormula::constant(1),
            },
            StructuralCoordinateFormula::Conditional {
                template: outer_conditional,
                choice: SelectorFormula::constant(1),
            },
            StructuralCoordinateFormula::Spawn {
                template: outer_spawn,
                generation: SelectorFormula::constant(0),
            },
            StructuralCoordinateFormula::Loop {
                template: inner_loop,
                iteration: SelectorFormula::constant(1),
            },
            StructuralCoordinateFormula::Conditional {
                template: inner_conditional,
                choice: SelectorFormula::constant(1),
            },
            StructuralCoordinateFormula::Spawn {
                template: inner_spawn,
                generation: SelectorFormula::constant(0),
            },
        ],
        &context,
    )
    .unwrap();
    let leaf_formula = StructuralLeafFormula::new(
        leaf,
        path,
        SelectorFormula::constant(scalar.identity.iteration),
        SelectorFormula::constant(u64::from(scalar.identity.branch)),
        SelectorFormula::constant(u64::from(scalar.identity.attempt)),
        &context,
    )
    .unwrap();
    leaf_formula
        .validate_against(&program, job, &context)
        .unwrap();

    let authority = StructuralProgramAuthority::new(&program, job, &context).unwrap();
    let binding =
        ResourceBindingFormula::from_program(&program, &authority, leaf, &context).unwrap();
    let descriptor = StructuralFamilyDescriptor::new(
        &program,
        authority,
        leaf_formula,
        binding,
        InstanceRange::new(scalar.id, 1).unwrap(),
        SequenceRange::new(SequenceId(500), 1).unwrap(),
        None,
        &context,
    )
    .unwrap();
    let symbolic = descriptor
        .validated(&program, &context)
        .unwrap()
        .resolve(0, &context)
        .unwrap();
    assert_eq!(symbolic.logical(), &scalar.identity);
}

#[test]
fn static_spawn_partitioned_leaf_matches_scalar_cursor_iteration() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let job = JobId(51);
    let leaf = TemplateId(1);
    let spawn = TemplateId(2);
    let generation = 2;
    let operation = OperationTemplate::new("partitioned-static-child", WorkAmount::new(3))
        .with_iteration_partition(OperationIterationPartition::dqc(3).unwrap())
        .unwrap();
    let mut program = Program::new();
    program
        .insert(leaf, NodeTemplate::Operation(operation))
        .unwrap();
    program
        .insert(
            spawn,
            NodeTemplate::Spawn(SpawnTemplate {
                child: leaf,
                count: Some(3),
                spec: None,
            }),
        )
        .unwrap();
    program.set_root(job, spawn).unwrap();

    let scope = ExecutionScope::root().child(spawn, generation);
    let mut scalar_cursor = CursorState::in_scope(leaf, scope.clone());
    let scalar = scalar_cursor
        .materialize_ready(&program, job, &mut TestIds { next: 200 })
        .unwrap()
        .instances
        .remove(0);
    assert_eq!(scalar.identity.iteration, generation);
    assert_eq!(scalar.identity.scope, scope);

    let domain = StructuralDomain::new(0, 1, &context).unwrap();
    let path = StructuralPathFormula::new(
        spawn,
        domain,
        vec![StructuralCoordinateFormula::Spawn {
            template: spawn,
            generation: SelectorFormula::constant(generation),
        }],
        &context,
    )
    .unwrap();
    let leaf_formula = StructuralLeafFormula::new(
        leaf,
        path,
        SelectorFormula::constant(scalar.identity.iteration),
        SelectorFormula::constant(0),
        SelectorFormula::constant(0),
        &context,
    )
    .unwrap();

    leaf_formula
        .validate_against(&program, job, &context)
        .unwrap();
    let (_, symbolic) = leaf_formula.resolve(job, scalar.id, 0, &context).unwrap();
    assert_eq!(symbolic, scalar.identity);
}

#[test]
fn partitioned_operation_builds_the_minimal_exact_behavior_partition() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let job = JobId(53);
    let leaf = TemplateId(1);
    let spawn = TemplateId(2);
    let count = 10;
    let scheduling = OperationScheduling {
        duration: DurationTick::new(23).unwrap(),
        task_device_workload: DurationTick::new(17).unwrap(),
        next_node_workload: DurationTick::new(15).unwrap(),
        ..OperationScheduling::default()
    };
    let operation = OperationTemplate::new("heterogeneous-partition", WorkAmount::new(22))
        .with_scheduling(scheduling)
        .with_iteration_partition(OperationIterationPartition::dqc_with_next_node(count).unwrap())
        .unwrap();
    let mut program = Program::new();
    program
        .insert(leaf, NodeTemplate::Operation(operation))
        .unwrap();
    program
        .insert(
            spawn,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    leaf,
                    SpawnSpec::CuttingFragments {
                        count,
                        max_in_flight: 3,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    program.set_root(job, spawn).unwrap();

    let domain = StructuralDomain::new(100, count, &context).unwrap();
    let path = StructuralPathFormula::new(
        spawn,
        domain,
        vec![StructuralCoordinateFormula::Spawn {
            template: spawn,
            generation: SelectorFormula::affine(0, 1),
        }],
        &context,
    )
    .unwrap();
    let leaf_formula = StructuralLeafFormula::new(
        leaf,
        path,
        SelectorFormula::affine(0, 1),
        SelectorFormula::constant(0),
        SelectorFormula::constant(0),
        &context,
    )
    .unwrap();
    let authority = StructuralProgramAuthority::new(&program, job, &context).unwrap();
    let binding =
        ResourceBindingFormula::from_program(&program, &authority, leaf, &context).unwrap();
    let descriptor = StructuralFamilyDescriptor::new(
        &program,
        authority,
        leaf_formula,
        binding,
        InstanceRange::new(InstanceId(1_000), count).unwrap(),
        SequenceRange::new(SequenceId(2_000), count).unwrap(),
        None,
        &context,
    )
    .unwrap();

    let partition = descriptor.behavior_partition();
    let bands = partition
        .bands()
        .iter()
        .map(|band| (band.domain().start(), band.domain().len()))
        .collect::<Vec<_>>();
    assert_eq!(
        bands,
        vec![(100, 2), (102, 1), (103, 2), (105, 2), (107, 3)]
    );
    for ordinal in 100..110 {
        let band = partition.lookup(ordinal, &context).unwrap();
        assert!(band.domain().contains(ordinal));
    }
    assert!(partition.lookup(99, &context).is_err());
    assert!(partition.lookup(110, &context).is_err());
    assert!(partition
        .bands()
        .windows(2)
        .all(|pair| pair[0].behavior_signature() != pair[1].behavior_signature()));
}

#[test]
fn nested_cutting_to_static_spawn_matches_scalar_cursor_iteration() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let job = JobId(52);
    let leaf = TemplateId(1);
    let static_spawn = TemplateId(2);
    let inner_loop = TemplateId(3);
    let cutting_spawn = TemplateId(4);
    let cutting_generation = 1;
    let loop_iteration = 4;
    let static_generation = 2;
    let operation = OperationTemplate::new("partitioned-nested-child", WorkAmount::new(3))
        .with_iteration_partition(OperationIterationPartition::dqc(3).unwrap())
        .unwrap();
    let mut program = Program::new();
    program
        .insert(leaf, NodeTemplate::Operation(operation))
        .unwrap();
    program
        .insert(
            static_spawn,
            NodeTemplate::Spawn(SpawnTemplate {
                child: leaf,
                count: Some(3),
                spec: None,
            }),
        )
        .unwrap();
    program
        .insert(
            inner_loop,
            NodeTemplate::Loop(LoopTemplate::new(static_spawn, 5)),
        )
        .unwrap();
    program
        .insert(
            cutting_spawn,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    inner_loop,
                    SpawnSpec::CuttingFragments {
                        count: 2,
                        max_in_flight: 2,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    program.set_root(job, cutting_spawn).unwrap();

    let scope = ExecutionScope::root()
        .child(cutting_spawn, cutting_generation)
        .child(static_spawn, static_generation);
    let mut scalar_cursor = CursorState::in_scope(leaf, scope.clone());
    let scalar = scalar_cursor
        .materialize_ready(&program, job, &mut TestIds { next: 300 })
        .unwrap()
        .instances
        .remove(0);
    assert_eq!(scalar.identity.iteration, static_generation);
    assert_eq!(scalar.identity.scope, scope);

    let domain = StructuralDomain::new(0, 1, &context).unwrap();
    let path = StructuralPathFormula::new(
        cutting_spawn,
        domain,
        vec![
            StructuralCoordinateFormula::Spawn {
                template: cutting_spawn,
                generation: SelectorFormula::constant(cutting_generation),
            },
            StructuralCoordinateFormula::Loop {
                template: inner_loop,
                iteration: SelectorFormula::constant(loop_iteration),
            },
            StructuralCoordinateFormula::Spawn {
                template: static_spawn,
                generation: SelectorFormula::constant(static_generation),
            },
        ],
        &context,
    )
    .unwrap();
    let leaf_formula = StructuralLeafFormula::new(
        leaf,
        path,
        SelectorFormula::constant(scalar.identity.iteration),
        SelectorFormula::constant(0),
        SelectorFormula::constant(0),
        &context,
    )
    .unwrap();

    leaf_formula
        .validate_against(&program, job, &context)
        .unwrap();
    let (_, symbolic) = leaf_formula.resolve(job, scalar.id, 0, &context).unwrap();
    assert_eq!(symbolic, scalar.identity);
}

#[test]
fn structural_path_limit_fails_before_owned_allocation() {
    let limits = MaterializationLimits {
        max_structural_atoms: 1,
        ..MaterializationLimits::default()
    };
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(0, 1, &context).unwrap();
    let allocations_before = context.metrics().allocation_attempts;
    let error = StructuralPathFormula::new(
        TemplateId(1),
        domain,
        vec![
            StructuralCoordinateFormula::Sequence {
                template: TemplateId(1),
                index: SelectorFormula::constant(0),
            },
            StructuralCoordinateFormula::Loop {
                template: TemplateId(2),
                iteration: SelectorFormula::constant(0),
            },
        ],
        &context,
    )
    .unwrap_err();

    assert!(matches!(
        error,
        EngineV2Error::ConstructionLimit {
            authority: "structural path coordinate count",
            kind: ConstructionLimitKind::Count,
            requested: 2,
            limit: 1,
        }
    ));
    assert_eq!(context.metrics().allocation_attempts, allocations_before);
}

#[test]
fn structural_path_rejects_execution_depth_before_owned_allocation() {
    let limits = MaterializationLimits {
        max_structural_atoms: 2,
        max_execution_path_depth: 1,
        ..MaterializationLimits::default()
    };
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(0, 1, &context).unwrap();
    let allocations_before = context.metrics().allocation_attempts;
    let error = StructuralPathFormula::new(
        TemplateId(1),
        domain,
        vec![
            StructuralCoordinateFormula::Sequence {
                template: TemplateId(1),
                index: SelectorFormula::constant(0),
            },
            StructuralCoordinateFormula::Loop {
                template: TemplateId(2),
                iteration: SelectorFormula::constant(0),
            },
        ],
        &context,
    )
    .unwrap_err();

    assert!(matches!(
        error,
        EngineV2Error::ConstructionLimit {
            authority: "structural execution-path depth",
            kind: ConstructionLimitKind::Depth,
            requested: 2,
            limit: 1,
        }
    ));
    assert_eq!(context.metrics().allocation_attempts, allocations_before);
}

#[test]
fn resource_binding_borrows_candidates_and_checks_limit_before_allocation() {
    let generous_limits = MaterializationLimits::default();
    let generous_context = ConstructionContext::new(&generous_limits).unwrap();
    let job = JobId(51);
    let leaf = TemplateId(1);
    let first = ResourceId(10);
    let second = ResourceId(11);
    let operation = OperationTemplate::new("same-base-operation", WorkAmount::new(1))
        .with_scheduling(OperationScheduling {
            demands: vec![ResourceDemand::new(
                first,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            eligibility: ResourceEligibility::SameBase {
                base: "CPU".to_string(),
                candidates: vec![first, second],
                sticky: false,
            },
            duration: DurationTick::new(1).unwrap(),
            resource: ResourceClass::Cpu,
            class: CandidateClass::Regular,
            ..OperationScheduling::default()
        });
    let mut program = Program::new();
    program
        .insert(leaf, NodeTemplate::Operation(operation))
        .unwrap();
    program.set_root(job, leaf).unwrap();
    let authority = StructuralProgramAuthority::new(&program, job, &generous_context).unwrap();
    let expected_candidates = match program.template(leaf).unwrap() {
        NodeTemplate::Operation(operation) => match &operation.scheduling.eligibility {
            ResourceEligibility::SameBase { candidates, .. } => candidates.as_slice(),
            _ => panic!("test operation lost same-base eligibility"),
        },
        _ => panic!("test leaf stopped being an operation"),
    };

    with_endpoint_eligibility(&program, leaf, |eligibility| {
        let ResourceEligibility::SameBase { candidates, .. } = eligibility else {
            panic!("endpoint lost same-base eligibility");
        };
        assert!(std::ptr::eq(candidates.as_slice(), expected_candidates));
        Ok(())
    })
    .unwrap();

    let limited_limits = MaterializationLimits {
        max_binding_candidates: 1,
        ..MaterializationLimits::default()
    };
    let limited_context = ConstructionContext::new(&limited_limits).unwrap();
    let allocations_before = limited_context.metrics().allocation_attempts;
    let error = ResourceBindingFormula::from_program(&program, &authority, leaf, &limited_context)
        .unwrap_err();

    assert!(matches!(
        error,
        EngineV2Error::ConstructionLimit {
            authority: "resource-binding candidate count",
            kind: ConstructionLimitKind::Count,
            requested: 2,
            limit: 1,
        }
    ));
    assert_eq!(
        limited_context.metrics().allocation_attempts,
        allocations_before
    );
}

#[test]
fn selector_formulas_resolve_boundaries_and_reject_invalid_arithmetic() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(100, 8, &context).unwrap();
    let constant = SelectorFormula::constant(9);
    let affine = SelectorFormula::affine(3, 4);
    let radix = SelectorFormula::radix_digit(5, 2, 3);

    assert_eq!(constant.resolve(&domain, 100).unwrap(), 9);
    assert_eq!(constant.resolve(&domain, 104).unwrap(), 9);
    assert_eq!(constant.resolve(&domain, 107).unwrap(), 9);
    assert_eq!(constant.maximum_over(&domain).unwrap(), 9);

    assert_eq!(affine.resolve(&domain, 100).unwrap(), 3);
    assert_eq!(affine.resolve(&domain, 104).unwrap(), 19);
    assert_eq!(affine.resolve(&domain, 107).unwrap(), 31);
    assert_eq!(affine.maximum_over(&domain).unwrap(), 31);

    assert_eq!(radix.resolve(&domain, 100).unwrap(), 5);
    assert_eq!(radix.resolve(&domain, 104).unwrap(), 7);
    assert_eq!(radix.resolve(&domain, 107).unwrap(), 5);
    assert_eq!(radix.maximum_over(&domain).unwrap(), 7);
    assert!(radix.resolve(&domain, 108).is_err());

    for invalid in [
        SelectorFormula::radix_digit(0, 0, 1),
        SelectorFormula::radix_digit(0, 1, 0),
    ] {
        assert!(invalid.validate_over(&domain).is_err());
    }
    assert!(SelectorFormula::affine(u64::MAX, 1)
        .validate_over(&domain)
        .is_err());
    assert!(SelectorFormula::radix_digit(u64::MAX, 1, 2)
        .validate_over(&domain)
        .is_err());
}

#[test]
fn coordinate_formulas_resolve_every_variant_and_reject_u32_overflow() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(0, 1, &context).unwrap();
    let coordinates = [
        StructuralCoordinateFormula::Sequence {
            template: TemplateId(1),
            index: SelectorFormula::constant(7),
        },
        StructuralCoordinateFormula::ForkChild {
            template: TemplateId(2),
            index: SelectorFormula::constant(7),
        },
        StructuralCoordinateFormula::Loop {
            template: TemplateId(3),
            iteration: SelectorFormula::constant(7),
        },
        StructuralCoordinateFormula::Conditional {
            template: TemplateId(4),
            choice: SelectorFormula::constant(7),
        },
        StructuralCoordinateFormula::Retry {
            template: TemplateId(5),
            attempt: SelectorFormula::constant(7),
        },
        StructuralCoordinateFormula::Spawn {
            template: TemplateId(6),
            generation: SelectorFormula::constant(7),
        },
        StructuralCoordinateFormula::Window {
            template: TemplateId(7),
            generation: SelectorFormula::constant(7),
        },
    ];
    let resolved = coordinates
        .iter()
        .map(|coordinate| coordinate.resolve(&domain, 0).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        resolved,
        vec![
            ControlCoordinate::Sequence {
                template: TemplateId(1),
                index: 7,
            },
            ControlCoordinate::ForkChild {
                template: TemplateId(2),
                index: 7,
            },
            ControlCoordinate::Loop {
                template: TemplateId(3),
                iteration: 7,
            },
            ControlCoordinate::Conditional {
                template: TemplateId(4),
                choice: 7,
            },
            ControlCoordinate::Retry {
                template: TemplateId(5),
                attempt: 7,
            },
            ControlCoordinate::Spawn {
                template: TemplateId(6),
                generation: 7,
            },
            ControlCoordinate::Window {
                template: TemplateId(7),
                generation: 7,
            },
        ]
    );

    for coordinate in [
        StructuralCoordinateFormula::ForkChild {
            template: TemplateId(2),
            index: SelectorFormula::constant(u64::from(u32::MAX) + 1),
        },
        StructuralCoordinateFormula::Conditional {
            template: TemplateId(4),
            choice: SelectorFormula::constant(u64::from(u32::MAX) + 1),
        },
        StructuralCoordinateFormula::Retry {
            template: TemplateId(5),
            attempt: SelectorFormula::constant(u64::from(u32::MAX) + 1),
        },
    ] {
        assert!(coordinate.validate_over(&domain).is_err());
        assert!(coordinate.resolve(&domain, 0).is_err());
    }
}

#[test]
fn resource_binding_rejects_resigned_authority_demand_and_eligibility_corruption() {
    fn resign(binding: &mut ResourceBindingFormula, context: &ConstructionContext<'_>) {
        binding.normalized_signature = context
            .build_signature("test resource-binding signature", |sink| {
                ResourceBindingFormula::encode_fields(
                    binding.authority_signature.as_ref(),
                    binding.template,
                    &binding.eligibility,
                    binding.demand_contract_signature.as_ref(),
                    sink,
                )
            })
            .unwrap();
    }

    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let (program, job, _, leaf) = nested_billion_member_program();
    let authority = StructuralProgramAuthority::new(&program, job, &context).unwrap();
    let binding =
        ResourceBindingFormula::from_program(&program, &authority, leaf, &context).unwrap();

    let mut corrupted_authority = binding.clone();
    corrupted_authority.authority_signature = Arc::from([0xA5]);
    resign(&mut corrupted_authority, &context);
    assert!(corrupted_authority.validate(&context).is_ok());
    assert!(corrupted_authority
        .validate_against(&program, &authority, &context)
        .unwrap_err()
        .to_string()
        .contains("different program authority"));

    let mut corrupted_demand = binding.clone();
    corrupted_demand.demand_contract_signature = Arc::from([0x5A]);
    resign(&mut corrupted_demand, &context);
    assert!(corrupted_demand.validate(&context).is_ok());
    assert!(corrupted_demand
        .validate_against(&program, &authority, &context)
        .is_err());

    let mut corrupted_eligibility = binding;
    corrupted_eligibility.eligibility = BindingEligibilityFormula::Exact(ResourceId(999));
    resign(&mut corrupted_eligibility, &context);
    assert!(corrupted_eligibility.validate(&context).is_ok());
    assert!(corrupted_eligibility
        .validate_against(&program, &authority, &context)
        .unwrap_err()
        .to_string()
        .contains("disagrees with its program endpoint"));
}

#[test]
fn same_base_binding_formula_rejects_noncanonical_and_over_limit_candidates() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    for invalid in [
        BindingEligibilityFormula::SameBase {
            base: Arc::from(""),
            candidates: Arc::from([ResourceId(1)]),
            sticky: false,
        },
        BindingEligibilityFormula::SameBase {
            base: Arc::from("CPU"),
            candidates: Arc::from([]),
            sticky: false,
        },
        BindingEligibilityFormula::SameBase {
            base: Arc::from("CPU"),
            candidates: Arc::from([ResourceId(2), ResourceId(1)]),
            sticky: false,
        },
        BindingEligibilityFormula::SameBase {
            base: Arc::from("CPU"),
            candidates: Arc::from([ResourceId(1), ResourceId(1)]),
            sticky: false,
        },
    ] {
        assert!(invalid.validate(&context).is_err());
    }

    let limited = MaterializationLimits {
        max_binding_candidates: 1,
        ..MaterializationLimits::default()
    };
    let limited_context = ConstructionContext::new(&limited).unwrap();
    let over_limit = BindingEligibilityFormula::SameBase {
        base: Arc::from("CPU"),
        candidates: Arc::from([ResourceId(1), ResourceId(2)]),
        sticky: false,
    };
    assert!(matches!(
        over_limit.validate(&limited_context).unwrap_err(),
        EngineV2Error::ConstructionLimit {
            authority: "resource-binding candidate count",
            kind: ConstructionLimitKind::Count,
            requested: 2,
            limit: 1,
        }
    ));
}

#[test]
fn structural_leaf_partition_accepts_final_member_and_rejects_first_excess_member() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let job = JobId(61);
    let leaf = TemplateId(1);
    let root = TemplateId(2);
    let operation = |count| {
        NodeTemplate::Operation(
            OperationTemplate::new("partitioned-leaf", WorkAmount::new(2))
                .with_iteration_partition(OperationIterationPartition::dqc(count).unwrap())
                .unwrap(),
        )
    };
    let mut program = Program::new();
    program.insert(leaf, operation(2)).unwrap();
    program
        .insert(
            root,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    leaf,
                    SpawnSpec::CuttingFragments {
                        count: 2,
                        max_in_flight: 2,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    program.set_root(job, root).unwrap();
    let domain = StructuralDomain::new(0, 2, &context).unwrap();
    let path = StructuralPathFormula::new(
        root,
        domain,
        vec![StructuralCoordinateFormula::Spawn {
            template: root,
            generation: SelectorFormula::affine(0, 1),
        }],
        &context,
    )
    .unwrap();
    let leaf_formula = StructuralLeafFormula::new(
        leaf,
        path,
        SelectorFormula::affine(0, 1),
        SelectorFormula::constant(0),
        SelectorFormula::constant(0),
        &context,
    )
    .unwrap();

    leaf_formula
        .validate_against(&program, job, &context)
        .unwrap();
    program.replace(leaf, operation(1)).unwrap();
    assert!(leaf_formula
        .validate_against(&program, job, &context)
        .unwrap_err()
        .to_string()
        .contains("exceeds its operation partition"));
}

#[test]
fn spawn_scope_distinctness_accepts_affine_and_mixed_radix_authority() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(0, 12, &context).unwrap();
    let affine = StructuralPathFormula::new(
        TemplateId(1),
        domain.clone(),
        vec![StructuralCoordinateFormula::Spawn {
            template: TemplateId(2),
            generation: SelectorFormula::affine(7, 1),
        }],
        &context,
    )
    .unwrap();
    assert!(affine.proves_member_distinct_scopes().unwrap());
    assert_eq!(
        affine
            .ordinal_for_scope(&ExecutionScope::root().child(TemplateId(2), 15))
            .unwrap(),
        Some(8)
    );
    assert_eq!(
        affine
            .ordinal_for_scope(&ExecutionScope::root().child(TemplateId(2), 20))
            .unwrap(),
        None
    );

    let mixed_radix = StructuralPathFormula::new(
        TemplateId(1),
        domain.clone(),
        vec![
            StructuralCoordinateFormula::Spawn {
                template: TemplateId(2),
                generation: SelectorFormula::radix_digit(0, 1, 3),
            },
            StructuralCoordinateFormula::Spawn {
                template: TemplateId(3),
                generation: SelectorFormula::radix_digit(0, 3, 4),
            },
        ],
        &context,
    )
    .unwrap();
    assert!(mixed_radix.proves_member_distinct_scopes().unwrap());
    assert_eq!(
        mixed_radix
            .ordinal_for_scope(
                &ExecutionScope::root()
                    .child(TemplateId(2), 2)
                    .child(TemplateId(3), 2),
            )
            .unwrap(),
        Some(8)
    );
    assert_eq!(
        mixed_radix
            .ordinal_for_scope(
                &ExecutionScope::root()
                    .child(TemplateId(2), 2)
                    .child(TemplateId(4), 2),
            )
            .unwrap(),
        None
    );

    let shared = StructuralPathFormula::new(
        TemplateId(1),
        domain,
        vec![StructuralCoordinateFormula::Spawn {
            template: TemplateId(2),
            generation: SelectorFormula::constant(0),
        }],
        &context,
    )
    .unwrap();
    assert!(!shared.proves_member_distinct_scopes().unwrap());
    assert_eq!(
        shared
            .ordinal_for_scope(&ExecutionScope::root().child(TemplateId(2), 0))
            .unwrap(),
        None
    );
}
use crate::engine_v2::{ExecutionScope, SpawnCoordinate};
