use std::sync::Arc;

use super::*;
use crate::engine_v2::foundation::limits::{ConstructionContext, MaterializationLimits};
use crate::engine_v2::ir::structural::{
    ResourceBindingFormula, SelectorFormula, StructuralCoordinateFormula, StructuralDomain,
    StructuralFamilyDescriptor, StructuralLeafFormula, StructuralPathFormula,
    StructuralProgramAuthority,
};
use crate::engine_v2::{
    ConditionalTemplate, ConstructionLimitKind, ControlCoordinate, EngineV2Error, ForkTemplate,
    InstanceId, InstanceRange, JobId, JoinTemplate, LoopTemplate, NodeTemplate,
    OperationIterationPartition, OperationTemplate, Program, RetryTemplate, SequenceId,
    SequenceRange, SequenceTemplate, SpawnSpec, SpawnTemplate, TemplateId, WorkAmount,
};

fn descriptor(
    domain: StructuralDomain,
    identity: u32,
    context: &ConstructionContext<'_>,
) -> (Program, StructuralFamilyDescriptor) {
    let job = JobId(i64::from(identity));
    let template = TemplateId(identity);
    let operation =
        OperationTemplate::new(format!("completion-family-{identity}"), WorkAmount::new(1))
            .with_iteration_partition(OperationIterationPartition::dqc(domain.len()).unwrap())
            .unwrap();
    let mut program = Program::new();
    program
        .insert(template, NodeTemplate::Operation(operation))
        .unwrap();
    program.set_root(job, template).unwrap();

    let authority = StructuralProgramAuthority::new(&program, job, context).unwrap();
    let path = StructuralPathFormula::new(template, domain.clone(), Vec::new(), context).unwrap();
    let leaf = StructuralLeafFormula::new(
        template,
        path,
        SelectorFormula::constant(0),
        SelectorFormula::constant(0),
        SelectorFormula::constant(0),
        context,
    )
    .unwrap();
    let binding =
        ResourceBindingFormula::from_program(&program, &authority, template, context).unwrap();
    let identity_base = 10_000_u64 + u64::from(identity) * 2_000_000_000;

    let descriptor = StructuralFamilyDescriptor::new(
        &program,
        authority,
        leaf,
        binding,
        InstanceRange::new(InstanceId(identity_base), domain.len()).unwrap(),
        SequenceRange::new(SequenceId(identity_base + 1_000_000_000), domain.len()).unwrap(),
        None,
        context,
    )
    .unwrap();
    (program, descriptor)
}

const TOPOLOGY_JOB: JobId = JobId(7);
const TOPOLOGY_LEAF: TemplateId = TemplateId(1);
const TOPOLOGY_SPAWN: TemplateId = TemplateId(2);
const TOPOLOGY_RESUME_TARGET: TemplateId = TemplateId(3);
const TOPOLOGY_ALTERNATE_TARGET: TemplateId = TemplateId(4);
const TOPOLOGY_CONDITIONAL: TemplateId = TemplateId(5);
const TOPOLOGY_LOOP: TemplateId = TemplateId(6);
const TOPOLOGY_ROOT: TemplateId = TemplateId(7);
const TOPOLOGY_RETRY: TemplateId = TemplateId(8);
const TOPOLOGY_FORK: TemplateId = TemplateId(9);
const TOPOLOGY_JOIN: TemplateId = TemplateId(10);
const TOPOLOGY_CARDINALITY: u64 = 1_000_000_000;

struct TopologyFixture {
    program: Program,
    descriptor: StructuralFamilyDescriptor,
}

impl TopologyFixture {
    fn new(domain: StructuralDomain, context: &ConstructionContext<'_>) -> Self {
        let program = topology_program("completion-family");
        let descriptor = topology_descriptor(
            &program,
            domain,
            InstanceId(10_000),
            SequenceId(2_000_000_000),
            context,
        );
        Self {
            program,
            descriptor,
        }
    }

    fn alternate_descriptor(
        &self,
        context: &ConstructionContext<'_>,
    ) -> StructuralFamilyDescriptor {
        topology_descriptor(
            &self.program,
            self.descriptor.domain().clone(),
            InstanceId(4_000_000_000),
            SequenceId(6_000_000_000),
            context,
        )
    }
}

fn topology_program(leaf_name: &str) -> Program {
    let operation = OperationTemplate::new(leaf_name, WorkAmount::new(1))
        .with_iteration_partition(OperationIterationPartition::dqc(TOPOLOGY_CARDINALITY).unwrap())
        .unwrap();
    let mut program = Program::new();
    program
        .insert(TOPOLOGY_LEAF, NodeTemplate::Operation(operation))
        .unwrap();
    program
        .insert(
            TOPOLOGY_SPAWN,
            NodeTemplate::Spawn(
                SpawnTemplate::with_spec(
                    TOPOLOGY_LEAF,
                    SpawnSpec::CuttingFragments {
                        count: TOPOLOGY_CARDINALITY,
                        max_in_flight: 4,
                    },
                )
                .unwrap(),
            ),
        )
        .unwrap();
    program
        .insert(
            TOPOLOGY_RESUME_TARGET,
            NodeTemplate::Operation(OperationTemplate::new("resume-target", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(
            TOPOLOGY_ALTERNATE_TARGET,
            NodeTemplate::Operation(OperationTemplate::new(
                "alternate-target",
                WorkAmount::new(1),
            )),
        )
        .unwrap();
    program
        .insert(
            TOPOLOGY_CONDITIONAL,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![
                TOPOLOGY_RESUME_TARGET,
                TOPOLOGY_ALTERNATE_TARGET,
            ])),
        )
        .unwrap();
    program
        .insert(
            TOPOLOGY_LOOP,
            NodeTemplate::Loop(LoopTemplate::new(
                TOPOLOGY_CONDITIONAL,
                TOPOLOGY_CARDINALITY,
            )),
        )
        .unwrap();
    program
        .insert(
            TOPOLOGY_RETRY,
            NodeTemplate::Retry(RetryTemplate {
                body: TOPOLOGY_RESUME_TARGET,
                max_attempts: 3,
            }),
        )
        .unwrap();
    program
        .insert(
            TOPOLOGY_JOIN,
            NodeTemplate::Join(JoinTemplate {
                expected_children: 2,
            }),
        )
        .unwrap();
    program
        .insert(
            TOPOLOGY_FORK,
            NodeTemplate::Fork(ForkTemplate {
                children: vec![TOPOLOGY_RESUME_TARGET, TOPOLOGY_ALTERNATE_TARGET],
                join: TOPOLOGY_JOIN,
            }),
        )
        .unwrap();
    program
        .insert(
            TOPOLOGY_ROOT,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                TOPOLOGY_SPAWN,
                TOPOLOGY_LOOP,
                TOPOLOGY_RETRY,
                TOPOLOGY_FORK,
            ])),
        )
        .unwrap();
    program.set_root(TOPOLOGY_JOB, TOPOLOGY_ROOT).unwrap();
    program
}

fn topology_descriptor(
    program: &Program,
    domain: StructuralDomain,
    first_instance: InstanceId,
    first_sequence: SequenceId,
    context: &ConstructionContext<'_>,
) -> StructuralFamilyDescriptor {
    let authority = StructuralProgramAuthority::new(program, TOPOLOGY_JOB, context).unwrap();
    let path = StructuralPathFormula::new(
        TOPOLOGY_ROOT,
        domain.clone(),
        vec![
            StructuralCoordinateFormula::Sequence {
                template: TOPOLOGY_ROOT,
                index: SelectorFormula::constant(0),
            },
            StructuralCoordinateFormula::Spawn {
                template: TOPOLOGY_SPAWN,
                generation: SelectorFormula::affine(0, 1),
            },
        ],
        context,
    )
    .unwrap();
    let leaf = StructuralLeafFormula::new(
        TOPOLOGY_LEAF,
        path,
        SelectorFormula::affine(0, 1),
        SelectorFormula::constant(0),
        SelectorFormula::constant(0),
        context,
    )
    .unwrap();
    let binding =
        ResourceBindingFormula::from_program(program, &authority, TOPOLOGY_LEAF, context).unwrap();
    StructuralFamilyDescriptor::new(
        program,
        authority,
        leaf,
        binding,
        InstanceRange::new(first_instance, domain.len()).unwrap(),
        SequenceRange::new(first_sequence, domain.len()).unwrap(),
        None,
        context,
    )
    .unwrap()
}

fn valid_resume_path(
    domain: StructuralDomain,
    first_iteration: u64,
    context: &ConstructionContext<'_>,
) -> StructuralPathFormula {
    StructuralPathFormula::new(
        TOPOLOGY_ROOT,
        domain,
        vec![
            StructuralCoordinateFormula::Sequence {
                template: TOPOLOGY_ROOT,
                index: SelectorFormula::constant(1),
            },
            StructuralCoordinateFormula::Loop {
                template: TOPOLOGY_LOOP,
                iteration: SelectorFormula::affine(first_iteration, 1),
            },
            StructuralCoordinateFormula::Conditional {
                template: TOPOLOGY_CONDITIONAL,
                choice: SelectorFormula::constant(0),
            },
        ],
        context,
    )
    .unwrap()
}

fn valid_resume_band(
    domain: StructuralDomain,
    first_iteration: u64,
    context: &ConstructionContext<'_>,
) -> CompletionLocusBand {
    CompletionLocusBand::new(
        domain.clone(),
        ContinuationShapeFormula::Resume {
            target: TOPOLOGY_RESUME_TARGET,
            path: valid_resume_path(domain, first_iteration, context),
        },
        context,
    )
    .unwrap()
}

fn terminal_band(
    domain: StructuralDomain,
    context: &ConstructionContext<'_>,
) -> CompletionLocusBand {
    CompletionLocusBand::new(domain, ContinuationShapeFormula::Terminal, context).unwrap()
}

fn assert_resume_iteration(outcome: ResolvedCompletionOutcome, iteration: u64) {
    let ResolvedCompletionOutcome::Resume {
        target: actual_target,
        path,
    } = outcome
    else {
        panic!("expected a passive resume outcome");
    };
    assert_eq!(actual_target, TOPOLOGY_RESUME_TARGET);
    assert_eq!(
        path.coordinates(),
        &[
            ControlCoordinate::Sequence {
                template: TOPOLOGY_ROOT,
                index: 1,
            },
            ControlCoordinate::Loop {
                template: TOPOLOGY_LOOP,
                iteration,
            },
            ControlCoordinate::Conditional {
                template: TOPOLOGY_CONDITIONAL,
                choice: 0,
            },
        ]
    );
}

fn replace_first_continuation_and_resign(
    table: &mut CompletionLocusTable,
    continuation: ContinuationShapeFormula,
    context: &ConstructionContext<'_>,
) {
    {
        let bands = Arc::make_mut(&mut table.bands);
        let band = &mut bands[0];
        band.continuation = continuation;
        band.normalized_signature = context
            .build_signature("completion-locus band signature", |sink| {
                CompletionLocusBand::encode_fields(&band.domain, &band.continuation, sink)
            })
            .unwrap();
    }
    table.normalized_signature = context
        .build_signature("completion-locus table signature", |sink| {
            CompletionLocusTable::encode_fields(
                table.descriptor_signature.as_ref(),
                &table.domain,
                table.bands.as_ref(),
                sink,
            )
        })
        .unwrap();
}

#[test]
fn program_bound_resume_resolves_first_interior_and_final() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(17, TOPOLOGY_CARDINALITY, &context).unwrap();
    let fixture = TopologyFixture::new(domain.clone(), &context);
    let table = CompletionLocusTable::new(
        &fixture.program,
        &fixture.descriptor,
        vec![valid_resume_band(domain, 0, &context)],
        &context,
    )
    .unwrap();
    let validated = table
        .validated(&fixture.program, &fixture.descriptor, &context)
        .unwrap();

    assert_eq!(table.bands().len(), 1);
    assert_eq!(table.domain(), fixture.descriptor.domain());
    assert!(table.signature().starts_with(b"CLT1"));
    assert_resume_iteration(validated.lookup(17, &context).unwrap(), 0);
    assert_resume_iteration(
        validated.lookup(500_000_016, &context).unwrap(),
        499_999_999,
    );
    assert_resume_iteration(
        validated.lookup(1_000_000_016, &context).unwrap(),
        999_999_999,
    );
    assert!(validated.lookup(16, &context).is_err());
    assert!(validated.lookup(1_000_000_017, &context).is_err());
}

#[test]
fn adjacent_bands_cover_the_descriptor_domain_exactly() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(10, 10, &context).unwrap();
    let fixture = TopologyFixture::new(domain, &context);
    let table = CompletionLocusTable::new(
        &fixture.program,
        &fixture.descriptor,
        vec![
            terminal_band(StructuralDomain::new(10, 4, &context).unwrap(), &context),
            valid_resume_band(
                StructuralDomain::new(14, 6, &context).unwrap(),
                50,
                &context,
            ),
        ],
        &context,
    )
    .unwrap();
    let validated = table
        .validated(&fixture.program, &fixture.descriptor, &context)
        .unwrap();

    assert_eq!(table.bands()[0].domain().end_exclusive(), 14);
    assert_eq!(table.bands()[1].domain().start(), 14);
    assert_eq!(
        validated.lookup(13, &context).unwrap(),
        ResolvedCompletionOutcome::Terminal
    );
    assert_resume_iteration(validated.lookup(14, &context).unwrap(), 50);
    assert_resume_iteration(validated.lookup(19, &context).unwrap(), 55);
    table
        .validate_against(&fixture.program, &fixture.descriptor, &context)
        .unwrap();
}

#[test]
fn zero_length_domains_and_empty_tables_are_rejected() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    assert!(StructuralDomain::new(10, 0, &context).is_err());

    let domain = StructuralDomain::new(10, 1, &context).unwrap();
    let (program, descriptor) = descriptor(domain, 3, &context);
    assert!(CompletionLocusTable::new(&program, &descriptor, Vec::new(), &context).is_err());
}

#[test]
fn table_rejects_a_gap_between_bands() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let (program, descriptor) = descriptor(
        StructuralDomain::new(10, 10, &context).unwrap(),
        4,
        &context,
    );
    let bands = vec![
        terminal_band(StructuralDomain::new(10, 4, &context).unwrap(), &context),
        terminal_band(StructuralDomain::new(15, 5, &context).unwrap(), &context),
    ];

    assert!(CompletionLocusTable::new(&program, &descriptor, bands, &context).is_err());
}

#[test]
fn table_rejects_overlapping_bands() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let (program, descriptor) = descriptor(
        StructuralDomain::new(10, 10, &context).unwrap(),
        5,
        &context,
    );
    let bands = vec![
        terminal_band(StructuralDomain::new(10, 6, &context).unwrap(), &context),
        terminal_band(StructuralDomain::new(15, 5, &context).unwrap(), &context),
    ];

    assert!(CompletionLocusTable::new(&program, &descriptor, bands, &context).is_err());
}

#[test]
fn table_rejects_bands_in_the_wrong_order() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let (program, descriptor) = descriptor(
        StructuralDomain::new(10, 10, &context).unwrap(),
        6,
        &context,
    );
    let bands = vec![
        terminal_band(StructuralDomain::new(15, 5, &context).unwrap(), &context),
        terminal_band(StructuralDomain::new(10, 5, &context).unwrap(), &context),
    ];

    assert!(CompletionLocusTable::new(&program, &descriptor, bands, &context).is_err());
}

#[test]
fn table_rejects_incomplete_descriptor_coverage() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let (program, descriptor) = descriptor(
        StructuralDomain::new(10, 10, &context).unwrap(),
        7,
        &context,
    );
    let bands = vec![terminal_band(
        StructuralDomain::new(10, 9, &context).unwrap(),
        &context,
    )];

    assert!(CompletionLocusTable::new(&program, &descriptor, bands, &context).is_err());
}

#[test]
fn signature_corruption_is_rejected_without_allocation() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(10, 4, &context).unwrap();
    let (program, descriptor) = descriptor(domain.clone(), 8, &context);
    let mut table = CompletionLocusTable::new(
        &program,
        &descriptor,
        vec![terminal_band(domain, &context)],
        &context,
    )
    .unwrap();
    table.normalized_signature = Arc::from(&b"corrupt-table"[..]);

    let before = context.metrics();
    assert!(table.validate(&context).is_err());
    assert_eq!(context.metrics(), before);
}

#[test]
fn resigned_table_rejects_corrupt_nested_band_signature_without_allocation() {
    let limits = MaterializationLimits::default();
    let construction = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(10, 4, &construction).unwrap();
    let (program, descriptor) = descriptor(domain.clone(), 12, &construction);
    let mut table = CompletionLocusTable::new(
        &program,
        &descriptor,
        vec![terminal_band(domain, &construction)],
        &construction,
    )
    .unwrap();
    Arc::make_mut(&mut table.bands)[0].normalized_signature = Arc::from(&b"corrupt-band"[..]);
    table.normalized_signature = construction
        .build_signature("completion-locus table signature", |sink| {
            CompletionLocusTable::encode_fields(
                table.descriptor_signature.as_ref(),
                &table.domain,
                table.bands.as_ref(),
                sink,
            )
        })
        .unwrap();
    let validation = ConstructionContext::new(&limits).unwrap();

    assert!(table
        .validate_against(&program, &descriptor, &validation)
        .is_err());
    assert_eq!(validation.metrics().allocation_attempts, 0);
    assert_eq!(validation.metrics().signature_components, 0);
}

#[test]
fn descriptor_signature_mismatch_is_rejected() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(10, 4, &context).unwrap();
    let (program_a, descriptor_a) = descriptor(domain.clone(), 9, &context);
    let (program_b, descriptor_b) = descriptor(domain.clone(), 10, &context);
    let table = CompletionLocusTable::new(
        &program_a,
        &descriptor_a,
        vec![terminal_band(domain, &context)],
        &context,
    )
    .unwrap();

    table
        .validate_against(&program_a, &descriptor_a, &context)
        .unwrap();
    assert!(table
        .validate_against(&program_b, &descriptor_b, &context)
        .is_err());
}

#[test]
fn resume_rejects_nonexistent_target_at_construction_and_load() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(17, 10, &context).unwrap();
    let fixture = TopologyFixture::new(domain.clone(), &context);
    let missing_target = TemplateId(99);
    let invalid_continuation = ContinuationShapeFormula::Resume {
        target: missing_target,
        path: valid_resume_path(domain.clone(), 0, &context),
    };
    let invalid_band =
        CompletionLocusBand::new(domain.clone(), invalid_continuation.clone(), &context).unwrap();

    assert!(CompletionLocusTable::new(
        &fixture.program,
        &fixture.descriptor,
        vec![invalid_band],
        &context,
    )
    .is_err());

    let mut loaded = CompletionLocusTable::new(
        &fixture.program,
        &fixture.descriptor,
        vec![valid_resume_band(domain, 0, &context)],
        &context,
    )
    .unwrap();
    replace_first_continuation_and_resign(&mut loaded, invalid_continuation, &context);

    loaded.validate(&context).unwrap();
    assert!(loaded
        .validate_against(&fixture.program, &fixture.descriptor, &context)
        .is_err());
}

#[test]
fn resume_rejects_existing_target_that_disagrees_with_path_endpoint() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(17, 10, &context).unwrap();
    let fixture = TopologyFixture::new(domain.clone(), &context);
    let band = CompletionLocusBand::new(
        domain.clone(),
        ContinuationShapeFormula::Resume {
            target: TOPOLOGY_ALTERNATE_TARGET,
            path: valid_resume_path(domain, 0, &context),
        },
        &context,
    )
    .unwrap();

    assert!(
        CompletionLocusTable::new(&fixture.program, &fixture.descriptor, vec![band], &context,)
            .is_err()
    );
}

#[test]
fn resume_rejects_wrong_root_coordinate_kind_and_selector_bounds() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(17, 10, &context).unwrap();
    let fixture = TopologyFixture::new(domain.clone(), &context);
    let paths = [
        StructuralPathFormula::new(
            TOPOLOGY_SPAWN,
            domain.clone(),
            vec![StructuralCoordinateFormula::Spawn {
                template: TOPOLOGY_SPAWN,
                generation: SelectorFormula::affine(0, 1),
            }],
            &context,
        )
        .unwrap(),
        StructuralPathFormula::new(
            TOPOLOGY_ROOT,
            domain.clone(),
            vec![StructuralCoordinateFormula::Loop {
                template: TOPOLOGY_ROOT,
                iteration: SelectorFormula::affine(0, 1),
            }],
            &context,
        )
        .unwrap(),
        StructuralPathFormula::new(
            TOPOLOGY_ROOT,
            domain.clone(),
            vec![StructuralCoordinateFormula::Sequence {
                template: TOPOLOGY_ROOT,
                index: SelectorFormula::constant(4),
            }],
            &context,
        )
        .unwrap(),
        StructuralPathFormula::new(
            TOPOLOGY_ROOT,
            domain.clone(),
            vec![
                StructuralCoordinateFormula::Sequence {
                    template: TOPOLOGY_ROOT,
                    index: SelectorFormula::constant(1),
                },
                StructuralCoordinateFormula::Loop {
                    template: TOPOLOGY_LOOP,
                    iteration: SelectorFormula::constant(TOPOLOGY_CARDINALITY),
                },
            ],
            &context,
        )
        .unwrap(),
        StructuralPathFormula::new(
            TOPOLOGY_ROOT,
            domain.clone(),
            vec![
                StructuralCoordinateFormula::Sequence {
                    template: TOPOLOGY_ROOT,
                    index: SelectorFormula::constant(1),
                },
                StructuralCoordinateFormula::Loop {
                    template: TOPOLOGY_LOOP,
                    iteration: SelectorFormula::constant(0),
                },
                StructuralCoordinateFormula::Conditional {
                    template: TOPOLOGY_CONDITIONAL,
                    choice: SelectorFormula::constant(2),
                },
            ],
            &context,
        )
        .unwrap(),
        StructuralPathFormula::new(
            TOPOLOGY_ROOT,
            domain.clone(),
            vec![
                StructuralCoordinateFormula::Sequence {
                    template: TOPOLOGY_ROOT,
                    index: SelectorFormula::constant(0),
                },
                StructuralCoordinateFormula::Spawn {
                    template: TOPOLOGY_SPAWN,
                    generation: SelectorFormula::constant(TOPOLOGY_CARDINALITY),
                },
            ],
            &context,
        )
        .unwrap(),
        StructuralPathFormula::new(
            TOPOLOGY_ROOT,
            domain.clone(),
            vec![
                StructuralCoordinateFormula::Sequence {
                    template: TOPOLOGY_ROOT,
                    index: SelectorFormula::constant(2),
                },
                StructuralCoordinateFormula::Retry {
                    template: TOPOLOGY_RETRY,
                    attempt: SelectorFormula::constant(3),
                },
            ],
            &context,
        )
        .unwrap(),
        StructuralPathFormula::new(
            TOPOLOGY_ROOT,
            domain.clone(),
            vec![
                StructuralCoordinateFormula::Sequence {
                    template: TOPOLOGY_ROOT,
                    index: SelectorFormula::constant(3),
                },
                StructuralCoordinateFormula::ForkChild {
                    template: TOPOLOGY_FORK,
                    index: SelectorFormula::constant(2),
                },
            ],
            &context,
        )
        .unwrap(),
    ];

    for path in paths {
        let band = CompletionLocusBand::new(
            domain.clone(),
            ContinuationShapeFormula::Resume {
                target: TOPOLOGY_RESUME_TARGET,
                path,
            },
            &context,
        )
        .unwrap();
        assert!(CompletionLocusTable::new(
            &fixture.program,
            &fixture.descriptor,
            vec![band],
            &context,
        )
        .is_err());
    }
}

#[test]
fn completion_table_rejects_stale_program_revision() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(17, 10, &context).unwrap();
    let mut fixture = TopologyFixture::new(domain.clone(), &context);
    let table = CompletionLocusTable::new(
        &fixture.program,
        &fixture.descriptor,
        vec![valid_resume_band(domain, 0, &context)],
        &context,
    )
    .unwrap();
    fixture
        .program
        .insert(
            TemplateId(99),
            NodeTemplate::Operation(OperationTemplate::new("later-template", WorkAmount::new(1))),
        )
        .unwrap();

    assert!(table
        .validate_against(&fixture.program, &fixture.descriptor, &context)
        .is_err());
}

#[test]
fn completion_table_rejects_same_revision_different_program_content() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(17, 10, &context).unwrap();
    let fixture = TopologyFixture::new(domain.clone(), &context);
    let other_program = topology_program("different-completion-family");
    assert_eq!(fixture.program.revision(), other_program.revision());
    let table = CompletionLocusTable::new(
        &fixture.program,
        &fixture.descriptor,
        vec![valid_resume_band(domain, 0, &context)],
        &context,
    )
    .unwrap();

    assert!(table
        .validate_against(&other_program, &fixture.descriptor, &context)
        .is_err());
}

#[test]
fn completion_table_rejects_different_descriptor_with_same_program_authority_and_domain() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(17, 10, &context).unwrap();
    let fixture = TopologyFixture::new(domain.clone(), &context);
    let other_descriptor = fixture.alternate_descriptor(&context);
    let table = CompletionLocusTable::new(
        &fixture.program,
        &fixture.descriptor,
        vec![valid_resume_band(domain, 0, &context)],
        &context,
    )
    .unwrap();

    assert!(table
        .validate_against(&fixture.program, &other_descriptor, &context)
        .is_err());
}

#[test]
fn validated_lookup_does_not_verify_signatures_per_lookup() {
    let limits = MaterializationLimits::default();
    let context = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(17, 10, &context).unwrap();
    let fixture = TopologyFixture::new(domain.clone(), &context);
    let table = CompletionLocusTable::new(
        &fixture.program,
        &fixture.descriptor,
        vec![valid_resume_band(domain, 0, &context)],
        &context,
    )
    .unwrap();
    let validated = table
        .validated(&fixture.program, &fixture.descriptor, &context)
        .unwrap();
    let lookup_limits = MaterializationLimits {
        max_signature_bytes_per_component: 1,
        ..limits.clone()
    };
    let lookup_context = ConstructionContext::new(&lookup_limits).unwrap();

    assert_resume_iteration(validated.lookup(17, &lookup_context).unwrap(), 0);
    assert_resume_iteration(validated.lookup(21, &lookup_context).unwrap(), 4);
    assert_resume_iteration(validated.lookup(26, &lookup_context).unwrap(), 9);
    assert_eq!(lookup_context.metrics().signature_components, 0);
}

#[test]
fn resume_path_depth_limit_fails_before_table_allocation() {
    let limits = MaterializationLimits::default();
    let construction = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(17, 10, &construction).unwrap();
    let fixture = TopologyFixture::new(domain.clone(), &construction);
    let band = valid_resume_band(domain, 0, &construction);
    let limited_limits = MaterializationLimits {
        max_execution_path_depth: 2,
        ..limits.clone()
    };
    let limited = ConstructionContext::new(&limited_limits).unwrap();

    let error =
        CompletionLocusTable::new(&fixture.program, &fixture.descriptor, vec![band], &limited)
            .unwrap_err();
    assert!(matches!(
        error,
        EngineV2Error::ConstructionLimit {
            authority: "structural execution-path depth",
            kind: ConstructionLimitKind::Depth,
            requested: 3,
            limit: 2,
        }
    ));
    assert_eq!(limited.metrics().allocation_attempts, 0);
}

#[test]
fn band_limit_fails_before_owned_allocation() {
    let limits = MaterializationLimits::default();
    let construction = ConstructionContext::new(&limits).unwrap();
    let domain = StructuralDomain::new(10, 4, &construction).unwrap();
    let (program, descriptor) = descriptor(domain, 11, &construction);
    let bands = vec![
        terminal_band(
            StructuralDomain::new(10, 2, &construction).unwrap(),
            &construction,
        ),
        terminal_band(
            StructuralDomain::new(12, 2, &construction).unwrap(),
            &construction,
        ),
    ];
    let mut limited = limits.clone();
    limited.max_partition_breakpoints = 1;
    let limited_context = ConstructionContext::new(&limited).unwrap();

    let error =
        CompletionLocusTable::new(&program, &descriptor, bands, &limited_context).unwrap_err();
    assert!(matches!(
        error,
        EngineV2Error::ConstructionLimit {
            authority: "completion-locus band count",
            kind: ConstructionLimitKind::Count,
            requested: 2,
            limit: 1,
        }
    ));
    assert_eq!(limited_context.metrics().allocation_attempts, 0);
}
