use super::*;
use crate::engine_v2::resource::RoutePolicy;

const GENERATED: [TemplateId; 4] = [
    TemplateId(10),
    TemplateId(11),
    TemplateId(12),
    TemplateId(13),
];
const SEND_DQC: TemplateId = TemplateId(14);
const DQC_CONTROLLER: TemplateId = TemplateId(15);
const DQC_SERVICE: TemplateId = TemplateId(16);
const PROBE: TemplateId = TemplateId(17);
const ACQUIRE: TemplateId = TemplateId(18);
const RELEASE: TemplateId = TemplateId(19);
const EXECUTE: TemplateId = TemplateId(20);
const SHED: TemplateId = TemplateId(21);
const CONDITIONAL: TemplateId = TemplateId(22);

fn operation(name: &str, resource: ResourceClass) -> NodeTemplate {
    let scheduling = OperationScheduling {
        resource,
        ..OperationScheduling::default()
    };
    NodeTemplate::Operation(
        OperationTemplate::new(name, WorkAmount::new(1)).with_scheduling(scheduling),
    )
}

fn transfer() -> NodeTemplate {
    NodeTemplate::Transfer(TransferTemplate {
        stage: "TRANSFER".to_string(),
        source: ResourceId(1),
        destination: ResourceId(2),
        payload_bytes: 1,
        route_policy: RoutePolicy::ShortestPathLatency,
        duration_override: None,
        persistent_output_buffer: None,
    })
}

fn decision() -> QualityLoadSheddingDecision {
    QualityLoadSheddingDecision {
        extra_reads: 2,
        size_gate_exceeded: false,
        relative_amplification_gate_exceeded: false,
        time_advantage_factor_bits: 1.5_f64.to_bits(),
        generated_tasks: GENERATED.to_vec(),
        first_pending_pre_dqc_probe: Some(PROBE),
        send_dqc: SEND_DQC,
        dqc_controller: DQC_CONTROLLER,
        dqc_service: DQC_SERVICE,
    }
}

fn quality_conditional(decision: QualityLoadSheddingDecision) -> NodeTemplate {
    NodeTemplate::Conditional(
        ConditionalTemplate::with_resolver(
            vec![EXECUTE, SHED],
            BranchResolver::Adaptive {
                site: DecisionSiteId(1),
                predicate: AdaptivePredicate::QualityLoadShedding(decision),
            },
        )
        .unwrap(),
    )
}

fn quality_program() -> Program {
    let mut program = Program::new();
    for (id, name, resource) in [
        (GENERATED[0], "QA_CTRL_PROGRAM", ResourceClass::QaCtrl),
        (GENERATED[1], "QA", ResourceClass::Qa),
        (GENERATED[2], "QA_CTRL_READOUT", ResourceClass::QaCtrl),
        (DQC_CONTROLLER, "DQC_CTRL_STAGE", ResourceClass::DqcCtrl),
        (DQC_SERVICE, "DQC", ResourceClass::Dqc),
        (PROBE, "COMPILATION_ANALYZE", ResourceClass::Cpu),
    ] {
        program.insert(id, operation(name, resource)).unwrap();
    }
    program.insert(GENERATED[3], transfer()).unwrap();
    program.insert(SEND_DQC, transfer()).unwrap();

    let ownership = OwnershipTemplate::DqcExclusive {
        device: ResourceId(3),
        qubits: 1,
    };
    program
        .insert(
            ACQUIRE,
            NodeTemplate::Acquire(AcquireTemplate {
                ownership: ownership.clone(),
            }),
        )
        .unwrap();
    program
        .insert(
            RELEASE,
            NodeTemplate::Release(ReleaseTemplate { ownership }),
        )
        .unwrap();
    program
        .register_dqc_lifecycle(DqcOwnershipLifecycle {
            acquire: ACQUIRE,
            services: vec![DQC_SERVICE],
            release: RELEASE,
        })
        .unwrap();
    program
        .insert(
            EXECUTE,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                PROBE,
                SEND_DQC,
                ACQUIRE,
                DQC_CONTROLLER,
                DQC_SERVICE,
                RELEASE,
            ])),
        )
        .unwrap();
    program
        .insert(
            SHED,
            NodeTemplate::Sequence(SequenceTemplate::new(GENERATED.to_vec())),
        )
        .unwrap();
    program
        .insert(CONDITIONAL, quality_conditional(decision()))
        .unwrap();
    program.set_root(JobId(1), CONDITIONAL).unwrap();
    program
}

#[test]
fn quality_execute_branch_owns_one_complete_lifecycle() {
    quality_program().validate().unwrap();
}

#[test]
fn quality_references_reject_unknown_and_wrong_roles() {
    let mut unknown = quality_program();
    let mut changed = decision();
    changed.send_dqc = TemplateId(99);
    unknown
        .replace(CONDITIONAL, quality_conditional(changed))
        .unwrap();
    assert!(unknown
        .validate()
        .unwrap_err()
        .to_string()
        .contains("quality load-shedding SEND_DQC reference"));

    let mut wrong_controller = quality_program();
    wrong_controller
        .replace(
            DQC_CONTROLLER,
            operation("DQC_CTRL_STAGE", ResourceClass::QaCtrl),
        )
        .unwrap();
    assert!(wrong_controller
        .validate()
        .unwrap_err()
        .to_string()
        .contains("quality load-shedding DQC controller reference"));

    let mut wrong_probe = quality_program();
    wrong_probe
        .replace(PROBE, operation("POST", ResourceClass::Cpu))
        .unwrap();
    assert!(wrong_probe
        .validate()
        .unwrap_err()
        .to_string()
        .contains("quality load-shedding probe reference"));
}

#[test]
fn quality_references_are_branch_exclusive() {
    let mut generated_in_execute = quality_program();
    generated_in_execute
        .replace(
            EXECUTE,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                GENERATED[0],
                PROBE,
                SEND_DQC,
                ACQUIRE,
                DQC_CONTROLLER,
                DQC_SERVICE,
                RELEASE,
            ])),
        )
        .unwrap();
    assert!(generated_in_execute
        .validate()
        .unwrap_err()
        .to_string()
        .contains("quality load-shedding generated reference"));

    let mut service_in_shed = quality_program();
    service_in_shed
        .replace(
            SHED,
            NodeTemplate::Sequence(SequenceTemplate::new(
                GENERATED.iter().copied().chain([DQC_SERVICE]).collect(),
            )),
        )
        .unwrap();
    assert!(service_in_shed
        .validate()
        .unwrap_err()
        .to_string()
        .contains("quality load-shedding DQC service reference"));
}

#[test]
fn quality_lifecycle_rejects_reversed_or_repeated_execute_projection() {
    for children in [
        vec![
            PROBE,
            SEND_DQC,
            DQC_SERVICE,
            ACQUIRE,
            DQC_CONTROLLER,
            RELEASE,
        ],
        vec![
            PROBE,
            SEND_DQC,
            ACQUIRE,
            DQC_CONTROLLER,
            DQC_SERVICE,
            RELEASE,
            DQC_SERVICE,
        ],
    ] {
        let mut malformed = quality_program();
        malformed
            .replace(
                EXECUTE,
                NodeTemplate::Sequence(SequenceTemplate::new(children)),
            )
            .unwrap();
        assert!(malformed.validate().is_err());
    }
}

#[test]
fn quality_execute_branch_must_own_the_complete_lifecycle() {
    let root = TemplateId(23);
    let mut program = quality_program();
    program
        .replace(
            EXECUTE,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                PROBE,
                SEND_DQC,
                DQC_CONTROLLER,
                DQC_SERVICE,
            ])),
        )
        .unwrap();
    program
        .insert(
            root,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![ACQUIRE, CONDITIONAL, RELEASE])),
        )
        .unwrap();
    program.set_root(JobId(1), root).unwrap();
    assert!(program.validate().is_err());
}

#[test]
fn quality_signed_references_must_not_escape_their_conditional() {
    let root = TemplateId(23);
    let mut program = quality_program();
    program
        .insert(
            root,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![PROBE, CONDITIONAL])),
        )
        .unwrap();
    program.set_root(JobId(1), root).unwrap();
    assert!(program.validate().is_err());

    let mut other_job = quality_program();
    other_job.set_root(JobId(2), PROBE).unwrap();
    assert!(other_job.validate().is_err());
}

#[test]
fn quality_references_preserve_signed_execution_order() {
    let mut reordered_generated = quality_program();
    reordered_generated
        .replace(
            SHED,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                GENERATED[1],
                GENERATED[0],
                GENERATED[2],
                GENERATED[3],
            ])),
        )
        .unwrap();
    assert!(reordered_generated
        .validate()
        .unwrap_err()
        .to_string()
        .contains("generated references have invalid branch order or cardinality"));

    let mut reordered_execute = quality_program();
    reordered_execute
        .replace(
            EXECUTE,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![
                SEND_DQC,
                PROBE,
                ACQUIRE,
                DQC_CONTROLLER,
                DQC_SERVICE,
                RELEASE,
            ])),
        )
        .unwrap();
    assert!(reordered_execute
        .validate()
        .unwrap_err()
        .to_string()
        .contains("execute references have invalid branch order or cardinality"));
}
