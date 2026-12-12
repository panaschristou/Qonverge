use super::*;
use crate::engine_v2::{
    ConditionalTemplate, ControlCoordinate, CursorState, EngineV2Error, ExecutionPath, InstanceId,
    InstanceIdAllocator, JobId, MaterializationBlock, NodeTemplate, OperationTemplate, Program,
    SequenceTemplate, TemplateId, WorkAmount,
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
            .ok_or(EngineV2Error::IdentityOverflow("test instance"))?;
        Ok(id)
    }
}

fn decision() -> DecisionIdentity {
    DecisionIdentity {
        job: JobId(1),
        site: TemplateId(2),
        path: ExecutionPath::new(
            TemplateId(3),
            vec![ControlCoordinate::Sequence {
                template: TemplateId(4),
                index: 5,
            }],
        ),
    }
}

fn key() -> RandomKey {
    RandomKey::new(decision(), 6, 7)
}

#[test]
fn keyed_decision_is_invariant_to_unrelated_instance_allocation() {
    let job = JobId(23);
    let prefix = TemplateId(1);
    let branch = TemplateId(2);
    let decision = TemplateId(3);
    let root = TemplateId(4);
    let mut program = Program::new();
    program
        .insert(
            prefix,
            NodeTemplate::Operation(OperationTemplate::new("prefix", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(
            branch,
            NodeTemplate::Operation(OperationTemplate::new("branch", WorkAmount::new(1))),
        )
        .unwrap();
    program
        .insert(
            decision,
            NodeTemplate::Conditional(ConditionalTemplate::new(vec![branch])),
        )
        .unwrap();
    program
        .insert(
            root,
            NodeTemplate::Sequence(SequenceTemplate::new(vec![prefix, decision])),
        )
        .unwrap();
    program.set_root(job, root).unwrap();

    let mut first_cursor = CursorState::at_root(root);
    let mut first_ids = TestIds::default();
    let first_prefix = first_cursor
        .materialize_ready(&program, job, &mut first_ids)
        .unwrap();
    first_cursor
        .complete_instance(first_prefix.instances[0].id)
        .unwrap();
    let first_block = first_cursor
        .materialize_ready(&program, job, &mut first_ids)
        .unwrap();
    assert_eq!(
        first_block.blocked,
        Some(MaterializationBlock::BranchChoice(decision))
    );
    let first_identity = first_cursor.decision_identity(job, decision).unwrap();

    let mut shifted_cursor = CursorState::at_root(root);
    let mut shifted_ids = TestIds::default();
    for _ in 0..64 {
        shifted_ids.allocate_instance().unwrap();
    }
    let shifted_prefix = shifted_cursor
        .materialize_ready(&program, job, &mut shifted_ids)
        .unwrap();
    shifted_cursor
        .complete_instance(shifted_prefix.instances[0].id)
        .unwrap();
    shifted_cursor
        .materialize_ready(&program, job, &mut shifted_ids)
        .unwrap();
    let shifted_identity = shifted_cursor.decision_identity(job, decision).unwrap();

    assert_ne!(first_prefix.instances[0].id, shifted_prefix.instances[0].id);
    assert_eq!(first_identity, shifted_identity);
    let rng = DeterministicRng::new(42);
    assert_eq!(
        rng.sample_decision_u64(&first_identity, 7),
        rng.sample_decision_u64(&shifted_identity, 7)
    );
}

#[test]
fn keyed_v1_has_a_stable_cross_version_vector() {
    let oracle = RandomOracle::new(RandomAlgorithm::KeyedV1, 42);

    assert_eq!(oracle.draw_u64(key()), 0x9f1e_c9f2_6a17_4093);
}

#[test]
fn keyed_arrival_v1_has_stable_namespaced_vectors() {
    let oracle = RandomOracle::new(RandomAlgorithm::KeyedV1, 42);
    let first = ArrivalRandomKeyV1::new(17, 0, ArrivalDrawKindV1::Interarrival, 0);

    assert_eq!(oracle.draw_arrival_u64_v1(first), 0x86f6_9825_9121_4527);
    assert_eq!(
        oracle.draw_arrival_u64_v1(ArrivalRandomKeyV1::new(
            17,
            0,
            ArrivalDrawKindV1::Interarrival,
            1,
        )),
        0xfc70_6b72_81a1_81e9
    );
    assert_eq!(
        oracle.draw_arrival_u64_v1(ArrivalRandomKeyV1::new(
            17,
            2,
            ArrivalDrawKindV1::StateSwitch,
            0,
        )),
        0x6f58_3156_93f9_de1e
    );

    let before = oracle.draw_arrival_u64_v1(first);
    for draw in 0..64 {
        let _ = oracle.draw_u64(RandomKey::new(decision(), 999, draw));
    }
    assert_eq!(oracle.draw_arrival_u64_v1(first), before);
}

#[test]
fn keyed_v1_hashes_seed_and_every_random_key_field() {
    let oracle = RandomOracle::new(RandomAlgorithm::KeyedV1, 42);
    let base_key = key();
    let base = oracle.draw_u64(base_key.clone());

    assert_ne!(
        base,
        RandomOracle::new(RandomAlgorithm::KeyedV1, 43).draw_u64(base_key.clone())
    );
    assert_ne!(
        base,
        RandomOracle::new(RandomAlgorithm::KeyedV1, 42).draw_u64(RandomKey::new(
            DecisionIdentity {
                job: JobId(2),
                ..decision()
            },
            6,
            7,
        ))
    );
    assert_ne!(
        base,
        RandomOracle::new(RandomAlgorithm::KeyedV1, 42).draw_u64(RandomKey::new(
            DecisionIdentity {
                path: ExecutionPath::new(
                    TemplateId(3),
                    vec![ControlCoordinate::Sequence {
                        template: TemplateId(8),
                        index: 5,
                    }],
                ),
                ..decision()
            },
            6,
            7,
        ))
    );
    assert_ne!(
        base,
        RandomOracle::new(RandomAlgorithm::KeyedV1, 42).draw_u64(RandomKey::new(
            DecisionIdentity {
                path: ExecutionPath::new(
                    TemplateId(3),
                    vec![ControlCoordinate::Loop {
                        template: TemplateId(4),
                        iteration: 5,
                    }],
                ),
                ..decision()
            },
            6,
            7,
        ))
    );
    assert_ne!(
        base,
        RandomOracle::new(RandomAlgorithm::KeyedV1, 42).draw_u64(RandomKey::new(
            DecisionIdentity {
                path: ExecutionPath::new(
                    TemplateId(3),
                    vec![
                        ControlCoordinate::Sequence {
                            template: TemplateId(4),
                            index: 5,
                        },
                        ControlCoordinate::Retry {
                            template: TemplateId(9),
                            attempt: 10,
                        },
                    ],
                ),
                ..decision()
            },
            6,
            7,
        ))
    );
    assert_ne!(
        base,
        RandomOracle::new(RandomAlgorithm::KeyedV1, 42).draw_u64(RandomKey::new(
            DecisionIdentity {
                site: TemplateId(3),
                ..decision()
            },
            6,
            7,
        ))
    );
    assert_ne!(
        base,
        RandomOracle::new(RandomAlgorithm::KeyedV1, 42).draw_u64(RandomKey::new(
            DecisionIdentity {
                path: ExecutionPath::new(
                    TemplateId(8),
                    vec![ControlCoordinate::Sequence {
                        template: TemplateId(4),
                        index: 5,
                    }],
                ),
                ..decision()
            },
            6,
            7,
        ))
    );
    assert_ne!(
        base,
        RandomOracle::new(RandomAlgorithm::KeyedV1, 42).draw_u64(RandomKey::new(
            DecisionIdentity {
                path: ExecutionPath::new(
                    TemplateId(3),
                    vec![ControlCoordinate::Sequence {
                        template: TemplateId(4),
                        index: 8,
                    }],
                ),
                ..decision()
            },
            6,
            7,
        ))
    );
    assert_ne!(
        base,
        RandomOracle::new(RandomAlgorithm::KeyedV1, 42).draw_u64(RandomKey::new(decision(), 8, 7))
    );
    assert_ne!(
        base,
        RandomOracle::new(RandomAlgorithm::KeyedV1, 42).draw_u64(RandomKey::new(decision(), 6, 8))
    );
}

#[test]
fn keyed_v1_draw_lookup_is_independent_of_request_order() {
    let first = RandomKey::new(decision(), 6, 7);
    let second = RandomKey::new(decision(), 6, 8);
    let left = RandomOracle::new(RandomAlgorithm::KeyedV1, 42);
    let right = RandomOracle::new(RandomAlgorithm::KeyedV1, 42);

    let left_first = left.draw_u64(first.clone());
    let left_second = left.draw_u64(second.clone());
    let right_second = right.draw_u64(second);
    let right_first = right.draw_u64(first);

    assert_eq!(left_first, right_first);
    assert_eq!(left_second, right_second);
}

#[test]
fn replay_rejects_duplicate_missing_extra_seed_and_forged_draws_without_mutation() {
    let first = RandomKey::new(decision(), 6, 7);
    let second = RandomKey::new(decision(), 6, 8);
    let expected = vec![first.clone(), second.clone()];
    let expected_before = expected.clone();
    let oracle = RandomOracle::new(RandomAlgorithm::KeyedV1, 42);
    let valid = RandomTranscriptV1::from_oracle(&oracle, &expected).unwrap();

    assert!(oracle.verify_replay(&expected, &valid).is_ok());

    let mut duplicate = valid.clone();
    duplicate.entries.push(duplicate.entries[0].clone());
    let duplicate_before = duplicate.clone();
    assert!(matches!(
        oracle.verify_replay(&expected, &duplicate),
        Err(EngineV2Error::RandomReplayDuplicateKey)
    ));
    assert_eq!(expected, expected_before);
    assert_eq!(duplicate, duplicate_before);

    let mut missing = valid.clone();
    missing.entries.pop();
    assert!(matches!(
        oracle.verify_replay(&expected, &missing),
        Err(EngineV2Error::RandomReplayMissingDraw)
    ));

    let mut extra = valid.clone();
    extra.entries.push(RandomTranscriptEntryV1 {
        algorithm: RandomTranscriptAlgorithmV1::KeyedV1,
        seed_authority: 42,
        key: RandomKey::new(decision(), 6, 9),
        result: RandomOracle::new(RandomAlgorithm::KeyedV1, 42).draw_u64(RandomKey::new(
            decision(),
            6,
            9,
        )),
    });
    assert!(matches!(
        oracle.verify_replay(&expected, &extra),
        Err(EngineV2Error::RandomReplayExtraDraw)
    ));

    let mut wrong_seed = valid.clone();
    wrong_seed.entries[0].seed_authority ^= 1;
    assert!(matches!(
        oracle.verify_replay(&expected, &wrong_seed),
        Err(EngineV2Error::RandomReplayWrongSeedAuthority)
    ));

    let mut forged = valid;
    forged.entries[0].result ^= 1;
    assert!(matches!(
        oracle.verify_replay(&expected, &forged),
        Err(EngineV2Error::RandomReplayForgedResult)
    ));
}

#[test]
fn replay_rejects_unsupported_wire_algorithms_before_accepting_any_draw() {
    let expected = vec![key()];
    let oracle = RandomOracle::new(RandomAlgorithm::KeyedV1, 42);
    let valid = RandomTranscriptV1::from_oracle(&oracle, &expected).unwrap();

    for algorithm in [
        RandomTranscriptAlgorithmV1::KeyedV0,
        RandomTranscriptAlgorithmV1::Unsupported(2),
    ] {
        let mut replay = valid.clone();
        replay.entries[0].algorithm = algorithm;

        assert!(matches!(
            oracle.verify_replay(&expected, &replay),
            Err(EngineV2Error::RandomReplayWrongAlgorithm)
        ));
    }
}

#[test]
fn replay_validation_is_independent_of_transcript_entry_order() {
    let expected = vec![
        RandomKey::new(decision(), 6, 7),
        RandomKey::new(decision(), 6, 8),
        RandomKey::new(decision(), 6, 9),
    ];
    let oracle = RandomOracle::new(RandomAlgorithm::KeyedV1, 42);
    let mut replay = RandomTranscriptV1::from_oracle(&oracle, &expected).unwrap();
    replay.entries.rotate_left(1);

    assert!(oracle.verify_replay(&expected, &replay).is_ok());
}

#[test]
fn draw_unit53_uses_open_interval_endpoints() {
    assert_eq!(RandomOracle::unit53_from_u64(0), 2_f64.powi(-54));
    let upper = f64::from_bits(1.0_f64.to_bits() - 1);
    assert_eq!(RandomOracle::unit53_from_u64(u64::MAX), upper);
    assert!(RandomOracle::unit53_from_u64(u64::MAX) < 1.0);

    let oracle = RandomOracle::new(RandomAlgorithm::KeyedV1, 42);
    let unit = oracle.draw_unit53(key());
    assert!(unit > 0.0);
    assert!(unit < 1.0);
}

#[test]
fn draw_unit53_uses_midpoint_rounding_for_interior_values() {
    let result = 1_u64 << 11;
    assert_eq!(
        RandomOracle::unit53_from_u64(result),
        1.5 * (1.0 / ((1_u64 << 53) as f64))
    );
}
