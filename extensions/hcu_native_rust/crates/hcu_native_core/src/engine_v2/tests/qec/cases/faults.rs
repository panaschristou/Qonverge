use crate::engine_v2::{
    ControlCoordinate, DecisionIdentity, DurationTick, EventPayload, ExecutionPath, ExecutionScope,
    FaultAction, InstanceStatus, JobId, Kernel, LaneId, LogicalOpId, NodeTemplate, Probability,
    Program, QecDetectionDrawKindV1, QecFaultPolicy, QecPhase, QecProcessEdit, QecRoundRandomKeyV1,
    QecStore, QecTransitionKind, RandomKey, ResourceAvailability, ResourceId, RetryLockPolicy,
    RetryPolicy, RetryScope, TemplateId, Tick, WindowPolicy, QEC_DETECTION_RANDOM_STREAM_V1,
};

use super::fixtures;

#[test]
fn retry_policy_rejects_an_empty_attempt_budget_and_resolves_a_typed_action() {
    let delay = DurationTick::new(17).unwrap();
    assert!(
        RetryPolicy::new(RetryScope::FullSegment, 0, delay, RetryLockPolicy::Release,).is_err()
    );

    let policy =
        RetryPolicy::new(RetryScope::FullSegment, 3, delay, RetryLockPolicy::Preserve).unwrap();

    assert_eq!(policy.scope(), RetryScope::FullSegment);
    assert_eq!(policy.max_attempts(), 3);
    assert_eq!(policy.delay(), delay);
    assert_eq!(policy.lock_policy(), RetryLockPolicy::Preserve);
    assert!(policy.permits_retry_after(0));
    assert!(policy.permits_retry_after(1));
    assert!(!policy.permits_retry_after(2));
    assert_eq!(
        policy.fault_action(),
        FaultAction::Retry {
            scope: RetryScope::FullSegment,
            delay,
        }
    );
}

#[test]
fn native_profile_quantizes_detection_probabilities_and_rejects_malformed_values() {
    let mut config = fixtures::calibrated_config(2);
    config.runtime.qec.logical_error_per_round = 0.02;
    config.runtime.qec.loss_detection_rate = 0.9;
    config.runtime.qec.erasure_conversion_gain = 0.5;
    let profile = crate::engine_v2::QecProfile::from_native(
        &config,
        &fixtures::qec_job(41),
        fixtures::qec_binding(),
    )
    .unwrap();

    assert_eq!(
        profile.fault_policy.logical_error_per_round().units(),
        20_000_000_000
    );
    assert_eq!(
        profile.fault_policy.loss_detection_rate().units(),
        900_000_000_000
    );
    assert_eq!(
        profile.fault_policy.erasure_conversion_gain().units(),
        500_000_000_000
    );
    assert_eq!(profile.fault_policy.action(), &FaultAction::FailJob);

    for (field, invalid) in [
        ("logical_error_per_round", f64::NAN),
        ("loss_detection_rate", -0.01),
        ("erasure_conversion_gain", 1.01),
        ("logical_error_per_round", f64::INFINITY),
    ] {
        let mut malformed = fixtures::calibrated_config(2);
        match field {
            "logical_error_per_round" => {
                malformed.runtime.qec.logical_error_per_round = invalid;
            }
            "loss_detection_rate" => malformed.runtime.qec.loss_detection_rate = invalid,
            "erasure_conversion_gain" => {
                malformed.runtime.qec.erasure_conversion_gain = invalid;
            }
            _ => unreachable!(),
        }
        let error = crate::engine_v2::QecProfile::from_native(
            &malformed,
            &fixtures::qec_job(41),
            fixtures::qec_binding(),
        )
        .unwrap_err();
        assert!(error.to_string().contains(field));
    }
}

#[test]
fn versioned_round_keys_pin_every_logical_identity_coordinate() {
    let identity = LogicalOpId::new(JobId(7), TemplateId(13), 17, 19, 23, 29).with_scope(
        ExecutionScope::root()
            .child(TemplateId(31), 37)
            .child(TemplateId(41), 43),
    );
    let expected_path = ExecutionPath::new(
        identity.template,
        vec![
            ControlCoordinate::Spawn {
                template: TemplateId(31),
                generation: 37,
            },
            ControlCoordinate::Spawn {
                template: TemplateId(41),
                generation: 43,
            },
            ControlCoordinate::Sequence {
                template: identity.template,
                index: identity.iteration,
            },
            ControlCoordinate::Conditional {
                template: identity.template,
                choice: identity.branch,
            },
            ControlCoordinate::Retry {
                template: identity.template,
                attempt: identity.attempt,
            },
            ControlCoordinate::Spawn {
                template: identity.template,
                generation: identity.instance,
            },
        ],
    );
    assert_eq!(QEC_DETECTION_RANDOM_STREAM_V1, 0x5145_4344_5631_0001);

    for (kind, draw) in [
        (QecDetectionDrawKindV1::LogicalError, 0),
        (QecDetectionDrawKindV1::LossDetection, 1),
        (QecDetectionDrawKindV1::ErasureConversion, 2),
    ] {
        assert_eq!(
            QecRoundRandomKeyV1::new(identity.clone(), kind).random_key(),
            RandomKey::new(
                DecisionIdentity {
                    job: identity.job,
                    site: identity.template,
                    path: expected_path.clone(),
                },
                QEC_DETECTION_RANDOM_STREAM_V1,
                draw,
            )
        );
    }

    let base = QecRoundRandomKeyV1::new(identity.clone(), QecDetectionDrawKindV1::LogicalError)
        .random_key();
    let variants = [
        LogicalOpId::new(JobId(8), TemplateId(13), 17, 19, 23, 29)
            .with_scope(identity.scope.clone()),
        LogicalOpId::new(JobId(7), TemplateId(14), 17, 19, 23, 29)
            .with_scope(identity.scope.clone()),
        LogicalOpId::new(JobId(7), TemplateId(13), 18, 19, 23, 29)
            .with_scope(identity.scope.clone()),
        LogicalOpId::new(JobId(7), TemplateId(13), 17, 20, 23, 29)
            .with_scope(identity.scope.clone()),
        LogicalOpId::new(JobId(7), TemplateId(13), 17, 19, 24, 29)
            .with_scope(identity.scope.clone()),
        LogicalOpId::new(JobId(7), TemplateId(13), 17, 19, 23, 30)
            .with_scope(identity.scope.clone()),
        LogicalOpId::new(JobId(7), TemplateId(13), 17, 19, 23, 29)
            .with_scope(ExecutionScope::root().child(TemplateId(31), 38)),
    ];
    for variant in variants {
        assert_ne!(
            base,
            QecRoundRandomKeyV1::new(variant, QecDetectionDrawKindV1::LogicalError).random_key()
        );
    }
}

#[test]
fn fixed_seed_round_detection_replays_exactly_and_draws_each_kind_once() {
    let mut profile = fixtures::profile(1);
    profile.fault_policy = detection_policy(
        200_000_000_000,
        900_000_000_000,
        500_000_000_000,
        FaultAction::FailJob,
    );
    let (program, process) = fixtures::lower_process_with_profile(profile);
    let identity = phase_identity(process.readout, 0, 0, 101);
    let first = QecStore::from_program(&program)
        .unwrap()
        .plan_phase_completion_with_seed(&program, &identity, 11)
        .unwrap()
        .unwrap();
    let replay = QecStore::from_program(&program)
        .unwrap()
        .plan_phase_completion_with_seed(&program, &identity, 11)
        .unwrap()
        .unwrap();

    assert_eq!(first, replay);
    let detection = first.round_detection.as_ref().unwrap();
    assert_eq!(detection.draws().len(), 3);
    assert_eq!(
        detection
            .draws()
            .iter()
            .map(|draw| draw.key.kind)
            .collect::<Vec<_>>(),
        vec![
            QecDetectionDrawKindV1::LogicalError,
            QecDetectionDrawKindV1::LossDetection,
            QecDetectionDrawKindV1::ErasureConversion,
        ]
    );

    let shifted_identity = phase_identity(process.readout, 0, 0, 102);
    let shifted = QecStore::from_program(&program)
        .unwrap()
        .plan_phase_completion_with_seed(&program, &shifted_identity, 11)
        .unwrap()
        .unwrap();
    assert_ne!(first.round_detection, shifted.round_detection);
}

#[test]
fn detected_faults_are_reversible_and_expose_the_resolved_action() {
    let delay = DurationTick::new(9).unwrap();
    let action = FaultAction::Retry {
        scope: RetryScope::FullSegment,
        delay,
    };
    let mut profile = fixtures::profile(1);
    profile.fault_policy = detection_policy(
        Probability::DENOMINATOR,
        Probability::DENOMINATOR,
        Probability::DENOMINATOR,
        action.clone(),
    );
    let (program, process) = fixtures::lower_process_with_profile(profile);
    let mut qec = QecStore::from_program(&program).unwrap();
    let before = qec.clone();
    let before_signature = qec_signature(&qec);
    let edit = qec
        .plan_phase_completion_with_seed(&program, &phase_identity(process.readout, 0, 0, 1), 11)
        .unwrap()
        .unwrap();

    assert_eq!(edit.resolved_fault_action(), Some(&action));
    assert_eq!(
        edit.after.as_ref().unwrap().detection,
        crate::engine_v2::QecDetectionState {
            logical_errors: 1,
            detected_losses: 1,
            erasure_hints: 1,
        }
    );
    let mut forged = edit.clone();
    forged.round_detection.as_mut().unwrap().draws[0].result ^= 1;
    assert!(qec
        .preflight_edits(&program, std::slice::from_ref(&forged), true)
        .is_err());

    apply_edit(&mut qec, &program, &edit);
    let applied = qec.clone();
    let applied_signature = qec_signature(&qec);
    assert_ne!(applied_signature, before_signature);
    assert_eq!(qec.state(process.job).unwrap().round_detection_count(), 1);
    assert_eq!(
        qec.state(process.job).unwrap().round_detection(0).unwrap(),
        edit.round_detection.as_ref().unwrap()
    );

    revert_edit(&mut qec, &program, &edit);
    assert_eq!(qec, before);
    assert_eq!(qec_signature(&qec), before_signature);
    apply_edit(&mut qec, &program, &edit);
    assert_eq!(qec, applied);
    assert_eq!(qec_signature(&qec), applied_signature);
}

#[test]
fn one_retry_policy_controls_lowering_and_the_reversible_qec_reset() {
    let delay = DurationTick::new(13).unwrap();
    let retry =
        RetryPolicy::new(RetryScope::FullSegment, 4, delay, RetryLockPolicy::Preserve).unwrap();
    let mut profile = fixtures::profile(3);
    profile.fault_policy = detection_policy(Probability::DENOMINATOR, 0, 0, retry.fault_action())
        .with_retry_policy(retry.clone())
        .unwrap();
    let (program, process) = fixtures::lower_process_with_profile(profile);

    let NodeTemplate::Retry(root) = program.template(process.root).unwrap() else {
        panic!("QEC process root must be the authoritative retry node");
    };
    assert_eq!(root.body, process.segment);
    assert_eq!(root.max_attempts, retry.max_attempts());

    let mut qec = QecStore::from_program(&program).unwrap();
    let before = qec_signature(&qec);
    let completion = qec
        .plan_phase_completion_with_seed(&program, &phase_identity(process.readout, 0, 0, 1), 11)
        .unwrap()
        .unwrap();
    let reset = qec.plan_retry_after(&program, &completion).unwrap();

    assert_eq!(reset.transition, QecTransitionKind::Retry);
    assert_eq!(reset.retry_attempt, Some(1));
    assert_eq!(reset.before, completion.after);
    let reset_state = reset.after.as_ref().unwrap();
    assert_eq!(reset_state.attempt, 1);
    assert_eq!(
        (
            reset_state.produced,
            reset_state.transferred,
            reset_state.admitted,
            reset_state.decoded,
            reset_state.feedback_transferred,
            reset_state.applied,
            reset_state.committed,
        ),
        (0, 0, 0, 0, 0, 0, 0)
    );
    assert_eq!(reset_state.detection, Default::default());

    let edits = [completion, reset];
    qec.preflight_edits(&program, &edits, true).unwrap();
    qec.commit_preflighted(&edits, true);
    assert_eq!(qec.state(process.job).unwrap().attempt, 1);
    let after = qec_signature(&qec);
    assert_ne!(after, before);

    qec.preflight_edits(&program, &edits, false).unwrap();
    qec.commit_preflighted(&edits, false);
    assert_eq!(qec_signature(&qec), before);
}

#[test]
fn global_full_segment_retry_is_one_exact_delayed_recovery_transition() {
    let delay = DurationTick::new(13).unwrap();
    let retry =
        RetryPolicy::new(RetryScope::FullSegment, 4, delay, RetryLockPolicy::Release).unwrap();
    let mut profile = fixtures::profile(2);
    profile.fault_policy = detection_policy(Probability::DENOMINATOR, 0, 0, retry.fault_action())
        .with_retry_policy(retry)
        .unwrap();
    let (mut state, process) = fixtures::kernel_state_with_profile(profile, 1);

    let mut recovery = None;
    for _ in 0..64 {
        if Kernel::peek_next_boundary(&state).is_none() {
            break;
        }
        let before = state.normalized_signature();
        let delta = Kernel::step(&mut state).unwrap();
        if delta
            .qec_processes
            .iter()
            .any(|edit| edit.transition == QecTransitionKind::Retry)
        {
            recovery = Some((before, delta, state.normalized_signature()));
            break;
        }
    }
    let (before, delta, after) = recovery.expect("forced fault did not enter exact recovery");

    let retry_edit = delta
        .qec_processes
        .iter()
        .find(|edit| edit.transition == QecTransitionKind::Retry)
        .unwrap();
    assert_eq!(retry_edit.retry_attempt, Some(1));
    assert_eq!(state.qec.state(process.job).unwrap().attempt, 1);
    assert!(delta.instances.iter().any(|edit| {
        edit.instance == crate::engine_v2::InstanceId(retry_edit.identity.instance)
            && edit
                .after
                .as_ref()
                .is_some_and(|instance| instance.status == InstanceStatus::Failed)
    }));
    assert!(delta.instances.iter().all(|edit| {
        edit.after
            .as_ref()
            .is_none_or(|instance| instance.identity.attempt != 0 || instance.status.is_terminal())
    }));
    assert_eq!(delta.cursors.len(), 1);
    assert!(delta.scheduled.iter().any(|event| {
        event.payload == EventPayload::Retry(process.job)
            && event.key.at == state.now.checked_add(delay).unwrap()
    }));

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn delayed_retry_reenters_canonical_materialization_with_a_new_attempt_identity() {
    let delay = DurationTick::new(13).unwrap();
    let retry =
        RetryPolicy::new(RetryScope::FullSegment, 4, delay, RetryLockPolicy::Release).unwrap();
    let mut profile = fixtures::profile(2);
    profile.fault_policy = detection_policy(Probability::DENOMINATOR, 0, 0, retry.fault_action())
        .with_retry_policy(retry)
        .unwrap();
    let (mut state, process) = fixtures::kernel_state_with_profile(profile, 1);

    let fault_at = (0..64)
        .find_map(|_| {
            Kernel::peek_next_boundary(&state)?;
            let delta = Kernel::step(&mut state).unwrap();
            delta
                .qec_processes
                .iter()
                .any(|edit| edit.transition == QecTransitionKind::Retry)
                .then_some(state.now)
        })
        .expect("forced fault did not enter exact recovery");
    let retry_at = fault_at.checked_add(delay).unwrap();

    assert_eq!(Kernel::peek_next_boundary(&state).unwrap().at, retry_at);
    let delta = Kernel::step(&mut state).unwrap();
    assert_eq!(state.now, retry_at);
    assert!(delta.instances.iter().any(|edit| {
        edit.after.as_ref().is_some_and(|runtime| {
            runtime.identity.job == process.job
                && runtime.identity.attempt == 1
                && !runtime.status.is_terminal()
        })
    }));
    assert!(state.instances.0.values().all(|runtime| {
        runtime.identity.job != process.job
            || runtime.identity.attempt != 0
            || runtime.status.is_terminal()
    }));
    assert!(state.instances.0.values().any(|runtime| {
        runtime.identity.job == process.job
            && runtime.identity.attempt == 1
            && !runtime.status.is_terminal()
    }));
}

#[test]
fn reroute_retries_only_the_selected_transfer_at_the_same_tick() {
    let mut selected = None;
    for seed in 0..1_024 {
        let mut profile = fixtures::profile(2);
        profile.timing.decode_first = DurationTick::new(1).unwrap();
        profile.timing.decode_steady = DurationTick::new(1).unwrap();
        profile.timing.feedback_transfer = DurationTick::new(1_000_000).unwrap();
        profile.feedback_bytes = 1_000_000;
        profile.fault_policy = detection_policy(1, 0, 0, FaultAction::FailJob);
        let (mut probe, process) = fixtures::kernel_state_with_profile(profile, 1);
        probe.random_seed_authority = seed;
        let mut buckets = [None; 2];
        let mut transfer = None;
        for _ in 0..128 {
            if Kernel::peek_next_boundary(&probe).is_none() {
                break;
            }
            let Ok(delta) = Kernel::step(&mut probe) else {
                break;
            };
            for edit in &delta.qec_processes {
                if edit.phase != QecPhase::Readout
                    || edit.transition != QecTransitionKind::Completion
                {
                    continue;
                }
                let generation = usize::try_from(edit.identity.iteration).unwrap();
                if generation < buckets.len() {
                    let result = edit.round_detection.as_ref().unwrap().draws()[0].result;
                    buckets[generation] = Some(probability_bucket(result));
                }
                if generation == 1 {
                    transfer = probe.instances.0.values().find_map(|runtime| {
                        (runtime.template == process.feedback_transfer
                            && runtime.identity.iteration == 0
                            && !runtime.status.is_terminal())
                        .then_some(runtime.id)
                    });
                }
            }
            if buckets.iter().all(Option::is_some) {
                break;
            }
        }
        if let ([Some(first), Some(second)], Some(transfer)) = (buckets, transfer) {
            if second < first && second < Probability::DENOMINATOR - 1 {
                selected = Some((seed, second + 1, transfer));
                break;
            }
        }
    }
    let (seed, logical_error_probability, transfer) =
        selected.expect("no deterministic later-round reroute fixture was found");
    let mut profile = fixtures::profile(2);
    profile.timing.decode_first = DurationTick::new(1).unwrap();
    profile.timing.decode_steady = DurationTick::new(1).unwrap();
    profile.timing.feedback_transfer = DurationTick::new(1_000_000).unwrap();
    profile.feedback_bytes = 1_000_000;
    profile.fault_policy = detection_policy(
        logical_error_probability,
        0,
        0,
        FaultAction::Reroute { transfer },
    );
    let (mut state, process) = fixtures::kernel_state_with_profile(profile, 1);
    state.random_seed_authority = seed;
    let mut recovery = None;
    for _ in 0..64 {
        if Kernel::peek_next_boundary(&state).is_none() {
            break;
        }
        let before = state.normalized_signature();
        let delta = Kernel::step(&mut state).unwrap();
        if delta
            .qec_processes
            .iter()
            .any(|edit| edit.resolved_fault_action() == Some(&FaultAction::Reroute { transfer }))
        {
            recovery = Some((before, delta, state.normalized_signature()));
            break;
        }
    }
    let (before, delta, after) = recovery.expect("forced fault did not reroute the transfer");
    let reroute_at = state.now;

    assert!(delta.instances.iter().any(|edit| {
        edit.instance == transfer
            && edit
                .after
                .as_ref()
                .is_some_and(|runtime| runtime.status == InstanceStatus::Cancelled)
    }));
    assert!(delta.scheduled.iter().any(|event| {
        event.payload == EventPayload::Retry(process.job) && event.key.at == reroute_at
    }));
    assert!(delta.consumed.iter().any(|event| {
        event.payload == EventPayload::Retry(process.job) && event.key.at == reroute_at
    }));
    assert!(state.instances.0.values().any(|runtime| {
        runtime.template == process.feedback_transfer
            && runtime.identity.attempt == 1
            && !runtime.status.is_terminal()
    }));
    assert_eq!(state.qec.state(process.job).unwrap().attempt, 0);

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);

    assert!(state.instances.0.values().any(|runtime| {
        runtime.template == process.feedback_transfer
            && runtime.identity.attempt == 1
            && !runtime.status.is_terminal()
    }));
    assert_eq!(state.now, reroute_at);
    assert_eq!(state.qec.state(process.job).unwrap().attempt, 0);
}

#[test]
fn exhausted_retry_budget_fails_the_job_without_rematerialization() {
    let retry = RetryPolicy::new(
        RetryScope::FullSegment,
        1,
        DurationTick::new(7).unwrap(),
        RetryLockPolicy::Release,
    )
    .unwrap();
    let mut profile = fixtures::profile(1);
    profile.fault_policy = detection_policy(Probability::DENOMINATOR, 0, 0, retry.fault_action())
        .with_retry_policy(retry)
        .unwrap();
    let (mut state, process) = fixtures::kernel_state_with_profile(profile, 1);

    let mut terminal = None;
    for _ in 0..64 {
        if Kernel::peek_next_boundary(&state).is_none() {
            break;
        }
        let before = state.normalized_signature();
        let delta = Kernel::step(&mut state).unwrap();
        if delta.qec_processes.iter().any(|edit| {
            edit.resolved_fault_action()
                .is_some_and(|action| matches!(action, FaultAction::Retry { .. }))
        }) {
            terminal = Some((before, delta, state.normalized_signature()));
            break;
        }
    }
    let (before, delta, after) = terminal.expect("forced fault did not exhaust retry policy");

    assert!(delta
        .qec_processes
        .iter()
        .all(|edit| edit.transition != QecTransitionKind::Retry));
    assert!(delta
        .scheduled
        .iter()
        .all(|event| event.payload != EventPayload::Retry(process.job)));
    assert!(!state
        .cursors
        .0
        .contains_key(&crate::engine_v2::CursorId(u64::from_ne_bytes(
            process.job.0.to_ne_bytes()
        ))));
    assert!(state
        .instances
        .0
        .values()
        .all(|runtime| { runtime.identity.job != process.job || runtime.status.is_terminal() }));
    assert!(state.instances.0.values().any(|runtime| {
        runtime.identity.job == process.job && runtime.status == InstanceStatus::Failed
    }));

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
    state.apply_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), after);
}

#[test]
fn drain_fault_advances_exact_drain_and_recovery_epochs() {
    let resource = ResourceId(1);
    let recovery_at = Tick::new(1_000_000).unwrap();
    let mut profile = fixtures::profile(2);
    profile.fault_policy = detection_policy(
        Probability::DENOMINATOR,
        0,
        0,
        FaultAction::DrainResource {
            resource,
            recovery_at: Some(recovery_at),
        },
    );
    let (mut state, _) = fixtures::kernel_state_with_profile(profile, 1);
    let mut epochs = vec![state.topology_epoch];
    let mut started_while_draining = false;

    for _ in 0..128 {
        let Some(_) = Kernel::peek_next_boundary(&state) else {
            break;
        };
        let draining_before = state.resources.resource_availability(resource).unwrap()
            == ResourceAvailability::Draining;
        let delta = Kernel::step(&mut state).unwrap();
        let draining_after = state.resources.resource_availability(resource).unwrap()
            == ResourceAvailability::Draining;
        if draining_before
            && draining_after
            && delta.started.iter().any(|started| {
                delta.resource_operations[started.operation_index as usize]
                    .allocations()
                    .iter()
                    .any(|allocation| allocation.resource == resource)
            })
        {
            started_while_draining = true;
        }
        if let Some(epoch) = &delta.topology_epoch {
            epochs.push(epoch.after);
        }
        if state.topology_epoch == 2 {
            break;
        }
    }

    assert_eq!(epochs, vec![0, 1, 2]);
    assert!(!started_while_draining);
    assert_eq!(state.now, recovery_at);
    assert_eq!(
        state.resources.resource_availability(resource).unwrap(),
        ResourceAvailability::Available
    );
}

#[test]
fn decode_admission_carries_exact_erasure_rounds_from_detection_state() {
    let mut profile = fixtures::profile(2);
    profile.window = WindowPolicy::new(2, 2, 0).unwrap();
    profile.fault_policy = detection_policy(
        0,
        Probability::DENOMINATOR,
        Probability::DENOMINATOR,
        FaultAction::FailJob,
    );
    let (program, process) = fixtures::lower_process_with_profile(profile);
    let mut qec = QecStore::from_program(&program).unwrap();

    for round in 0..2 {
        complete_seeded(
            &mut qec,
            &program,
            phase_identity(process.readout, round, 0, 10 + round),
            11,
        );
        complete_unseeded(
            &mut qec,
            &program,
            phase_identity(process.syndrome_transfer, round, 0, 20 + round),
        );
    }

    let admission = qec
        .plan_phase_admission(
            &program,
            &phase_identity(process.decode, 0, 0, 30),
            Some(LaneId(0)),
        )
        .unwrap()
        .unwrap();
    let request = admission.decode_request.as_ref().unwrap();
    assert_eq!(
        (request.input_first_round, request.input_end_round_exclusive),
        (0, 2)
    );
    assert_eq!(request.detected_loss_rounds, vec![0, 1]);
    assert_eq!(request.erasure_rounds, vec![0, 1]);
    assert_eq!(request.detected_losses, 2);
    assert_eq!(request.erasure_hints, 2);

    apply_edit(&mut qec, &program, &admission);
    assert_eq!(
        &qec.state(process.job)
            .unwrap()
            .decode_request(request.key)
            .unwrap(),
        request
    );
}

#[test]
fn zero_probability_profiles_preserve_the_unseeded_completion_path() {
    let (program, process) = fixtures::lower_process(1);
    let qec = QecStore::from_program(&program).unwrap();
    let edit = qec
        .plan_phase_completion(&program, &phase_identity(process.readout, 0, 0, 1))
        .unwrap()
        .unwrap();

    assert!(edit.round_detection.is_none());
    assert!(edit.resolved_fault_action().is_none());
    assert_eq!(
        edit.after.as_ref().unwrap().detection,
        crate::engine_v2::QecDetectionState::default()
    );
}

fn detection_policy(
    logical_error: u64,
    loss_detection: u64,
    erasure_conversion: u64,
    action: FaultAction,
) -> QecFaultPolicy {
    QecFaultPolicy::new(
        Probability::from_units(logical_error).unwrap(),
        Probability::from_units(loss_detection).unwrap(),
        Probability::from_units(erasure_conversion).unwrap(),
        action,
    )
    .unwrap()
}

fn probability_bucket(result: u64) -> u64 {
    ((u128::from(result) * u128::from(Probability::DENOMINATOR)) >> 64) as u64
}

fn phase_identity(
    template: TemplateId,
    iteration: u64,
    attempt: u32,
    instance: u64,
) -> LogicalOpId {
    LogicalOpId::new(JobId(7), template, iteration, 0, attempt, instance)
}

fn complete_seeded(
    qec: &mut QecStore,
    program: &Program,
    identity: LogicalOpId,
    seed_authority: u64,
) {
    let edit = qec
        .plan_phase_completion_with_seed(program, &identity, seed_authority)
        .unwrap()
        .unwrap();
    apply_edit(qec, program, &edit);
}

fn complete_unseeded(qec: &mut QecStore, program: &Program, identity: LogicalOpId) {
    let edit = qec
        .plan_phase_completion(program, &identity)
        .unwrap()
        .unwrap();
    apply_edit(qec, program, &edit);
}

fn apply_edit(qec: &mut QecStore, program: &Program, edit: &QecProcessEdit) {
    qec.preflight_edits(program, std::slice::from_ref(edit), true)
        .unwrap();
    qec.commit_preflighted(std::slice::from_ref(edit), true);
}

fn revert_edit(qec: &mut QecStore, program: &Program, edit: &QecProcessEdit) {
    qec.preflight_edits(program, std::slice::from_ref(edit), false)
        .unwrap();
    qec.commit_preflighted(std::slice::from_ref(edit), false);
}

fn qec_signature(qec: &QecStore) -> Vec<u8> {
    let mut bytes = Vec::new();
    qec.append_signature(&mut bytes);
    bytes
}
