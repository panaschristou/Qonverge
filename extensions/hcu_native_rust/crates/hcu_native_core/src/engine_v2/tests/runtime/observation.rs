use super::execute;
use super::observation::{ObservationPosition, ObservationTarget};
use super::session::SimulationSession;
use super::session_tests::microstep_fixture;
use crate::engine_v2::{EngineV2Error, EventKey, EventPhase, SequenceId, Tick};

#[test]
fn boundary_ordinal_stops_at_every_exact_microstep_state() {
    let (config, jobs) = microstep_fixture();
    let mut oracle = SimulationSession::new(config.clone(), jobs.clone()).unwrap();
    let mut expected = vec![oracle.exact_snapshot_for_test().unwrap()];
    while oracle.peek_next_boundary().is_some() {
        oracle.step().unwrap();
        expected.push(oracle.exact_snapshot_for_test().unwrap());
    }

    for (ordinal, expected) in expected.iter().enumerate() {
        let mut session = SimulationSession::new(config.clone(), jobs.clone()).unwrap();
        let stop = session
            .advance_until(&ObservationTarget::BoundaryOrdinal(ordinal as u64))
            .unwrap();
        assert_eq!(stop.boundary_ordinal(), ordinal as u64);
        assert_eq!(
            session.exact_snapshot_for_test().unwrap(),
            *expected,
            "boundary ordinal {ordinal}"
        );
    }
}

#[test]
fn every_qec_shared_resource_boundary_has_an_exact_public_observation() {
    let (config, jobs) = crate::engine_v2::tests::qec_runtime_observation_fixture();
    let expected_summary = execute(config.clone(), jobs.clone()).unwrap();
    let mut oracle = SimulationSession::new(config.clone(), jobs.clone()).unwrap();
    let mut expected = vec![(
        oracle.exact_snapshot_for_test().unwrap(),
        oracle.snapshot().unwrap(),
    )];
    while oracle.peek_next_boundary().is_some() {
        oracle.step().unwrap();
        expected.push((
            oracle.exact_snapshot_for_test().unwrap(),
            oracle.snapshot().unwrap(),
        ));
    }

    assert!(expected.len() > 10);
    assert!(expected
        .iter()
        .any(|(_, snapshot)| !snapshot.qec.is_empty()));
    assert!(expected.iter().any(|(_, snapshot)| snapshot.qec.len() >= 2));
    assert!(expected
        .iter()
        .any(
            |(_, snapshot)| snapshot.qec.iter().any(|process| process.produced > 0
                || process.decoded > 0
                || process.applied > 0
                || process.committed > 0)
        ));
    assert!(expected
        .iter()
        .any(|(_, snapshot)| !snapshot.ready.is_empty() && !snapshot.running.is_empty()));
    assert!(expected
        .iter()
        .any(|(_, snapshot)| snapshot.allocations.len() > 1));
    assert!(expected.iter().any(|(_, snapshot)| snapshot
        .resources
        .iter()
        .any(|resource| resource.allocation_count > 1)));

    for (ordinal, (exact, public)) in expected.iter().enumerate() {
        let mut session = SimulationSession::new(config.clone(), jobs.clone()).unwrap();
        session
            .advance_until(&ObservationTarget::BoundaryOrdinal(ordinal as u64))
            .unwrap();
        assert_eq!(
            session.exact_snapshot_for_test().unwrap(),
            *exact,
            "exact QEC boundary ordinal {ordinal}"
        );
        assert_eq!(
            session.snapshot().unwrap(),
            *public,
            "public QEC boundary ordinal {ordinal}"
        );
    }

    assert_eq!(
        serde_json::to_value(oracle.finish().unwrap()).unwrap(),
        serde_json::to_value(expected_summary).unwrap()
    );
}

#[test]
fn invalid_boundary_ordinal_is_typed_and_does_not_mutate_session() {
    let (config, jobs) = microstep_fixture();
    let mut session = SimulationSession::new(config, jobs).unwrap();
    session
        .advance_until(&ObservationTarget::BoundaryOrdinal(2))
        .unwrap();

    let before = session.exact_snapshot_for_test().unwrap();
    let passed = session
        .advance_until(&ObservationTarget::BoundaryOrdinal(1))
        .unwrap_err();
    assert!(passed.to_string().contains("already passed"));
    assert_eq!(session.exact_snapshot_for_test().unwrap(), before);

    let unreachable = session
        .advance_until(&ObservationTarget::BoundaryOrdinal(u64::MAX))
        .unwrap_err();
    assert!(unreachable.to_string().contains("unreachable"));
    assert_eq!(session.exact_snapshot_for_test().unwrap(), before);
}

#[test]
fn snapshot_is_an_owned_complete_public_view_without_session_mutation() {
    let (config, jobs) = microstep_fixture();
    let mut session = SimulationSession::new(config, jobs).unwrap();
    let initial_exact = session.exact_snapshot_for_test().unwrap();
    let initial = session.snapshot().unwrap();

    assert_eq!(initial.schema, "hybridqc.observation_snapshot.v1");
    assert_eq!(initial.execution, "microstep");
    assert_eq!(initial.boundary_ordinal, 0);
    assert_eq!(initial.tick, "0");
    assert_eq!(initial.events.len(), 2);
    assert!(initial.instances.is_empty());
    assert_eq!(initial.resources.len(), 1);
    assert!(!initial.terminal);
    assert_eq!(session.exact_snapshot_for_test().unwrap(), initial_exact);

    session
        .advance_until(&ObservationTarget::BoundaryOrdinal(2))
        .unwrap();
    let exact = session.exact_snapshot_for_test().unwrap();
    let snapshot = session.snapshot().unwrap();
    assert_eq!(snapshot.boundary_ordinal, 2);
    assert_eq!(snapshot.tick, "500000000");
    assert_eq!(snapshot.instances.len(), 2);
    assert_eq!(snapshot.running.len(), 2);
    assert_eq!(snapshot.accounting.elapsed_ticks, "500000000");
    assert_eq!(snapshot.jobs_completed, 0);
    assert_eq!(session.exact_snapshot_for_test().unwrap(), exact);

    let encoded = serde_json::to_value(&snapshot).unwrap();
    let decoded = serde_json::from_value(encoded).unwrap();
    assert_eq!(snapshot, decoded);
}

#[test]
fn same_tick_event_and_phase_targets_are_exact_disambiguated_and_resumable() {
    let (config, mut jobs) = microstep_fixture();
    jobs[1].arrive_time_s = 0.0;
    let expected = execute(config.clone(), jobs.clone()).unwrap();

    let initial_session = SimulationSession::new(config.clone(), jobs.clone()).unwrap();
    let initial = initial_session.snapshot().unwrap();
    let arrivals = initial
        .events
        .iter()
        .filter(|event| event.payload_kind == "arrive")
        .map(|event| {
            EventKey::new(
                Tick::new(event.key.tick.parse().unwrap()).unwrap(),
                EventPhase::Arrival,
                SequenceId(event.key.sequence),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(arrivals.len(), 2);
    assert_eq!(arrivals[0].at, arrivals[1].at);
    assert_ne!(arrivals[0].sequence, arrivals[1].sequence);

    let event_before = observed_snapshot(
        &config,
        &jobs,
        ObservationTarget::Event {
            key: arrivals[0],
            position: ObservationPosition::Before,
        },
    );
    let phase_before = observed_snapshot(
        &config,
        &jobs,
        ObservationTarget::TimePhase {
            tick: arrivals[0].at,
            phase: EventPhase::Arrival,
            occurrence: 0,
            position: ObservationPosition::Before,
        },
    );
    assert_eq!(event_before, phase_before);
    assert!(event_before
        .events
        .iter()
        .any(|event| event.key.sequence == arrivals[0].sequence.0));

    let event_after = observed_snapshot(
        &config,
        &jobs,
        ObservationTarget::Event {
            key: arrivals[0],
            position: ObservationPosition::After,
        },
    );
    let phase_after = observed_snapshot(
        &config,
        &jobs,
        ObservationTarget::TimePhase {
            tick: arrivals[0].at,
            phase: EventPhase::Arrival,
            occurrence: 0,
            position: ObservationPosition::After,
        },
    );
    assert_eq!(event_after, phase_after);
    assert_ne!(
        event_before.canonical_state_fnv1a64,
        event_after.canonical_state_fnv1a64
    );
    assert!(!event_after
        .events
        .iter()
        .any(|event| event.key.sequence == arrivals[0].sequence.0));
    assert!(event_after
        .events
        .iter()
        .any(|event| event.key.sequence == arrivals[1].sequence.0));

    let second_before = observed_snapshot(
        &config,
        &jobs,
        ObservationTarget::TimePhase {
            tick: arrivals[1].at,
            phase: EventPhase::Arrival,
            occurrence: 1,
            position: ObservationPosition::Before,
        },
    );
    let second_event_before = observed_snapshot(
        &config,
        &jobs,
        ObservationTarget::Event {
            key: arrivals[1],
            position: ObservationPosition::Before,
        },
    );
    assert_eq!(second_before, second_event_before);

    let mut resumed = SimulationSession::new(config.clone(), jobs.clone()).unwrap();
    resumed
        .advance_until(&ObservationTarget::Event {
            key: arrivals[0],
            position: ObservationPosition::After,
        })
        .unwrap();
    resumed
        .advance_until(&ObservationTarget::Event {
            key: arrivals[1],
            position: ObservationPosition::After,
        })
        .unwrap();
    let resumed_stop = resumed.snapshot().unwrap();
    assert!(
        !resumed_stop.terminal,
        "second event stop lost its continuation: {}",
        serde_json::to_string_pretty(&resumed_stop).unwrap()
    );
    resumed.run_to_completion().unwrap();
    assert_eq!(
        serde_json::to_value(resumed.finish().unwrap()).unwrap(),
        serde_json::to_value(expected).unwrap()
    );
}

#[test]
fn event_target_errors_are_typed_and_leave_the_session_exactly_unchanged() {
    let (config, mut jobs) = microstep_fixture();
    jobs[1].arrive_time_s = 0.0;
    let mut session = SimulationSession::new(config, jobs).unwrap();
    let first = session
        .snapshot()
        .unwrap()
        .events
        .into_iter()
        .find(|event| event.payload_kind == "arrive")
        .unwrap();
    let key = EventKey::new(
        Tick::new(first.key.tick.parse().unwrap()).unwrap(),
        EventPhase::Arrival,
        SequenceId(first.key.sequence),
    );
    session
        .advance_until(&ObservationTarget::Event {
            key,
            position: ObservationPosition::After,
        })
        .unwrap();

    let before = session.exact_snapshot_for_test().unwrap();
    let passed = session
        .advance_until(&ObservationTarget::Event {
            key,
            position: ObservationPosition::Before,
        })
        .unwrap_err();
    assert!(matches!(passed, EngineV2Error::ObservationTargetPassed(_)));
    assert_eq!(session.exact_snapshot_for_test().unwrap(), before);

    let missing = session
        .advance_until(&ObservationTarget::TimePhase {
            tick: key.at,
            phase: EventPhase::Arrival,
            occurrence: 99,
            position: ObservationPosition::After,
        })
        .unwrap_err();
    assert!(matches!(
        missing,
        EngineV2Error::ObservationTargetNotFound(_)
    ));
    assert_eq!(session.exact_snapshot_for_test().unwrap(), before);
}

#[test]
fn every_same_tick_phase_can_stop_before_after_and_resume_without_semantic_drift() {
    let at = Tick::new(5).unwrap();
    let keys = [
        EventKey::new(at, EventPhase::Topology, SequenceId(2)),
        EventKey::new(at, EventPhase::Completion, SequenceId(0)),
        EventKey::new(at, EventPhase::Materialization, SequenceId(3)),
        EventKey::new(at, EventPhase::Arrival, SequenceId(1)),
        EventKey::new(at, EventPhase::Admission, SequenceId(4)),
        EventKey::new(at, EventPhase::Dispatch, SequenceId(5)),
        EventKey::new(at, EventPhase::Accounting, SequenceId(6)),
    ];

    let mut oracle = same_tick_phase_session();
    oracle.step().unwrap();
    let expected = oracle.exact_snapshot_for_test().unwrap();

    for key in keys {
        let mut session = same_tick_phase_session();
        session
            .advance_until(&ObservationTarget::Event {
                key,
                position: ObservationPosition::Before,
            })
            .unwrap();
        let before = session.snapshot().unwrap();
        assert_eq!(session.boundary_ordinal(), 0, "before {key:?}");

        let mut phase_session = same_tick_phase_session();
        phase_session
            .advance_until(&ObservationTarget::TimePhase {
                tick: at,
                phase: key.phase,
                occurrence: 0,
                position: ObservationPosition::Before,
            })
            .unwrap();
        assert_eq!(
            phase_session.snapshot().unwrap(),
            before,
            "phase selector before {key:?}"
        );

        session
            .advance_until(&ObservationTarget::Event {
                key,
                position: ObservationPosition::After,
            })
            .unwrap();
        let after = session.snapshot().unwrap();

        let mut direct_after = same_tick_phase_session();
        direct_after
            .advance_until(&ObservationTarget::Event {
                key,
                position: ObservationPosition::After,
            })
            .unwrap();
        assert_eq!(
            direct_after.snapshot().unwrap(),
            after,
            "resumed and direct after-state differ for {key:?}"
        );

        if session.boundary_ordinal() == 0 {
            session.step().unwrap();
        }
        assert_eq!(
            session.exact_snapshot_for_test().unwrap(),
            expected,
            "continuation diverged after {key:?}"
        );
    }
}

#[test]
fn injected_failure_while_resuming_an_event_stop_is_exactly_atomic_and_retryable() {
    let (config, mut jobs) = microstep_fixture();
    jobs[1].arrive_time_s = 0.0;
    let expected = execute(config.clone(), jobs.clone()).unwrap();
    let initial = SimulationSession::new(config.clone(), jobs.clone())
        .unwrap()
        .snapshot()
        .unwrap();
    let arrival = initial
        .events
        .iter()
        .find(|event| event.payload_kind == "arrive")
        .unwrap();
    let key = EventKey::new(
        Tick::new(arrival.key.tick.parse().unwrap()).unwrap(),
        EventPhase::Arrival,
        SequenceId(arrival.key.sequence),
    );

    let mut session = SimulationSession::new(config, jobs).unwrap();
    session
        .advance_until(&ObservationTarget::Event {
            key,
            position: ObservationPosition::After,
        })
        .unwrap();
    let before = session.exact_snapshot_for_test().unwrap();
    session.fail_after_kernel_before_runtime_commit_for_test();
    let error = session.step().unwrap_err();
    assert!(matches!(error, EngineV2Error::KernelInvariant { .. }));
    assert_eq!(session.exact_snapshot_for_test().unwrap(), before);

    session.step().unwrap();
    session.run_to_completion().unwrap();
    assert_eq!(
        serde_json::to_value(session.finish().unwrap()).unwrap(),
        serde_json::to_value(expected).unwrap()
    );
}

fn observed_snapshot(
    config: &crate::api::NativeConfig,
    jobs: &[crate::api::NativeJobSpec],
    target: ObservationTarget,
) -> crate::api::NativeObservationSnapshot {
    let mut session = SimulationSession::new(config.clone(), jobs.to_vec()).unwrap();
    session.advance_until(&target).unwrap();
    session.snapshot().unwrap()
}

fn same_tick_phase_session() -> SimulationSession {
    let (config, jobs) = microstep_fixture();
    let mut session = SimulationSession::new(config, jobs).unwrap();
    session.replace_scheduler_state_for_test(
        crate::engine_v2::tests::every_same_tick_phase_for_runtime_test(),
    );
    session
}
