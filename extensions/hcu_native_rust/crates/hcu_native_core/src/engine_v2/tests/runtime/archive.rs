use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::api::{
    NativeConfig, NativeJobSpec, NativeObservationAccounting, NativeObservationSnapshot,
};
use crate::engine_v2::{
    EventKey, EventPhase, ObservationPosition, ObservationRange, ObservationTarget, SequenceId,
    SimulationSession, Tick,
};

#[test]
fn post_run_segment_index_is_deterministic_contiguous_and_bounded() {
    let microstep = build_archive("microstep");
    let rebuilt = build_archive("microstep");
    let entries = microstep.index_entries_for_test().unwrap();

    assert!(entries.len() > 2);
    assert_eq!(entries, rebuilt.index_entries_for_test().unwrap());
    assert!(microstep.resident_entry_count_for_test() <= 2);
    assert!(microstep.sealed_chunk_count_for_test() > 0);

    let mut expected_boundary = 0_u64;
    let mut expected_tick = "0".to_string();
    let mut expected_trace_row = 0_u64;
    for entry in &entries {
        assert_eq!(entry.start_boundary_ordinal(), expected_boundary);
        assert_eq!(entry.start_tick(), expected_tick);
        assert_eq!(entry.trace_start_row(), expected_trace_row);
        assert!(entry.end_boundary_ordinal() > entry.start_boundary_ordinal());
        assert!(entry.end_tick_raw() >= entry.start_tick_raw());
        assert!(entry.trace_end_row() >= entry.trace_start_row());
        assert!(!entry.certificate_digest().is_empty());

        for ordinal in entry.start_boundary_ordinal()..entry.end_boundary_ordinal() {
            assert_eq!(
                microstep
                    .index_entry_containing_boundary_for_test(ordinal)
                    .unwrap(),
                *entry
            );
        }
        expected_boundary = entry.end_boundary_ordinal();
        expected_tick = entry.end_tick().to_string();
        expected_trace_row = entry.trace_end_row();
    }
    assert_eq!(expected_boundary, microstep.terminal_boundary_ordinal());

    let (target_tick, expected_origin) = entries
        .iter()
        .map(|entry| entry.end_tick_raw())
        .find_map(|target_tick| {
            let origin = entries
                .iter()
                .find(|entry| entry.end_tick_raw() >= target_tick)?
                .start_boundary_ordinal();
            (origin > 0).then_some((target_tick, origin))
        })
        .expect("the fixture has a later tick with a nonzero safe replay origin");
    assert_eq!(
        microstep
            .index_segment_origin_for_tick_for_test(Tick::new(target_tick).unwrap())
            .unwrap(),
        expected_origin
    );
}

#[test]
fn post_run_segment_index_fails_closed_on_checksum_corruption_without_mutation() {
    let archive = build_archive("microstep");
    let resident_entries = archive.resident_entry_count_for_test();
    let sealed_chunks = archive.sealed_chunk_count_for_test();

    archive.corrupt_first_sealed_chunk_for_test().unwrap();
    for _ in 0..2 {
        let error = archive.index_entries_for_test().unwrap_err();
        assert!(error.to_string().contains("checksum mismatch"));
        assert_eq!(archive.resident_entry_count_for_test(), resident_entries);
        assert_eq!(archive.sealed_chunk_count_for_test(), sealed_chunks);
    }
}

#[test]
fn post_run_segment_index_fails_closed_on_truncation_without_mutation() {
    let archive = build_archive("microstep");
    let resident_entries = archive.resident_entry_count_for_test();
    let sealed_chunks = archive.sealed_chunk_count_for_test();

    archive.truncate_first_sealed_chunk_for_test().unwrap();
    for _ in 0..2 {
        let error = archive.index_entries_for_test().unwrap_err();
        assert!(error.to_string().contains("invalid or truncated"));
        assert_eq!(archive.resident_entry_count_for_test(), resident_entries);
        assert_eq!(archive.sealed_chunk_count_for_test(), sealed_chunks);
    }
}

#[test]
fn post_run_state_at_matches_every_live_microstep_boundary_in_any_query_order() {
    assert_all_boundary_replay(super::session_tests::microstep_fixture());
    assert_all_boundary_replay(crate::engine_v2::tests::qec_runtime_observation_fixture());
}

#[test]
fn post_run_state_at_resolves_same_tick_event_and_phase_targets_exactly() {
    let (mut config, mut jobs) = super::session_tests::microstep_fixture();
    config.runtime.scheduler.execution = "microstep".to_string();
    jobs[1].arrive_time_s = 0.0;
    let initial = SimulationSession::new(config.clone(), jobs.clone())
        .unwrap()
        .snapshot()
        .unwrap();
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

    let targets = [
        ObservationTarget::Event {
            key: arrivals[0],
            position: ObservationPosition::Before,
        },
        ObservationTarget::Event {
            key: arrivals[0],
            position: ObservationPosition::After,
        },
        ObservationTarget::TimePhase {
            tick: arrivals[1].at,
            phase: EventPhase::Arrival,
            occurrence: 1,
            position: ObservationPosition::Before,
        },
        ObservationTarget::TimePhase {
            tick: arrivals[1].at,
            phase: EventPhase::Arrival,
            occurrence: 1,
            position: ObservationPosition::After,
        },
    ];
    let expected = targets
        .iter()
        .map(|target| live_snapshot_at(&config, &jobs, target))
        .collect::<Vec<_>>();

    let mut terminal = SimulationSession::new(config, jobs).unwrap();
    terminal.run_to_completion().unwrap();
    let archive = terminal
        .archive_with_limits_and_cache_for_test(2, 2, 1)
        .unwrap();
    for (target, expected) in targets.iter().zip(expected) {
        assert_eq!(
            mode_independent_snapshot(archive.state_at(target).unwrap()),
            mode_independent_snapshot(expected),
            "{target:?}"
        );
    }

    let valid_before = archive
        .state_at(&ObservationTarget::BoundaryOrdinal(1))
        .unwrap();
    let error = archive
        .state_at(&ObservationTarget::Event {
            key: EventKey::new(arrivals[0].at, EventPhase::Arrival, SequenceId(u64::MAX)),
            position: ObservationPosition::Before,
        })
        .unwrap_err();
    assert!(error.to_string().contains("not found"));
    assert_eq!(
        archive
            .state_at(&ObservationTarget::BoundaryOrdinal(1))
            .unwrap(),
        valid_before
    );

    let forward_same_boundary = ObservationRange::new(targets[1].clone(), targets[2].clone());
    archive.metrics_between(&forward_same_boundary).unwrap();
    archive.trace_between(&forward_same_boundary).unwrap();

    let identical = ObservationRange::new(targets[1].clone(), targets[1].clone());
    archive.metrics_between(&identical).unwrap();
    assert!(archive.trace_between(&identical).unwrap().is_empty());

    let reversed_same_boundary = ObservationRange::new(targets[2].clone(), targets[1].clone());
    assert!(archive
        .metrics_between(&reversed_same_boundary)
        .unwrap_err()
        .to_string()
        .contains("range"));
    assert!(archive
        .trace_between(&reversed_same_boundary)
        .unwrap_err()
        .to_string()
        .contains("range"));
}

#[test]
fn post_run_metrics_and_trace_match_every_microstep_boundary_interval() {
    let (mut config, jobs) = super::session_tests::microstep_fixture();
    config.runtime.scheduler.execution = "microstep".to_string();
    let mut oracle = SimulationSession::new(config, jobs).unwrap();
    let mut snapshots = vec![oracle.snapshot().unwrap()];
    let mut trace_prefixes = vec![oracle.trace_rows_for_test().unwrap()];
    while !oracle.is_terminal() {
        oracle.step().unwrap();
        snapshots.push(oracle.snapshot().unwrap());
        trace_prefixes.push(oracle.trace_rows_for_test().unwrap());
    }
    let archive = oracle
        .archive_with_limits_and_cache_for_test(2, 2, 1)
        .unwrap();

    for start in 0..snapshots.len() {
        for end in start..snapshots.len() {
            let range = ObservationRange::new(
                ObservationTarget::BoundaryOrdinal(start as u64),
                ObservationTarget::BoundaryOrdinal(end as u64),
            );
            let metrics = archive.metrics_between(&range).unwrap();
            assert_eq!(metrics.start_boundary_ordinal, start as u64);
            assert_eq!(metrics.end_boundary_ordinal, end as u64);
            assert_eq!(
                metrics.accounting,
                subtract_accounting(&snapshots[end].accounting, &snapshots[start].accounting),
                "metrics {start}..{end}"
            );

            let start_row = trace_prefixes[start].len();
            let expected_rows = trace_prefixes[end][start_row..].to_vec();
            assert_eq!(
                archive.trace_between(&range).unwrap(),
                expected_rows,
                "trace {start}..{end}"
            );
        }
    }

    let valid = ObservationRange::new(
        ObservationTarget::BoundaryOrdinal(0),
        ObservationTarget::BoundaryOrdinal(1),
    );
    let expected = archive.metrics_between(&valid).unwrap();
    let reversed = ObservationRange::new(
        ObservationTarget::BoundaryOrdinal((snapshots.len() - 1) as u64),
        ObservationTarget::BoundaryOrdinal(0),
    );
    assert!(archive
        .metrics_between(&reversed)
        .unwrap_err()
        .to_string()
        .contains("range"));
    assert!(archive
        .trace_between(&reversed)
        .unwrap_err()
        .to_string()
        .contains("range"));
    assert_eq!(archive.metrics_between(&valid).unwrap(), expected);
}

fn build_archive(mode: &str) -> crate::engine_v2::ObservationArchive {
    let (mut config, jobs) = super::session_tests::microstep_fixture();
    config.runtime.scheduler.execution = mode.to_string();
    let mut session = SimulationSession::new(config, jobs).unwrap();
    session.run_to_completion().unwrap();
    session.archive_with_limits_for_test(2, 2).unwrap()
}

fn assert_all_boundary_replay((mut config, jobs): (NativeConfig, Vec<NativeJobSpec>)) {
    config.runtime.scheduler.execution = "microstep".to_string();
    let mut oracle = SimulationSession::new(config, jobs).unwrap();
    let mut expected = vec![oracle.snapshot().unwrap()];
    while !oracle.is_terminal() {
        oracle.step().unwrap();
        expected.push(oracle.snapshot().unwrap());
    }
    assert!(expected.len() > 3);

    let ascending = (0..expected.len()).collect::<Vec<_>>();
    let mut descending = ascending.clone();
    descending.reverse();
    let mut shuffled = ascending.clone();
    shuffled.sort_by_key(|ordinal| (mix_ordinal(*ordinal as u64), *ordinal));
    let orders = [ascending, descending, shuffled];
    let mut baseline = None::<Vec<Value>>;

    for capacity in [0_usize, 1, 8] {
        let archive = oracle
            .archive_with_limits_and_cache_for_test(2, 2, capacity)
            .unwrap();
        let mut observed = vec![None; expected.len()];
        for order in &orders {
            for ordinal in order {
                let target = ObservationTarget::BoundaryOrdinal(*ordinal as u64);
                let first = archive.state_at(&target).unwrap();
                let repeated = archive.state_at(&target).unwrap();
                assert_eq!(first, repeated, "capacity {capacity}, boundary {ordinal}");
                assert_eq!(
                    mode_independent_snapshot(first.clone()),
                    mode_independent_snapshot(expected[*ordinal].clone()),
                    "capacity {capacity}, boundary {ordinal}"
                );
                let encoded = serde_json::to_value(first).unwrap();
                if let Some(previous) = &observed[*ordinal] {
                    assert_eq!(
                        *previous, encoded,
                        "capacity {capacity}, repeated boundary {ordinal}"
                    );
                } else {
                    observed[*ordinal] = Some(encoded);
                }
            }
        }
        let observed = observed.into_iter().map(Option::unwrap).collect::<Vec<_>>();
        if let Some(previous) = &baseline {
            assert_eq!(*previous, observed, "cache capacity {capacity}");
        } else {
            baseline = Some(observed);
        }
        assert!(archive.checkpoint_count_for_test() <= capacity);
    }
}

fn live_snapshot_at(
    config: &NativeConfig,
    jobs: &[NativeJobSpec],
    target: &ObservationTarget,
) -> NativeObservationSnapshot {
    let mut session = SimulationSession::new(config.clone(), jobs.to_vec()).unwrap();
    session.advance_until(target).unwrap();
    session.snapshot().unwrap()
}

fn mode_independent_snapshot(snapshot: NativeObservationSnapshot) -> Value {
    let mut value = serde_json::to_value(snapshot).unwrap();
    let object = value.as_object_mut().unwrap();
    object.remove("execution");
    object.remove("diagnostics");
    value
}

const fn mix_ordinal(mut value: u64) -> u64 {
    value ^= value >> 30;
    value = value.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value ^= value >> 27;
    value = value.wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn subtract_accounting(
    end: &NativeObservationAccounting,
    start: &NativeObservationAccounting,
) -> NativeObservationAccounting {
    NativeObservationAccounting {
        elapsed_ticks: (parse_i128(&end.elapsed_ticks) - parse_i128(&start.elapsed_ticks))
            .to_string(),
        stage_service_ticks: subtract_i128_map(
            &end.stage_service_ticks,
            &start.stage_service_ticks,
        ),
        stage_wait_ticks: subtract_i128_map(&end.stage_wait_ticks, &start.stage_wait_ticks),
        resource_busy_capacity_ticks: subtract_u128_map(
            &end.resource_busy_capacity_ticks,
            &start.resource_busy_capacity_ticks,
        ),
        queue_area_ticks: subtract_i128_map(&end.queue_area_ticks, &start.queue_area_ticks),
        base_busy_wall_ticks: subtract_i128_map(
            &end.base_busy_wall_ticks,
            &start.base_busy_wall_ticks,
        ),
        stage_count: subtract_u64_map(&end.stage_count, &start.stage_count),
        batch_count: subtract_u64_map(&end.batch_count, &start.batch_count),
    }
}

fn subtract_i128_map(
    end: &BTreeMap<String, String>,
    start: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    map_keys(end, start)
        .into_iter()
        .map(|key| {
            let end_value = end.get(&key).map_or(0, |value| parse_i128(value));
            let start_value = start.get(&key).map_or(0, |value| parse_i128(value));
            (key, (end_value - start_value).to_string())
        })
        .collect()
}

fn subtract_u128_map(
    end: &BTreeMap<String, String>,
    start: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    map_keys(end, start)
        .into_iter()
        .map(|key| {
            let end_value = end
                .get(&key)
                .map_or(0, |value| value.parse::<u128>().unwrap());
            let start_value = start
                .get(&key)
                .map_or(0, |value| value.parse::<u128>().unwrap());
            (key, (end_value - start_value).to_string())
        })
        .collect()
}

fn subtract_u64_map(
    end: &BTreeMap<String, u64>,
    start: &BTreeMap<String, u64>,
) -> BTreeMap<String, u64> {
    map_keys(end, start)
        .into_iter()
        .map(|key| {
            let end_value = end.get(&key).copied().unwrap_or_default();
            let start_value = start.get(&key).copied().unwrap_or_default();
            (key, end_value - start_value)
        })
        .collect()
}

fn map_keys<T>(end: &BTreeMap<String, T>, start: &BTreeMap<String, T>) -> BTreeSet<String> {
    end.keys().chain(start.keys()).cloned().collect()
}

fn parse_i128(value: &str) -> i128 {
    value.parse().unwrap()
}
