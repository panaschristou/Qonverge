use std::{
    cell::Cell,
    cmp::Ordering,
    collections::{BTreeMap, HashMap},
};

use crate::engine_v2::foundation::performance_instrumentation::{
    performance_footprint, reset_performance_footprint,
};
use crate::{
    api::NativeSummary,
    engine_v2::{
        AccountingDelta, AccountingLedger, AllocationId, BufferedTraceSink, DurationTick,
        EngineV2Error, InstanceId, JobId, NativeSchedulerDiagnostics, ResourceId,
        ResourceSummaryMetadata, SchedulerState, SequenceId, Tick, TraceConfig, TraceCoverage,
        TraceMode, TraceRecord, TraceSink, TraceSpan, TransitionDelta, TICKS_PER_SECOND,
    },
};

use super::build_native_summary;

fn record(index: u64, enqueued: i128, started: i128, completed: i128) -> TraceRecord {
    TraceRecord::new(
        AllocationId(index + 1),
        InstanceId(index + 10),
        JobId(7),
        ResourceId(1),
        "CPU_PRE",
        SequenceId(index),
        Tick::new(enqueued).unwrap(),
        Tick::new(started).unwrap(),
        Tick::new(completed).unwrap(),
        2,
    )
    .unwrap()
}

fn completed_delta() -> AccountingDelta {
    AccountingDelta::from_completed_record(record(0, 10, 20, 50)).unwrap()
}

#[derive(Debug)]
struct CloneCountingKey {
    value: u8,
}

impl CloneCountingKey {
    fn new(value: u8) -> Self {
        Self { value }
    }
}

thread_local! {
    static ACCOUNTING_TEST_KEY_CLONES: Cell<usize> = const { Cell::new(0) };
}

impl Clone for CloneCountingKey {
    fn clone(&self) -> Self {
        ACCOUNTING_TEST_KEY_CLONES.set(ACCOUNTING_TEST_KEY_CLONES.get() + 1);
        Self::new(self.value)
    }
}

impl PartialEq for CloneCountingKey {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value
    }
}

impl Eq for CloneCountingKey {}

impl PartialOrd for CloneCountingKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CloneCountingKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.value.cmp(&other.value)
    }
}

#[test]
fn ledger_derives_service_wait_busy_and_queue_area_from_one_delta() {
    let mut ledger = AccountingLedger::default();

    ledger.apply(&completed_delta()).unwrap();

    assert_eq!(ledger.stage_service_ticks("CPU_PRE"), 30);
    assert_eq!(ledger.stage_wait_ticks("CPU_PRE"), 10);
    assert_eq!(ledger.resource_busy_capacity_ticks(ResourceId(1)), 60);
    assert_eq!(ledger.queue_area_ticks(ResourceId(1)), 10);
}

#[test]
fn ledger_apply_revert_reapply_is_exact() {
    let delta = completed_delta();
    let mut ledger = AccountingLedger::default();

    ledger.apply(&delta).unwrap();
    let applied = ledger.clone();
    ledger.revert(&delta).unwrap();
    assert_eq!(ledger, AccountingLedger::default());
    ledger.apply(&delta).unwrap();

    assert_eq!(ledger, applied);
}

#[test]
#[ignore = "release-only isolated allocation ablation"]
fn production_accounting_columns_reuse_warmed_slots_without_allocation() {
    let delta = AccountingDelta {
        elapsed: DurationTick::new(40).unwrap(),
        stage_service: BTreeMap::from([("CPU_PRE".to_string(), 30)]),
        stage_wait: BTreeMap::from([("CPU_PRE".to_string(), 10)]),
        resource_busy: BTreeMap::from([(ResourceId(1), 60)]),
        queue_area: BTreeMap::from([(ResourceId(1), 10)]),
        base_busy_wall: BTreeMap::from([("CPU".to_string(), 40)]),
        stage_count: BTreeMap::from([("CPU_PRE".to_string(), 1)]),
        batch_count: BTreeMap::from([("CPU_BATCH".to_string(), 1)]),
        ..AccountingDelta::default()
    };
    let mut ledger = AccountingLedger::default();

    ledger.apply(&delta).unwrap();
    assert_eq!(ledger.elapsed_ticks(), 40);
    assert_eq!(ledger.stage_service_ticks("CPU_PRE"), 30);
    assert_eq!(ledger.stage_wait_ticks("CPU_PRE"), 10);
    assert_eq!(ledger.resource_busy_capacity_ticks(ResourceId(1)), 60);
    assert_eq!(ledger.queue_area_ticks(ResourceId(1)), 10);
    assert_eq!(ledger.base_busy_wall()["CPU"], 40);
    assert_eq!(ledger.stage_count()["CPU_PRE"], 1);
    assert_eq!(ledger.batch_count()["CPU_BATCH"], 1);
    ledger.revert(&delta).unwrap();
    assert_eq!(ledger, AccountingLedger::default());
    let before = crate::test_allocator::snapshot();

    for _ in 0..1_024 {
        ledger.apply(&delta).unwrap();
        ledger.revert(&delta).unwrap();
    }

    let allocation = crate::test_allocator::snapshot().delta_since(before);
    assert_eq!(ledger, AccountingLedger::default());
    assert_eq!(allocation.allocation_calls, 0, "{allocation:?}");
    assert_eq!(allocation.allocated_bytes, 0, "{allocation:?}");
}

#[test]
#[ignore = "release-only isolated allocation ablation"]
fn production_accounting_point_lookups_borrow_stage_keys_without_allocation() {
    let delta = AccountingDelta {
        stage_service: BTreeMap::from([("CPU_PRE".to_string(), 30)]),
        stage_wait: BTreeMap::from([("CPU_PRE".to_string(), 10)]),
        resource_busy: BTreeMap::from([(ResourceId(1), 60)]),
        queue_area: BTreeMap::from([(ResourceId(1), 10)]),
        ..AccountingDelta::default()
    };
    let mut ledger = AccountingLedger::default();
    ledger.apply(&delta).unwrap();
    let before = crate::test_allocator::snapshot();

    for _ in 0..1_024 {
        std::hint::black_box(ledger.stage_service_ticks("CPU_PRE"));
        std::hint::black_box(ledger.stage_wait_ticks("CPU_PRE"));
        std::hint::black_box(ledger.resource_busy_capacity_ticks(ResourceId(1)));
        std::hint::black_box(ledger.queue_area_ticks(ResourceId(1)));
    }

    let allocation = crate::test_allocator::snapshot().delta_since(before);
    assert_eq!(allocation.allocation_calls, 0, "{allocation:?}");
    assert_eq!(allocation.allocated_bytes, 0, "{allocation:?}");
}

#[test]
fn production_accounting_columns_spill_arbitrary_cardinality_and_bound_resident_slots() {
    let stages = (0_u64..80)
        .map(|index| (format!("stage-{index:03}"), i128::from(index + 1)))
        .collect::<BTreeMap<_, _>>();
    let resources = (0_u32..80)
        .map(|index| (ResourceId(index + 1), u128::from(index + 1)))
        .collect::<BTreeMap<_, _>>();
    let queue_area = resources
        .iter()
        .map(|(resource, value)| (*resource, i128::try_from(*value).unwrap()))
        .collect::<BTreeMap<_, _>>();
    let bases = (0_u64..80)
        .map(|index| (format!("base-{index:03}"), i128::from(index + 1)))
        .collect::<BTreeMap<_, _>>();
    let stage_counts = stages
        .keys()
        .cloned()
        .map(|stage| (stage, 1_u64))
        .collect::<BTreeMap<_, _>>();
    let batches = (0_u64..80)
        .map(|index| (format!("batch-{index:03}"), 1_u64))
        .collect::<BTreeMap<_, _>>();
    let delta = AccountingDelta {
        stage_service: stages.clone(),
        stage_wait: stages.clone(),
        resource_busy: resources.clone(),
        queue_area: queue_area.clone(),
        base_busy_wall: bases.clone(),
        stage_count: stage_counts.clone(),
        batch_count: batches.clone(),
        ..AccountingDelta::default()
    };
    let mut ledger = AccountingLedger::default();

    ledger.apply(&delta).unwrap();

    assert_eq!(ledger.stage_service(), &stages);
    assert_eq!(ledger.stage_wait(), &stages);
    assert_eq!(ledger.resource_busy(), &resources);
    assert_eq!(ledger.queue_area(), &queue_area);
    assert_eq!(ledger.base_busy_wall(), &bases);
    assert_eq!(ledger.stage_count(), &stage_counts);
    assert_eq!(ledger.batch_count(), &batches);
    let (resident_slots, live_spills) = ledger.columnar_state_for_test();
    assert_eq!(resident_slots, [64, 64, 64, 64]);
    assert_eq!(live_spills, [16, 16, 16, 16, 16, 16, 16]);

    ledger.revert(&delta).unwrap();

    assert_eq!(ledger, AccountingLedger::default());
    assert!(ledger.stage_service().is_empty());
    assert!(ledger.stage_wait().is_empty());
    assert!(ledger.resource_busy().is_empty());
    assert!(ledger.queue_area().is_empty());
    assert!(ledger.base_busy_wall().is_empty());
    assert!(ledger.stage_count().is_empty());
    assert!(ledger.batch_count().is_empty());
    let (resident_slots, live_spills) = ledger.columnar_state_for_test();
    assert_eq!(resident_slots, [64, 64, 64, 64]);
    assert_eq!(live_spills, [0; 7]);
}

#[test]
#[ignore = "release-only isolated allocation ablation"]
fn production_trace_apply_revert_all_modes_bound_owned_record_allocation() {
    const CYCLES: u64 = 1_024;
    const MAX_ALLOCATED_BYTES_PER_MODE: u64 = 512 * 1_024;

    let delta = completed_delta();
    delta.validate().unwrap();

    for mode in [
        TraceMode::Off,
        TraceMode::Digest,
        TraceMode::Sampled,
        TraceMode::Memory,
        TraceMode::Streaming,
    ] {
        let mut sink = BufferedTraceSink::new(TraceConfig::new(mode).with_sample_rows(2));
        let before = sink.metadata();
        let apply = sink.plan_known_valid_delta(&delta, true).unwrap();
        sink.commit_plan(apply);
        let revert = sink.plan_known_valid_delta(&delta, false).unwrap();
        sink.commit_plan(revert);
        assert_eq!(sink.metadata(), before);
        let allocation_before = crate::test_allocator::snapshot();

        for _ in 0..CYCLES {
            let apply = sink.plan_known_valid_delta(&delta, true).unwrap();
            sink.commit_plan(apply);
            let revert = sink.plan_known_valid_delta(&delta, false).unwrap();
            sink.commit_plan(revert);
        }

        let allocation = crate::test_allocator::snapshot().delta_since(allocation_before);
        assert_eq!(sink.metadata(), before);
        let max_allocation_calls = if mode == TraceMode::Off {
            5 * CYCLES
        } else {
            8 * CYCLES
        };
        assert!(
            allocation.allocation_calls <= max_allocation_calls,
            "mode={} allocation={allocation:?}",
            mode.as_str()
        );
        assert!(
            allocation.allocated_bytes <= MAX_ALLOCATED_BYTES_PER_MODE,
            "mode={} allocation={allocation:?}",
            mode.as_str()
        );
    }
}

#[test]
#[ignore = "release-only isolated allocation ablation"]
fn production_trace_sample_window_steady_state_eliminates_historical_row_clones() {
    const WARMUP_BOUNDARIES: u64 = 16;
    const MEASURED_BOUNDARIES: u64 = 1_024;
    const MAX_ALLOCATIONS_PER_BOUNDARY: u64 = 5;
    const MAX_TOTAL_ALLOCATED_BYTES: u64 = 512 * 1_024;

    let delta = completed_delta();
    delta.validate().unwrap();
    let mut sink = BufferedTraceSink::new(TraceConfig::new(TraceMode::Digest).with_sample_rows(10));
    for _ in 0..WARMUP_BOUNDARIES {
        let plan = sink.plan_known_valid_delta(&delta, true).unwrap();
        sink.commit_plan(plan);
        sink.seal_committed_history();
    }
    let allocation_before = crate::test_allocator::snapshot();

    for _ in 0..MEASURED_BOUNDARIES {
        let plan = sink.plan_known_valid_delta(&delta, true).unwrap();
        sink.commit_plan(plan);
        sink.seal_committed_history();
    }

    let allocation = crate::test_allocator::snapshot().delta_since(allocation_before);
    let metadata = sink.metadata();
    assert_eq!(metadata.row_count, WARMUP_BOUNDARIES + MEASURED_BOUNDARIES);
    assert_eq!(metadata.first_rows.len(), 10);
    assert_eq!(metadata.last_rows.len(), 10);
    assert!(
        allocation.allocation_calls <= MAX_ALLOCATIONS_PER_BOUNDARY * MEASURED_BOUNDARIES,
        "{allocation:?}"
    );
    assert!(
        allocation.allocated_bytes <= MAX_TOTAL_ALLOCATED_BYTES,
        "{allocation:?}"
    );
}

#[test]
fn ledger_overflow_and_underflow_are_transactional() {
    let mut overflow = AccountingLedger::default();
    overflow
        .apply(&AccountingDelta {
            stage_service: BTreeMap::from([("safe".to_string(), 7)]),
            stage_wait: BTreeMap::from([("late".to_string(), i128::MAX)]),
            ..AccountingDelta::default()
        })
        .unwrap();
    let before_overflow = overflow.clone();
    let overflowing = AccountingDelta {
        stage_service: BTreeMap::from([("safe".to_string(), 1)]),
        stage_wait: BTreeMap::from([("late".to_string(), 1)]),
        ..AccountingDelta::default()
    };
    assert!(matches!(
        overflow.apply(&overflowing),
        Err(EngineV2Error::TickOverflow)
    ));
    assert_eq!(overflow, before_overflow);

    let mut underflow = AccountingLedger::default();
    underflow
        .apply(&AccountingDelta {
            stage_service: BTreeMap::from([("safe".to_string(), 7)]),
            ..AccountingDelta::default()
        })
        .unwrap();
    let before_underflow = underflow.clone();
    let underflowing = AccountingDelta {
        stage_service: BTreeMap::from([("safe".to_string(), 1)]),
        stage_wait: BTreeMap::from([("missing".to_string(), 1)]),
        ..AccountingDelta::default()
    };
    assert!(matches!(
        underflow.revert(&underflowing),
        Err(EngineV2Error::NegativeTick(-1))
    ));
    assert_eq!(underflow, before_underflow);
}

#[test]
fn accounting_delta_merge_preflights_every_metric_map_before_mutation() {
    let mut receiver = TransitionDelta {
        accounting: AccountingDelta {
            stage_service: BTreeMap::from([("safe".to_string(), 7)]),
            stage_wait: BTreeMap::from([("late".to_string(), i128::MAX)]),
            resource_busy: BTreeMap::from([(ResourceId(1), 5)]),
            queue_area: BTreeMap::from([(ResourceId(1), 6)]),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };
    let before = receiver.clone();
    let incoming = TransitionDelta {
        accounting: AccountingDelta {
            stage_service: BTreeMap::from([("safe".to_string(), 1)]),
            stage_wait: BTreeMap::from([("late".to_string(), 1)]),
            resource_busy: BTreeMap::from([(ResourceId(1), 1)]),
            queue_area: BTreeMap::from([(ResourceId(1), 1)]),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };

    assert!(matches!(
        receiver.merge(incoming),
        Err(EngineV2Error::TickOverflow)
    ));
    assert_eq!(receiver, before);
}

#[test]
fn accounting_delta_merge_checks_unsigned_and_count_maps_transactionally() {
    for (receiver_accounting, incoming_accounting) in [
        (
            AccountingDelta {
                stage_service: BTreeMap::from([("safe".to_string(), 7)]),
                resource_busy: BTreeMap::from([(ResourceId(1), u128::MAX)]),
                ..AccountingDelta::default()
            },
            AccountingDelta {
                stage_service: BTreeMap::from([("safe".to_string(), 1)]),
                resource_busy: BTreeMap::from([(ResourceId(1), 1)]),
                ..AccountingDelta::default()
            },
        ),
        (
            AccountingDelta {
                stage_service: BTreeMap::from([("safe".to_string(), 7)]),
                stage_count: BTreeMap::from([("late".to_string(), u64::MAX)]),
                ..AccountingDelta::default()
            },
            AccountingDelta {
                stage_service: BTreeMap::from([("safe".to_string(), 1)]),
                stage_count: BTreeMap::from([("late".to_string(), 1)]),
                ..AccountingDelta::default()
            },
        ),
        (
            AccountingDelta {
                stage_service: BTreeMap::from([("safe".to_string(), 7)]),
                batch_count: BTreeMap::from([("late".to_string(), u64::MAX)]),
                ..AccountingDelta::default()
            },
            AccountingDelta {
                stage_service: BTreeMap::from([("safe".to_string(), 1)]),
                batch_count: BTreeMap::from([("late".to_string(), 1)]),
                ..AccountingDelta::default()
            },
        ),
    ] {
        let mut receiver = TransitionDelta {
            accounting: receiver_accounting,
            ..TransitionDelta::default()
        };
        let before = receiver.clone();

        assert!(receiver
            .merge(TransitionDelta {
                accounting: incoming_accounting,
                ..TransitionDelta::default()
            })
            .is_err());
        assert_eq!(receiver, before);
    }
}

#[test]
fn scheduler_state_rolls_accounting_and_trace_back_exactly() {
    let mut state = SchedulerState::default();
    let delta = TransitionDelta {
        accounting: completed_delta(),
        ..TransitionDelta::default()
    };
    let signature = state.normalized_signature();

    state.apply_delta(&delta).unwrap();
    let applied_ledger = state.accounting.clone();
    let applied_trace = state.trace.metadata();
    assert_eq!(applied_trace.row_count, 1);

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.accounting, AccountingLedger::default());
    assert_eq!(state.trace.metadata().row_count, 0);
    assert_eq!(state.normalized_signature(), signature);

    state.apply_delta(&delta).unwrap();
    assert_eq!(state.accounting, applied_ledger);
    assert_eq!(state.trace.metadata(), applied_trace);
}

#[test]
fn merged_transition_reverts_multiple_trace_batches_as_one_exact_suffix() {
    let first = TransitionDelta {
        accounting: completed_delta(),
        ..TransitionDelta::default()
    };
    let second = TransitionDelta {
        accounting: AccountingDelta::from_completed_record(record(1, 30, 40, 70)).unwrap(),
        ..TransitionDelta::default()
    };
    let mut merged = first.clone();
    merged.merge(second.clone()).unwrap();
    let mut state = SchedulerState::default();

    state.apply_delta(&first).unwrap();
    state.apply_delta(&second).unwrap();
    assert_eq!(state.trace.metadata().row_count, 2);
    state.revert_delta(&merged).unwrap();

    assert_eq!(state.accounting, AccountingLedger::default());
    assert_eq!(state.trace.metadata().row_count, 0);
}

#[test]
fn zero_accounting_suffixes_are_noops_for_separate_and_merged_checkpoints() {
    let accounting = |value: u64| AccountingDelta {
        stage_service: BTreeMap::from([("DQC".to_string(), i128::from(value))]),
        stage_wait: BTreeMap::from([("DQC".to_string(), i128::from(value))]),
        resource_busy: BTreeMap::from([(ResourceId(1), u128::from(value))]),
        queue_area: BTreeMap::from([(ResourceId(1), i128::from(value))]),
        base_busy_wall: BTreeMap::from([("DQC".to_string(), i128::from(value))]),
        stage_count: BTreeMap::from([("DQC".to_string(), value)]),
        batch_count: BTreeMap::from([("DQC_BATCH".to_string(), value)]),
        ..AccountingDelta::default()
    };
    let first = TransitionDelta {
        accounting: accounting(7),
        ..TransitionDelta::default()
    };
    let zero = TransitionDelta {
        accounting: accounting(0),
        ..TransitionDelta::default()
    };
    let mut state = SchedulerState::default();

    state.apply_delta(&first).unwrap();
    let nonzero = state.normalized_signature();
    state.apply_delta(&zero).unwrap();
    state.revert_delta(&zero).unwrap();
    assert_eq!(state.normalized_signature(), nonzero);
    assert_eq!(state.accounting.stage_service_ticks("DQC"), 7);
    assert_eq!(state.accounting.stage_wait_ticks("DQC"), 7);
    assert_eq!(
        state.accounting.resource_busy_capacity_ticks(ResourceId(1)),
        7
    );
    assert_eq!(state.accounting.queue_area_ticks(ResourceId(1)), 7);
    assert_eq!(state.accounting.base_busy_wall()["DQC"], 7);
    assert_eq!(state.accounting.stage_count()["DQC"], 7);
    assert_eq!(state.accounting.batch_count()["DQC_BATCH"], 7);

    state.apply_delta(&zero).unwrap();
    let mut merged = first.clone();
    merged.merge(zero).unwrap();
    state.revert_delta(&merged).unwrap();
    assert_eq!(state.accounting, AccountingLedger::default());
    assert_eq!(state.trace.metadata().row_count, 0);
}

#[test]
fn late_invalid_trace_record_rejects_the_whole_state_delta_transactionally() {
    let mut accounting = completed_delta();
    let mut invalid = record(1, 30, 40, 70);
    invalid.completed_at = Tick::new(39).unwrap();
    accounting.trace_spans.push(TraceSpan::Record(invalid));
    let delta = TransitionDelta {
        accounting,
        ..TransitionDelta::default()
    };
    let mut state = SchedulerState::default();

    assert!(state.apply_delta(&delta).is_err());
    assert_eq!(state.accounting, AccountingLedger::default());
    assert_eq!(state.trace.metadata().row_count, 0);
}

#[test]
fn complete_trace_conservation_mismatches_are_rejected_transactionally() {
    let canonical = completed_delta();
    let mut mismatches = Vec::new();
    let mut service = canonical.clone();
    service.stage_service.insert("CPU_PRE".to_string(), 29);
    mismatches.push(service);
    let mut wait = canonical.clone();
    wait.stage_wait.insert("CPU_PRE".to_string(), 9);
    mismatches.push(wait);
    let mut busy = canonical.clone();
    busy.resource_busy.insert(ResourceId(1), 59);
    mismatches.push(busy);
    let mut queue = canonical.clone();
    queue.queue_area.insert(ResourceId(1), 9);
    mismatches.push(queue);
    let mut count = canonical.clone();
    count.stage_count.insert("CPU_PRE".to_string(), 2);
    mismatches.push(count);
    let mut batch_count = canonical;
    batch_count.batch_count.insert("batch".to_string(), 1);
    mismatches.push(batch_count);

    for accounting in mismatches {
        let mut state = SchedulerState::default();
        let before_signature = state.normalized_signature();
        assert!(state
            .apply_delta(&TransitionDelta {
                accounting,
                ..TransitionDelta::default()
            })
            .is_err());
        assert_eq!(state.accounting, AccountingLedger::default());
        assert_eq!(state.trace.metadata().row_count, 0);
        assert_eq!(state.normalized_signature(), before_signature);
    }
}

#[test]
fn trace_coverage_rejects_silent_trace_only_and_record_bearing_aggregate_deltas() {
    let trace_only = AccountingDelta {
        trace_coverage: TraceCoverage::Complete,
        trace_spans: vec![TraceSpan::Record(record(0, 10, 20, 50))],
        ..AccountingDelta::default()
    };
    let aggregate_with_hidden_record = AccountingDelta {
        trace_coverage: TraceCoverage::AggregateOnly,
        trace_spans: vec![TraceSpan::Record(record(0, 10, 20, 50))],
        ..AccountingDelta::default()
    };

    for accounting in [trace_only, aggregate_with_hidden_record] {
        assert!(SchedulerState::default()
            .apply_delta(&TransitionDelta {
                accounting,
                ..TransitionDelta::default()
            })
            .is_err());
    }
}

#[test]
fn aggregate_only_macro_metrics_merge_explicit_records_with_visible_partial_coverage() {
    let mut explicit = completed_delta();
    let aggregate = AccountingDelta {
        stage_service: BTreeMap::from([("CPU_PRE".to_string(), 5)]),
        ..AccountingDelta::default()
    };

    explicit.merge(&aggregate).unwrap();

    assert_eq!(explicit.trace_coverage, TraceCoverage::Partial);
    assert_eq!(explicit.stage_service["CPU_PRE"], 35);
    assert_eq!(explicit.trace_spans.len(), 1);
    AccountingLedger::default().apply(&explicit).unwrap();
}

#[test]
fn empty_accounting_merge_is_neutral_for_trace_coverage() {
    let completed = completed_delta();

    let mut left_identity = AccountingDelta::default();
    left_identity.merge(&completed).unwrap();
    assert_eq!(left_identity.trace_coverage, TraceCoverage::Complete);
    assert_eq!(left_identity, completed);

    let mut right_identity = completed.clone();
    right_identity.merge(&AccountingDelta::default()).unwrap();
    assert_eq!(right_identity.trace_coverage, TraceCoverage::Complete);
    assert_eq!(right_identity, completed);
}

#[test]
fn default_is_a_two_sided_merge_identity_for_trace_empty_complete_accounting() {
    let complete = AccountingDelta {
        trace_coverage: TraceCoverage::Complete,
        ..AccountingDelta::default()
    };

    let mut left_identity = AccountingDelta::default();
    left_identity.merge(&complete).unwrap();
    assert_eq!(left_identity, complete);

    let mut right_identity = complete.clone();
    right_identity.merge(&AccountingDelta::default()).unwrap();
    assert_eq!(right_identity, complete);
}

#[test]
fn zero_valued_trace_maps_are_merge_empty_and_grouping_invariant() {
    let zero_only = AccountingDelta {
        stage_service: BTreeMap::from([("ZERO_SERVICE".to_string(), 0)]),
        stage_wait: BTreeMap::from([("ZERO_WAIT".to_string(), 0)]),
        resource_busy: BTreeMap::from([(ResourceId(98), 0)]),
        queue_area: BTreeMap::from([(ResourceId(99), 0)]),
        stage_count: BTreeMap::from([("ZERO_STAGE_COUNT".to_string(), 0)]),
        batch_count: BTreeMap::from([("ZERO_BATCH_COUNT".to_string(), 0)]),
        ..AccountingDelta::default()
    };
    let completed = completed_delta();

    let mut direct = completed.clone();
    direct.merge(&zero_only).unwrap();
    assert_eq!(direct.trace_coverage, TraceCoverage::Complete);

    let mut zero_then_completed = AccountingDelta::default();
    zero_then_completed.merge(&zero_only).unwrap();
    zero_then_completed.merge(&completed).unwrap();
    assert_eq!(zero_then_completed.trace_coverage, TraceCoverage::Complete);
    assert_eq!(zero_then_completed, direct);

    let mut completed_then_zero = AccountingDelta::default();
    completed_then_zero.merge(&completed).unwrap();
    completed_then_zero.merge(&zero_only).unwrap();
    assert_eq!(completed_then_zero, direct);
}

#[test]
fn validated_accounting_hot_path_does_not_repeat_delta_validation() {
    let delta = completed_delta();
    reset_performance_footprint();

    delta.validate().unwrap();
    assert_eq!(performance_footprint().accounting_delta_validations, 1);

    let ledger = AccountingLedger::default();
    ledger.preflight_apply_known_valid(&delta).unwrap();
    let sink = BufferedTraceSink::new(TraceConfig::new(TraceMode::Digest));
    sink.plan_known_valid_delta(&delta, true).unwrap();

    assert_eq!(performance_footprint().accounting_delta_validations, 1);
}

#[test]
fn accounting_trace_conservation_compares_borrowed_map_entries() {
    let records = BTreeMap::from([
        (CloneCountingKey::new(1), 7_u64),
        (CloneCountingKey::new(2), 0_u64),
    ]);
    let canonical = BTreeMap::from([
        (CloneCountingKey::new(1), 7_u64),
        (CloneCountingKey::new(3), 0_u64),
    ]);
    ACCOUNTING_TEST_KEY_CLONES.set(0);

    super::delta::validate_trace_map_for_test(&records, &canonical, true).unwrap();
    super::delta::validate_trace_map_for_test(&records, &canonical, false).unwrap();

    assert_eq!(ACCOUNTING_TEST_KEY_CLONES.get(), 0);
}

#[test]
fn v1_metadata_describes_only_public_rows_for_aggregate_only_and_partial_coverage() {
    let aggregate = AccountingDelta {
        stage_service: BTreeMap::from([("CPU_PRE".to_string(), 5)]),
        stage_count: BTreeMap::from([("CPU_PRE".to_string(), 2)]),
        ..AccountingDelta::default()
    };
    let mut aggregate_state = SchedulerState::default();
    aggregate_state
        .apply_delta(&TransitionDelta {
            accounting: aggregate.clone(),
            ..TransitionDelta::default()
        })
        .unwrap();
    let aggregate_summary = build_native_summary(
        &aggregate_state,
        &BTreeMap::new(),
        NativeSchedulerDiagnostics::default(),
        NativeSummary::default(),
    )
    .unwrap();
    let aggregate_metadata = &aggregate_summary.reservation_trace_metadata;
    assert_eq!(aggregate_metadata["row_count"], serde_json::json!(0));
    assert_eq!(aggregate_metadata["totals"]["count"], serde_json::json!(0));
    assert_eq!(
        aggregate_metadata["totals"]["service_s"],
        serde_json::json!(0.0)
    );
    assert_eq!(aggregate_metadata["by_stage"], serde_json::json!({}));
    assert_eq!(
        aggregate_metadata["sample_rows"]["first"],
        serde_json::json!([])
    );
    assert_eq!(
        aggregate_metadata["sample_rows"]["last"],
        serde_json::json!([])
    );
    assert_eq!(
        aggregate_metadata["canonical_accounting"]["coverage"],
        serde_json::json!("aggregate_only")
    );
    assert_eq!(
        aggregate_metadata["canonical_accounting"]["totals_ticks"]["service"],
        serde_json::json!("5")
    );
    assert_eq!(
        aggregate_metadata["canonical_accounting"]["totals"]["count"],
        serde_json::json!(2)
    );

    let explicit = completed_delta();
    let mut partial = explicit.clone();
    partial.merge(&aggregate).unwrap();
    let resources = BTreeMap::from([(
        ResourceId(1),
        ResourceSummaryMetadata::new("resource_1", "resource_1", 2).unwrap(),
    )]);
    let mut explicit_state = SchedulerState::default();
    explicit_state
        .apply_delta(&TransitionDelta {
            accounting: explicit,
            ..TransitionDelta::default()
        })
        .unwrap();
    let mut partial_state = SchedulerState::default();
    partial_state
        .apply_delta(&TransitionDelta {
            accounting: partial,
            ..TransitionDelta::default()
        })
        .unwrap();
    let explicit_metadata = build_native_summary(
        &explicit_state,
        &resources,
        NativeSchedulerDiagnostics::default(),
        NativeSummary::default(),
    )
    .unwrap()
    .reservation_trace_metadata;
    let partial_metadata = build_native_summary(
        &partial_state,
        &resources,
        NativeSchedulerDiagnostics::default(),
        NativeSummary::default(),
    )
    .unwrap()
    .reservation_trace_metadata;
    for key in [
        "row_count",
        "ordered_fnv1a64",
        "order_insensitive_fnv1a64",
        "time_bounds",
        "totals",
        "by_resource",
        "by_stage",
        "by_source",
        "sample_rows",
    ] {
        assert_eq!(
            partial_metadata[key], explicit_metadata[key],
            "v1 key {key}"
        );
    }
    assert_eq!(
        partial_metadata["canonical_accounting"]["coverage"],
        serde_json::json!("partial")
    );
    assert_eq!(
        partial_metadata["canonical_accounting"]["totals_ticks"]["service"],
        serde_json::json!("35")
    );
    assert_eq!(
        partial_metadata["canonical_accounting"]["totals"]["count"],
        serde_json::json!(3)
    );
}

#[test]
fn trace_modes_preserve_retention_meanings_and_logical_digest() {
    let mut delta = completed_delta();
    delta
        .merge(&AccountingDelta::from_completed_record(record(1, 30, 40, 70)).unwrap())
        .unwrap();
    let mut digests = Vec::new();

    for mode in [
        TraceMode::Off,
        TraceMode::Memory,
        TraceMode::Streaming,
        TraceMode::Sampled,
        TraceMode::Digest,
    ] {
        let config = TraceConfig::new(mode).with_sample_rows(1);
        let mut sink = BufferedTraceSink::new(config);
        sink.record_delta(&delta).unwrap();
        let metadata = sink.metadata();
        assert_eq!(metadata.mode, mode);
        let tracing_enabled = mode != TraceMode::Off;
        assert_eq!(metadata.row_count, if tracing_enabled { 2 } else { 0 });
        assert_eq!(metadata.first_rows.len(), usize::from(tracing_enabled));
        assert_eq!(metadata.last_rows.len(), usize::from(tracing_enabled));
        assert_eq!(
            sink.retained_records().len(),
            if matches!(mode, TraceMode::Memory | TraceMode::Streaming) {
                2
            } else {
                0
            }
        );
        if tracing_enabled {
            digests.push((metadata.ordered_fnv1a64, metadata.order_insensitive_fnv1a64));
        } else {
            assert_eq!(metadata.ordered_fnv1a64, None);
            assert_eq!(metadata.order_insensitive_fnv1a64, None);
            assert!(metadata.by_resource.is_empty());
            assert!(metadata.by_stage.is_empty());
            assert!(metadata.by_source.is_empty());
        }
    }

    assert!(digests.windows(2).all(|pair| pair[0] == pair[1]));
}

#[test]
fn retained_record_view_tracks_apply_revert_and_reapply_exactly() {
    let first_record = record(0, 10, 20, 50);
    let second_record = record(1, 30, 40, 70);
    let first_delta = AccountingDelta::from_completed_record(first_record.clone()).unwrap();
    let second_delta = AccountingDelta::from_completed_record(second_record.clone()).unwrap();
    let mut sink = BufferedTraceSink::new(TraceConfig::new(TraceMode::Memory));

    sink.record_delta(&first_delta).unwrap();
    assert_eq!(sink.retained_records(), std::slice::from_ref(&first_record));

    sink.record_delta(&second_delta).unwrap();
    assert_eq!(
        sink.retained_records(),
        &[first_record.clone(), second_record.clone()]
    );

    sink.revert_delta(&second_delta).unwrap();
    assert_eq!(sink.retained_records(), std::slice::from_ref(&first_record));

    sink.record_delta(&second_delta).unwrap();
    assert_eq!(sink.retained_records(), &[first_record, second_record]);
}

#[test]
fn off_trace_preserves_and_reverts_qec_summary_endpoints_without_rows() {
    let mut readout = record(0, 10, 20, 30);
    readout.source = "qec".to_string();
    readout.stage = "QEC_READOUT".to_string();
    readout.stage_signature = readout.stage.clone();
    readout.task_index = Some(3);
    let mut final_apply = record(1, 40, 50, 80);
    final_apply.source = "qec".to_string();
    final_apply.stage = "QEC_CTRL_APPLY".to_string();
    final_apply.stage_signature = final_apply.stage.clone();
    final_apply.task_index = Some(3);
    let mut delta = AccountingDelta::from_completed_record(readout).unwrap();
    delta
        .merge(&AccountingDelta::from_completed_record(final_apply).unwrap())
        .unwrap();
    let mut sink = BufferedTraceSink::new(TraceConfig::new(TraceMode::Off));

    sink.record_delta(&delta).unwrap();
    let applied = sink.metadata();
    assert_eq!(applied.row_count, 0);
    assert_eq!(applied.qec_start["7:3:0"], Tick::new(20).unwrap());
    assert_eq!(applied.qec_final_apply["7:3:0"], Tick::new(80).unwrap());

    sink.revert_delta(&delta).unwrap();
    let reverted = sink.metadata();
    assert_eq!(reverted.row_count, 0);
    assert!(reverted.qec_start.is_empty());
    assert!(reverted.qec_final_apply.is_empty());
}

#[test]
fn trace_digest_is_deterministic_across_delta_grouping() {
    let first = completed_delta();
    let second = AccountingDelta::from_completed_record(record(1, 30, 40, 70)).unwrap();
    let mut combined = first.clone();
    combined.merge(&second).unwrap();

    let mut batched = BufferedTraceSink::new(TraceConfig::new(TraceMode::Digest));
    batched.record_delta(&combined).unwrap();
    let mut separate = BufferedTraceSink::new(TraceConfig::new(TraceMode::Digest));
    for accounting in [first, second] {
        separate.record_delta(&accounting).unwrap();
    }

    assert_eq!(batched.metadata(), separate.metadata());
}

#[test]
fn v1_digest_matches_fixed_public_row_vector_and_ignores_hidden_ids() {
    let mut first = BufferedTraceSink::new(TraceConfig::new(TraceMode::Digest));
    first.record_delta(&completed_delta()).unwrap();
    let expected_ordered = "399a2abdea973111";
    assert_eq!(
        first.metadata().ordered_fnv1a64.as_deref(),
        Some(expected_ordered),
    );

    let mut same_public_row = record(0, 10, 20, 50);
    same_public_row.allocation = AllocationId(999);
    same_public_row.instance = InstanceId(999);
    let mut second = BufferedTraceSink::new(TraceConfig::new(TraceMode::Digest));
    second
        .record_delta(&AccountingDelta::from_completed_record(same_public_row).unwrap())
        .unwrap();

    assert_eq!(
        first.metadata().ordered_fnv1a64,
        second.metadata().ordered_fnv1a64
    );
    assert_eq!(
        first.metadata().order_insensitive_fnv1a64,
        second.metadata().order_insensitive_fnv1a64
    );
}

#[test]
fn trace_digest_preserves_commit_index_in_both_v1_hashes() {
    let first = completed_delta();
    let second = AccountingDelta::from_completed_record(record(1, 30, 40, 70)).unwrap();
    let mut forward = BufferedTraceSink::new(TraceConfig::new(TraceMode::Digest));
    let mut reverse = BufferedTraceSink::new(TraceConfig::new(TraceMode::Digest));

    for accounting in [first.clone(), second.clone()] {
        forward.record_delta(&accounting).unwrap();
    }
    for accounting in [second, first] {
        reverse.record_delta(&accounting).unwrap();
    }

    assert_ne!(
        forward.metadata().ordered_fnv1a64,
        reverse.metadata().ordered_fnv1a64
    );
    assert_ne!(
        forward.metadata().order_insensitive_fnv1a64,
        reverse.metadata().order_insensitive_fnv1a64
    );
}

#[test]
fn memory_trace_range_expansion_is_exact_checked_and_never_truncated() {
    let mut sink =
        BufferedTraceSink::new(TraceConfig::new(TraceMode::Memory).with_expansion_limit(1));
    for accounting in [
        AccountingDelta::from_completed_record(record(0, 0, 10, 20)).unwrap(),
        AccountingDelta::from_completed_record(record(1, 20, 30, 40)).unwrap(),
        AccountingDelta::from_completed_record(record(2, 40, 50, 60)).unwrap(),
    ] {
        sink.record_delta(&accounting).unwrap();
    }

    assert_eq!(
        sink.expand_range(Tick::new(21).unwrap()..Tick::new(41).unwrap())
            .unwrap(),
        vec![record(1, 20, 30, 40)]
    );
    assert!(matches!(
        sink.expand_range(Tick::ZERO..Tick::new(61).unwrap()),
        Err(EngineV2Error::TraceExpansionLimit(1))
    ));
    assert!(sink
        .expand_range(Tick::new(10).unwrap()..Tick::new(9).unwrap())
        .is_err());
}

#[test]
fn range_expansion_honors_half_open_boundaries_and_bounds_temporary_output() {
    let mut sink =
        BufferedTraceSink::new(TraceConfig::new(TraceMode::Memory).with_expansion_limit(3));
    for index in 0..1_000_u64 {
        let start = i128::from(index) * 10 + 10;
        sink.record(record(index, start - 5, start, start + 10))
            .unwrap();
    }

    assert!(sink
        .expand_range(Tick::new(15).unwrap()..Tick::new(15).unwrap())
        .unwrap()
        .is_empty());
    assert!(sink
        .expand_range(Tick::ZERO..Tick::new(10).unwrap())
        .unwrap()
        .is_empty());
    assert_eq!(
        sink.expand_range(Tick::new(10).unwrap()..Tick::new(20).unwrap())
            .unwrap()
            .len(),
        1
    );
    assert!(sink
        .expand_range(Tick::new(20).unwrap()..Tick::new(20).unwrap())
        .unwrap()
        .is_empty());
    assert!(matches!(
        sink.expand_range(Tick::ZERO..Tick::new(20_000).unwrap()),
        Err(EngineV2Error::TraceExpansionLimit(3))
    ));
    assert!(sink.test_last_expansion_peak() <= 3);
}

#[test]
fn checkpoint_journal_scales_with_touched_keys_not_historical_aggregate_cardinality() {
    let mut sink = BufferedTraceSink::new(TraceConfig::new(TraceMode::Digest).with_sample_rows(2));
    for index in 0..100_u64 {
        let mut unique = record(index, 10, 20, 50);
        unique.resource = ResourceId(u32::try_from(index + 1).unwrap());
        unique.resource_label = format!("device_{index}");
        unique.stage = format!("stage_{index}");
        unique.stage_signature = unique.stage.clone();
        unique.source = format!("source_{index}");
        sink.record(unique).unwrap();
    }
    sink.flush_committed().unwrap();
    assert_eq!(sink.test_aggregate_key_count(), 300);

    let mut final_record = record(1_000, 10, 20, 50);
    final_record.resource = ResourceId(1_001);
    final_record.resource_label = "final_device".to_string();
    final_record.stage = "final_stage".to_string();
    final_record.stage_signature = final_record.stage.clone();
    final_record.source = "final_source".to_string();
    sink.record(final_record).unwrap();
    let shape = sink.test_checkpoint_shape();

    assert_eq!(shape.receipts, 1);
    assert_eq!(shape.aggregate_endpoint_units, 3);
    assert_eq!(shape.record_units, 1);
    assert!(shape.sample_units <= 4);
}

#[test]
fn sealing_committed_trace_history_preserves_authority_and_new_reversibility() {
    let mut sink = BufferedTraceSink::new(TraceConfig::new(TraceMode::Digest).with_sample_rows(2));
    let accounting = completed_delta();

    sink.record_delta(&accounting).unwrap();
    let committed = sink.metadata();
    assert_eq!(sink.test_checkpoint_shape().receipts, 1);
    let resident_with_rollback = sink.resident_object_count().unwrap();

    sink.seal_committed_history();
    assert_eq!(sink.test_checkpoint_shape().receipts, 0);
    assert_eq!(sink.metadata(), committed);
    assert!(sink.resident_object_count().unwrap() < resident_with_rollback);

    sink.record_delta(&accounting).unwrap();
    assert_eq!(sink.test_checkpoint_shape().receipts, 1);
    sink.revert_delta(&accounting).unwrap();
    assert_eq!(sink.test_checkpoint_shape().receipts, 0);
    assert_eq!(sink.metadata(), committed);
}

#[test]
fn streaming_trace_does_no_io_until_explicit_commit_flush() {
    let dir = std::env::temp_dir().join(format!(
        "hybridqc_v2_trace_{}_{}",
        std::process::id(),
        std::thread::current().name().unwrap_or("accounting")
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let mut sink = BufferedTraceSink::new(
        TraceConfig::new(TraceMode::Streaming)
            .with_stream_dir(dir.clone())
            .with_stream_shard_rows(1),
    );
    let accounting = completed_delta();

    sink.record_delta(&accounting).unwrap();
    assert!(!dir.exists());
    sink.revert_delta(&accounting).unwrap();
    assert!(!dir.exists());
    sink.record_delta(&accounting).unwrap();
    sink.flush_committed().unwrap();

    assert!(dir.join("reservation_trace_000000.jsonl").is_file());
    assert!(dir.join("manifest.json").is_file());
    assert!(sink.retained_records().is_empty());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn trace_and_ledger_are_equivalent_when_driven_by_the_same_delta() {
    let accounting = completed_delta();
    let mut ledger = AccountingLedger::default();
    let mut trace = BufferedTraceSink::new(TraceConfig::new(TraceMode::Memory));

    ledger.apply(&accounting).unwrap();
    trace.record_delta(&accounting).unwrap();
    let metadata = trace.metadata();

    assert_eq!(
        metadata.service_ticks,
        ledger.stage_service_ticks("CPU_PRE")
    );
    assert_eq!(metadata.wait_ticks, ledger.stage_wait_ticks("CPU_PRE"));
    assert_eq!(
        metadata.busy_capacity_ticks,
        ledger.resource_busy_capacity_ticks(ResourceId(1))
    );
    assert_eq!(
        metadata.queue_area_ticks,
        ledger.queue_area_ticks(ResourceId(1))
    );
}

#[test]
fn scheduler_diagnostics_report_execution_without_changing_metrics() {
    let mut state = SchedulerState::default();
    let mut accounting = completed_delta();
    accounting.elapsed = DurationTick::new(TICKS_PER_SECOND).unwrap();
    state
        .apply_delta(&TransitionDelta {
            accounting,
            ..TransitionDelta::default()
        })
        .unwrap();
    let resources = BTreeMap::from([(
        ResourceId(1),
        ResourceSummaryMetadata::new("CPU_0", "CPU", 2).unwrap(),
    )]);
    let baseline = NativeSchedulerDiagnostics {
        engine: "v2".to_string(),
        execution: "microstep".to_string(),
        ..NativeSchedulerDiagnostics::default()
    };
    let mut explicit = baseline.clone();
    explicit.execution = "microstep".to_string();
    explicit.explicit_kernel_steps = 10;

    let baseline_summary =
        build_native_summary(&state, &resources, baseline, NativeSummary::default()).unwrap();
    let explicit_summary =
        build_native_summary(&state, &resources, explicit, NativeSummary::default()).unwrap();

    assert_eq!(
        baseline_summary.scheduler_diagnostics.execution,
        "microstep"
    );
    assert_eq!(baseline_summary.total_time_s, 1.0);
    for key in [
        "schema",
        "mode",
        "row_count",
        "authority_digest",
        "ordered_fnv1a64",
        "order_insensitive_fnv1a64",
        "time_bounds",
        "totals",
        "by_resource",
        "by_stage",
        "by_source",
        "sample_rows",
    ] {
        assert!(
            baseline_summary
                .reservation_trace_metadata
                .contains_key(key),
            "missing compatible trace metadata key {key}"
        );
    }
    assert_eq!(
        baseline_summary.stage_service_time_s,
        explicit_summary.stage_service_time_s
    );
    assert_eq!(
        baseline_summary.device_busy_s,
        explicit_summary.device_busy_s
    );
    assert_eq!(
        baseline_summary.avg_q_by_base,
        explicit_summary.avg_q_by_base
    );
}

#[test]
fn summary_preserves_capacity_wall_grouping_and_derived_stage_meanings() {
    let ticks = TICKS_PER_SECOND;
    let mut state = SchedulerState::default();
    state
        .apply_delta(&TransitionDelta {
            accounting: AccountingDelta {
                elapsed: DurationTick::new(ticks).unwrap(),
                stage_service: BTreeMap::from([
                    ("COMPILATION_ANALYZE".to_string(), ticks / 4),
                    ("QEC_READOUT".to_string(), ticks / 5),
                    ("QEC_DECODE".to_string(), ticks / 2),
                ]),
                stage_wait: BTreeMap::from([
                    ("COMPILATION_ANALYZE".to_string(), ticks / 10),
                    ("QEC_READOUT".to_string(), ticks / 20),
                    ("QEC_DECODE".to_string(), ticks / 4),
                ]),
                resource_busy: BTreeMap::from([
                    (ResourceId(1), u128::try_from(2 * ticks).unwrap()),
                    (ResourceId(2), u128::try_from(ticks / 2).unwrap()),
                ]),
                queue_area: BTreeMap::from([(ResourceId(1), ticks), (ResourceId(2), 3 * ticks)]),
                base_busy_wall: BTreeMap::from([("CPU".to_string(), ticks)]),
                ..AccountingDelta::default()
            },
            ..TransitionDelta::default()
        })
        .unwrap();
    let resources = BTreeMap::from([
        (
            ResourceId(1),
            ResourceSummaryMetadata::new("CPU_0", "CPU", 2).unwrap(),
        ),
        (
            ResourceId(2),
            ResourceSummaryMetadata::new("CPU_1", "CPU", 1).unwrap(),
        ),
    ]);
    let mut stale = NativeSummary::default();
    stale.busy_by_base.insert("CPU".to_string(), 999.0);
    stale.util_by_base.insert("CPU".to_string(), 999.0);
    stale.util_cap_by_base.insert("CPU".to_string(), 999.0);
    stale.avg_q_by_base.insert("CPU".to_string(), 999.0);
    stale.orchestration_time_s = 999.0;
    stale
        .subroutine_service_time_s
        .insert("qec".to_string(), 999.0);
    stale.qec_stage_bottleneck_service = "STALE".to_string();
    stale.qec_stage_bottleneck_wait = "STALE".to_string();

    let summary = build_native_summary(
        &state,
        &resources,
        NativeSchedulerDiagnostics::default(),
        stale,
    )
    .unwrap();

    assert_eq!(summary.device_busy_s["CPU_0"], 2.0);
    assert_eq!(summary.device_busy_s["CPU_1"], 0.5);
    assert_eq!(summary.busy_by_base["CPU"], 2.5);
    assert_eq!(summary.util_by_base["CPU"], 1.0);
    assert!((summary.util_cap_by_base["CPU"] - (2.5 / 3.0)).abs() < 1e-12);
    assert_eq!(summary.avg_q_by_base["CPU"], 2.0);
    assert_eq!(summary.orchestration_time_s, 0.6);
    assert_eq!(summary.subroutine_service_time_s["compilation"], 0.25);
    assert_eq!(summary.subroutine_wait_time_s["compilation"], 0.1);
    assert_eq!(summary.subroutine_service_time_s["qec"], 0.7);
    assert_eq!(summary.subroutine_wait_time_s["qec"], 0.3);
    assert_eq!(summary.qec_stage_bottleneck_service, "QEC_DECODE");
    assert_eq!(summary.qec_stage_bottleneck_wait, "QEC_DECODE");
}

#[test]
fn summary_preserves_zero_keys_for_idle_devices_and_bases() {
    let ticks = TICKS_PER_SECOND;
    let mut state = SchedulerState::default();
    state
        .apply_delta(&TransitionDelta {
            accounting: AccountingDelta {
                elapsed: DurationTick::new(ticks).unwrap(),
                resource_busy: BTreeMap::from([(ResourceId(1), u128::try_from(ticks).unwrap())]),
                ..AccountingDelta::default()
            },
            ..TransitionDelta::default()
        })
        .unwrap();
    let resources = BTreeMap::from([
        (
            ResourceId(1),
            ResourceSummaryMetadata::new("CPU_0", "CPU", 2).unwrap(),
        ),
        (
            ResourceId(2),
            ResourceSummaryMetadata::new("GPU_0", "GPU", 4).unwrap(),
        ),
    ]);

    let summary = build_native_summary(
        &state,
        &resources,
        NativeSchedulerDiagnostics::default(),
        NativeSummary::default(),
    )
    .unwrap();

    assert_eq!(
        summary.device_busy_s,
        HashMap::from([("CPU_0".to_string(), 1.0), ("GPU_0".to_string(), 0.0),])
    );
    assert_eq!(
        summary.busy_by_base,
        HashMap::from([("CPU".to_string(), 1.0), ("GPU".to_string(), 0.0),])
    );
    assert_eq!(
        summary.util_cap_by_base,
        HashMap::from([("CPU".to_string(), 0.5), ("GPU".to_string(), 0.0),])
    );
    assert_eq!(
        summary.util_by_base,
        HashMap::from([("CPU".to_string(), 0.0), ("GPU".to_string(), 0.0),])
    );
    assert_eq!(
        summary.avg_q_by_base,
        HashMap::from([("CPU".to_string(), 0.0), ("GPU".to_string(), 0.0),])
    );
}

#[test]
fn scheduler_state_owns_a_concrete_transactional_trace_sink() {
    fn require_concrete(_: &BufferedTraceSink) {}

    let mut state = SchedulerState::default();
    require_concrete(&state.trace);
    let before = state.trace.metadata();
    let mut invalid = completed_delta();
    invalid.stage_service.insert("CPU_PRE".to_string(), 1);

    assert!(state
        .apply_delta(&TransitionDelta {
            accounting: invalid,
            ..TransitionDelta::default()
        })
        .is_err());
    assert_eq!(state.trace.metadata(), before);
    assert_eq!(state.accounting, AccountingLedger::default());
}

#[test]
fn trace_metadata_v1_shape_is_complete_and_mode_compatible() {
    let resources = BTreeMap::from([(
        ResourceId(1),
        ResourceSummaryMetadata::new("resource_1", "resource_1", 2).unwrap(),
    )]);
    let mut memory_state = SchedulerState::default();
    memory_state
        .apply_delta(&TransitionDelta {
            accounting: completed_delta(),
            ..TransitionDelta::default()
        })
        .unwrap();
    let memory = build_native_summary(
        &memory_state,
        &resources,
        NativeSchedulerDiagnostics::default(),
        NativeSummary::default(),
    )
    .unwrap();
    let metadata = &memory.reservation_trace_metadata;
    assert_eq!(
        metadata["schema"],
        serde_json::json!("hybridqc.reservation_trace_metadata.v1")
    );
    for key in [
        "mode",
        "row_count",
        "ordered_fnv1a64",
        "order_insensitive_fnv1a64",
        "time_bounds",
        "totals",
        "by_resource",
        "by_stage",
        "by_source",
        "sample_rows",
        "diagnostic_effect_ledgers",
    ] {
        assert!(metadata.contains_key(key), "missing v1 key {key}");
    }
    assert_eq!(metadata["authority_digest"]["complete"], true);
    assert_eq!(metadata["authority_digest"]["row_count"], 1);
    assert!(!metadata.contains_key("streaming"));
    assert_eq!(
        metadata["diagnostic_effect_ledgers"]["retention"],
        serde_json::json!("memory")
    );

    let dir = std::env::temp_dir().join("hybridqc_v2_metadata_shape");
    let streaming_state = SchedulerState {
        trace: BufferedTraceSink::new(
            TraceConfig::new(TraceMode::Streaming)
                .with_stream_dir(dir.clone())
                .with_stream_shard_rows(17),
        ),
        ..SchedulerState::default()
    };
    let streaming = build_native_summary(
        &streaming_state,
        &BTreeMap::new(),
        NativeSchedulerDiagnostics::default(),
        NativeSummary::default(),
    )
    .unwrap();
    assert_eq!(
        streaming.reservation_trace_metadata["streaming"],
        serde_json::json!({
            "dir": dir.display().to_string(),
            "shards": 0,
            "shard_rows_target": 17,
        })
    );
}

#[test]
fn default_streaming_directory_is_resolved_for_publication_and_metadata() {
    let expected =
        std::env::temp_dir().join(format!("hybridqc_reservation_trace_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&expected);
    let mut state = SchedulerState {
        trace: BufferedTraceSink::new(
            TraceConfig::new(TraceMode::Streaming).with_stream_shard_rows(1),
        ),
        ..SchedulerState::default()
    };
    state
        .apply_delta(&TransitionDelta {
            accounting: completed_delta(),
            ..TransitionDelta::default()
        })
        .unwrap();
    state.flush_committed_trace().unwrap();

    assert_eq!(state.trace.metadata().stream_dir, Some(expected.clone()));
    assert!(expected.join("reservation_trace_000000.jsonl").is_file());
    assert!(expected.join("manifest.json").is_file());
    let summary = build_native_summary(
        &state,
        &BTreeMap::from([(
            ResourceId(1),
            ResourceSummaryMetadata::new("resource_1", "resource_1", 2).unwrap(),
        )]),
        NativeSchedulerDiagnostics::default(),
        NativeSummary::default(),
    )
    .unwrap();
    assert_eq!(
        summary.reservation_trace_metadata["streaming"]["dir"],
        serde_json::json!(expected.display().to_string())
    );
    std::fs::remove_dir_all(expected).unwrap();
}
