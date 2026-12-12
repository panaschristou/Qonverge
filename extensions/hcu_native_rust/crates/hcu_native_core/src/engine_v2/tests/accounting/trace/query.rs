use super::acceptance_repair_tests::structural_range;
use super::*;

fn tick(raw: i128) -> Tick {
    Tick::new(raw).unwrap()
}

fn record(index: u64, lane: u16, start: i128, done: i128) -> TraceRecord {
    let mut record = TraceRecord::new(
        AllocationId(index + 1),
        InstanceId(index + 1),
        JobId(7),
        ResourceId(3),
        "QEC_DECODE",
        SequenceId(index + 1),
        tick(start),
        tick(start),
        tick(done),
        1,
    )
    .unwrap();
    record.source = "qec".to_string();
    record.resource_label = "GPU_0".to_string();
    record.lane = Some(LaneId(lane));
    record
}

fn scalar_digest(records: &[TraceRecord], commit_start: u64) -> TraceDigest {
    records
        .iter()
        .enumerate()
        .fold(TraceDigest::default(), |digest, (offset, record)| {
            digest
                .checked_append(TraceDigest::from_record(
                    record,
                    commit_start + u64::try_from(offset).unwrap(),
                ))
                .unwrap()
        })
}

fn scalar_aggregation(records: &[TraceRecord]) -> TraceAggregation {
    let mut projection = TraceMetricProjection::default();
    for record in records {
        projection.checked_record(record).unwrap();
    }
    TraceAggregation::from_projection(projection).unwrap()
}

#[test]
fn exact_queries_fail_closed_on_invalid_or_unretained_ranges() {
    let range = CompactTraceRange::structural(0, structural_range(4, true, true));
    assert!(matches!(
        range.expand_index_range(0..5, 5),
        Err(EngineV2Error::ModelValidation(_))
    ));
    assert!(matches!(
        range.expand_index_range(0..4, 3),
        Err(EngineV2Error::TraceExpansionLimit(3))
    ));
    assert!(range.expand_time_range(tick(4)..tick(3), 10).is_err());

    let mut sampled = BufferedTraceSink::new(TraceConfig::new(TraceMode::Sampled));
    sampled.record(record(0, 0, 0, 10)).unwrap();
    assert!(sampled.expand_index_range(0..1).is_err());
    assert!(sampled
        .first_conflict(&TraceConflictQuery {
            interval: tick(0)..tick(10),
            resource: ResourceId(3),
            lane: None,
        })
        .is_err());
}

#[test]
fn structural_queries_are_exact_and_billion_row_bounded() {
    let range = CompactTraceRange::structural(41, structural_range(8, true, true));
    let scalar = (0..range.row_count())
        .map(|index| range.record_at(index).unwrap())
        .collect::<Vec<_>>();
    let time = tick(15)..tick(25);

    assert_eq!(
        range.expand_time_range(time.clone(), 8).unwrap(),
        scalar
            .iter()
            .filter(|record| record.completed_at > time.start && record.started_at < time.end)
            .cloned()
            .collect::<Vec<_>>()
    );
    assert_eq!(range.aggregation().unwrap(), scalar_aggregation(&scalar));
    let conflict = range
        .first_conflict(&TraceConflictQuery {
            interval: tick(25)..tick(35),
            resource: ResourceId(8),
            lane: Some(LaneId(4)),
        })
        .unwrap()
        .unwrap();
    assert_eq!(conflict.commit_index, 46);
    assert_eq!(conflict.record.started_at, tick(20));

    let billion = CompactTraceRange::structural(7, structural_range(1_000_000_000, true, true));
    let tail = billion
        .expand_time_range(tick(4_999_999_995)..tick(5_000_000_000), 2)
        .unwrap();
    assert_eq!(tail.len(), 2);
    assert!(tail
        .iter()
        .all(|record| record.started_at == tick(4_999_999_990)));
    assert_eq!(
        billion
            .first_conflict(&TraceConflictQuery {
                interval: tick(0)..tick(5_000_000_000),
                resource: ResourceId(999),
                lane: None,
            })
            .unwrap(),
        None
    );
}
