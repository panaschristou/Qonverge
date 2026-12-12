use std::collections::BTreeSet;

use super::*;

fn structural_span(public_sequences: bool) -> TraceSpan {
    TraceSpan::Structural(structural_range(6, public_sequences, false))
}

pub(super) fn structural_range(
    row_count: u64,
    public_sequences: bool,
    allocated: bool,
) -> StructuralTraceRange {
    let instances = InstanceRange::new(InstanceId(1), row_count).unwrap();
    let sequences =
        public_sequences.then(|| SequenceRange::new(SequenceId(100), row_count).unwrap());
    let prefix = (0..2)
        .map(|index| {
            TraceRecord::new(
                AllocationId(index + 1),
                InstanceId(index + 1),
                JobId(1),
                ResourceId(1),
                "CPU_PRE",
                sequences
                    .map(|range| range.at(index).unwrap())
                    .unwrap_or(SequenceId(index + 1)),
                Tick::ZERO,
                Tick::ZERO,
                Tick::new(10).unwrap(),
                1,
            )
            .unwrap()
        })
        .collect();
    let lanes = if allocated {
        vec![
            StructuralTraceLaneFormula::new(
                0,
                1,
                Some(
                    StructuralTraceAllocationFormula::new(
                        ResourceId(7),
                        "gpu_7".to_string(),
                        Some(LaneId(3)),
                        vec![RouteLinkId(11), RouteLinkId(12)],
                        2,
                        1,
                    )
                    .unwrap(),
                ),
            )
            .unwrap(),
            StructuralTraceLaneFormula::new(
                1,
                2,
                Some(
                    StructuralTraceAllocationFormula::new(
                        ResourceId(8),
                        "route_8".to_string(),
                        Some(LaneId(4)),
                        vec![RouteLinkId(13)],
                        3,
                        1,
                    )
                    .unwrap(),
                ),
            )
            .unwrap(),
        ]
    } else {
        vec![
            StructuralTraceLaneFormula::new(0, 0, None).unwrap(),
            StructuralTraceLaneFormula::new(0, 0, None).unwrap(),
        ]
    };
    StructuralTraceRange::new(
        row_count,
        prefix,
        vec![Tick::new(10).unwrap(), Tick::new(10).unwrap()],
        DurationTick::new(10).unwrap(),
        2,
        instances,
        sequences,
        None,
        JobId(1),
        3,
        lanes,
        Tick::ZERO,
        "kernel".to_string(),
        "CPU_PRE".to_string(),
        "CPU_PRE".to_string(),
        None,
        None,
    )
    .unwrap()
}

fn batch_structural_range(row_count: u64, prefetched_batches: u64) -> StructuralTraceRange {
    let mut first = TraceRecord::new(
        AllocationId(1),
        InstanceId(1),
        JobId(1),
        ResourceId(7),
        "DQC_BATCH",
        SequenceId(100),
        Tick::ZERO,
        Tick::ZERO,
        Tick::new(10).unwrap(),
        2,
    )
    .unwrap();
    first.source = "batch".to_string();
    first.stage_signature = "batch:DQC_BATCH".to_string();
    first.resource_label = "controller_7".to_string();
    first = first.with_batch("DQC_BATCH");
    StructuralTraceRange::new_batch(
        row_count,
        vec![first],
        Tick::new(10).unwrap(),
        DurationTick::new(10).unwrap(),
        prefetched_batches,
        2,
        2,
        InstanceRange::new(InstanceId(1), row_count.checked_mul(2).unwrap()).unwrap(),
        SequenceRange::new(SequenceId(101), row_count - 1).unwrap(),
        JobId(1),
        5,
        4,
        StructuralTraceAllocationFormula::new(
            ResourceId(7),
            "controller_7".to_string(),
            None,
            Vec::new(),
            2,
            1,
        )
        .unwrap(),
    )
    .unwrap()
}

fn structural_delta(public_sequences: bool) -> AccountingDelta {
    AccountingDelta::from_complete_trace_span(
        structural_span(public_sequences),
        DurationTick::new(30).unwrap(),
    )
    .unwrap()
}

fn record(index: u64) -> TraceRecord {
    TraceRecord::new(
        AllocationId(index + 1),
        InstanceId(index + 1),
        JobId(1),
        ResourceId(1),
        "CPU_PRE",
        SequenceId(index),
        Tick::new(i128::from(index) * 30).unwrap(),
        Tick::new(i128::from(index) * 30 + 10).unwrap(),
        Tick::new(i128::from(index) * 30 + 20).unwrap(),
        1,
    )
    .unwrap()
}

#[test]
fn non_public_structural_ranges_preserve_zero_scalar_wait_semantics() {
    let span = structural_span(false);
    for index in 0..span.row_count() {
        let record = span.record_at(index).unwrap();
        assert_eq!(record.enqueued_at, record.started_at);
        assert_eq!(record.wait_ticks().unwrap(), 0);
        assert_eq!(record.queue_area_ticks, 0);
    }
    let projection = span.projection().unwrap();
    assert_eq!(projection.stage_wait["CPU_PRE"], 0);
    assert_eq!(projection.queue_area[&ResourceId(0)], 0);
}

#[test]
fn compact_authority_is_retained_and_public_in_non_materializing_modes() {
    for mode in [TraceMode::Memory, TraceMode::Sampled, TraceMode::Digest] {
        let mut sink = BufferedTraceSink::new(TraceConfig::new(mode));
        sink.record_delta(&structural_delta(true)).unwrap();

        let metadata = sink.metadata();
        assert_eq!(metadata.row_count, 6);
        assert!(!metadata.digest_complete);
        assert_eq!(metadata.ordered_fnv1a64, None);
        assert_eq!(metadata.order_insensitive_fnv1a64, None);
        assert_eq!(metadata.compact_ranges.len(), 1);
        assert_eq!(metadata.compact_ranges[0].commit_start(), 0);
        assert_eq!(metadata.compact_ranges[0].row_count(), 6);
        assert_eq!(
            metadata.compact_ranges[0].record_at(5).unwrap().instance,
            InstanceId(6),
        );
        let public = metadata.compact_ranges[0].metadata_value().unwrap();
        assert_eq!(public["schema"], "hybridqc.reservation_trace_range.v1");
        assert_eq!(public["commit_start"], 0);
        assert_eq!(public["row_count"], 6);
        assert_eq!(public["prefix"].as_array().unwrap().len(), 2);
        assert_eq!(public["periodic"]["row_count"], 4);
    }
}

#[test]
fn compact_metadata_carries_complete_versioned_digest_authority() {
    let mut sink = BufferedTraceSink::new(TraceConfig::new(TraceMode::Digest));
    sink.record_delta(&structural_delta(true)).unwrap();

    let metadata = sink.metadata();
    assert!(!metadata.digest_complete);
    assert_eq!(metadata.ordered_fnv1a64, None);
    assert_eq!(metadata.order_insensitive_fnv1a64, None);

    let public = metadata.compact_ranges[0].metadata_value().unwrap();
    assert_eq!(
        public["digest"]["schema"],
        "hybridqc.reservation_trace_digest.v1"
    );
    assert_eq!(public["digest"]["algorithm"], "field_moments_mod2_128_v1");
    assert_eq!(
        public["digest"]["row_schema"],
        "hybridqc.reservation_trace_authority.v1"
    );
    assert_eq!(public["digest"]["complete"], true);
    assert_eq!(public["digest"]["row_count"], 6);
    assert_eq!(
        public["digest"]["legacy_expanded_json_fnv1a64"]["complete"],
        false
    );
    assert_eq!(
        public["digest"]["legacy_expanded_json_fnv1a64"]["status"],
        "legacy_algorithm_not_composable"
    );
    assert_eq!(public["aggregate"]["totals"]["count"], 6);
    assert_eq!(public["digest"]["ordered"].as_str().unwrap().len(), 32);
    assert_eq!(
        public["digest"]["order_insensitive"]
            .as_str()
            .unwrap()
            .len(),
        32
    );
}

fn scalar_authority_digest(range: &StructuralTraceRange, commit_start: u64) -> TraceRangeDigest {
    let mut digest = TraceRangeDigest::default();
    for index in 0..range.row_count() {
        let commit = commit_start.checked_add(index).unwrap();
        digest = digest
            .checked_append(TraceRangeDigest::from_record(
                &range.record_at(index).unwrap(),
                commit,
            ))
            .unwrap();
    }
    digest
}

#[test]
fn compact_digest_matches_bounded_scalar_expansion() {
    for row_count in [3, 4, 5, 6, 7, 8, 9, 10, 17, 32, 63] {
        for public_sequences in [false, true] {
            for allocated in [false, true] {
                let range = structural_range(row_count, public_sequences, allocated);
                let compact = range.authority_digest(41).unwrap();
                let scalar = scalar_authority_digest(&range, 41);

                assert_eq!(
                    compact, scalar,
                    "rows={row_count} public={public_sequences} allocated={allocated}"
                );
                let public = CompactTraceRange::structural(41, range)
                    .metadata_value()
                    .unwrap();
                assert_eq!(public["digest"], compact.metadata_value());
            }
        }
    }
}

#[test]
fn compact_batch_digest_matches_every_prefetch_timing_region() {
    for row_count in [3, 4, 9, 17, 32] {
        for prefetched_batches in [0, 1, 2, 3, row_count - 1] {
            if prefetched_batches >= row_count {
                continue;
            }
            let range = batch_structural_range(row_count, prefetched_batches);
            let (compact, scalar_rows_visited) = range.authority_digest_with_work(41).unwrap();
            assert_eq!(
                compact,
                scalar_authority_digest(&range, 41),
                "rows={row_count} prefetch={prefetched_batches}"
            );
            assert!(scalar_rows_visited <= 5);
        }
    }
}

#[test]
fn billion_row_digest_work_and_metadata_are_cardinality_independent() {
    let range = structural_range(1_000_000_000, true, true);
    let (digest, scalar_rows_visited) = range.authority_digest_with_work(9).unwrap();

    assert_eq!(digest.row_count, 1_000_000_000);
    assert!(
        scalar_rows_visited <= 8,
        "digest visited {scalar_rows_visited} scalar rows"
    );
    let metadata = CompactTraceRange::structural(9, range)
        .metadata_value()
        .unwrap();
    assert_eq!(metadata["digest"], digest.metadata_value());
    assert!(
        serde_json::to_vec(&metadata).unwrap().len() < 8_192,
        "compact metadata grew with logical row cardinality"
    );
}

#[test]
fn compact_digest_metadata_reverts_and_reapplies_exactly() {
    let delta = structural_delta(true);
    let mut sink = BufferedTraceSink::new(TraceConfig::new(TraceMode::Digest));
    let before = sink.metadata();

    sink.record_delta(&delta).unwrap();
    let applied = sink.metadata();
    let applied_public = applied.compact_ranges[0].metadata_value().unwrap();
    sink.revert_delta(&delta).unwrap();
    assert_eq!(sink.metadata(), before);

    sink.record_delta(&delta).unwrap();
    let reapplied = sink.metadata();
    assert_eq!(reapplied, applied);
    assert_eq!(
        reapplied.compact_ranges[0].metadata_value().unwrap(),
        applied_public
    );
}

#[test]
fn trace_staging_capacity_rejects_overflow() {
    assert!(trace_staging_capacity(usize::MAX).is_err());
    assert_eq!(trace_staging_capacity(7).unwrap(), 8);
}

fn streaming_sink(name: &str) -> (PathBuf, BufferedTraceSink) {
    let dir = std::env::temp_dir().join(format!(
        "hybridqc_accounting_repair_{}_{}_{}",
        std::process::id(),
        std::thread::current().name().unwrap_or("test"),
        name,
    ));
    let _ = fs::remove_dir_all(&dir);
    let sink = BufferedTraceSink::new(
        TraceConfig::new(TraceMode::Streaming)
            .with_stream_dir(dir.clone())
            .with_stream_shard_rows(1),
    );
    (dir, sink)
}

fn record_two(sink: &mut BufferedTraceSink) {
    sink.record(record(0)).unwrap();
    sink.record(record(1)).unwrap();
}

fn assert_consistent_two_row_stream(dir: &std::path::Path, sink: &BufferedTraceSink) {
    let mut commit_indices = Vec::new();
    for shard in 0..2 {
        let path = dir.join(format!("reservation_trace_{shard:06}.jsonl"));
        let contents = fs::read_to_string(path).unwrap();
        let lines = contents.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 1);
        let row: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        commit_indices.push(row["commit_idx"].as_u64().unwrap());
    }
    assert_eq!(commit_indices, vec![0, 1]);
    assert_eq!(
        commit_indices
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .len(),
        2
    );
    let manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(dir.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["rows"], 2);
    assert_eq!(manifest["shards"], 2);
    assert_eq!(sink.metadata().streamed_rows, 2);
    assert_eq!(sink.metadata().stream_shards, 2);
    assert!(sink.retained_records().is_empty());
    assert!(fs::read_dir(dir).unwrap().all(|entry| !entry
        .unwrap()
        .file_name()
        .to_string_lossy()
        .contains(".tmp")));
}

#[test]
fn late_shard_publication_failure_retries_without_duplicate_rows_or_indices() {
    let (dir, mut sink) = streaming_sink("late_shard");
    record_two(&mut sink);
    sink.test_fail_next_flush_at(TraceFlushFailure::PublishShard(1));

    assert!(sink.flush_committed().is_err());
    assert_eq!(sink.metadata().streamed_rows, 0);
    assert_eq!(sink.metadata().stream_shards, 0);
    assert_eq!(sink.retained_records().len(), 2);
    assert!(dir.join("reservation_trace_000000.jsonl").is_file());

    sink.flush_committed().unwrap();
    assert_consistent_two_row_stream(&dir, &sink);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn manifest_publication_failure_reuses_partial_shards_idempotently() {
    let (dir, mut sink) = streaming_sink("manifest");
    record_two(&mut sink);
    sink.test_fail_next_flush_at(TraceFlushFailure::PublishManifest);

    assert!(sink.flush_committed().is_err());
    assert_eq!(sink.metadata().streamed_rows, 0);
    assert_eq!(sink.metadata().stream_shards, 0);
    assert_eq!(sink.retained_records().len(), 2);
    assert!(dir.join("reservation_trace_000000.jsonl").is_file());
    assert!(dir.join("reservation_trace_000001.jsonl").is_file());
    assert!(!dir.join("manifest.json").is_file());

    sink.flush_committed().unwrap();
    assert_consistent_two_row_stream(&dir, &sink);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn partial_temporary_shard_failure_is_cleaned_and_retry_is_exact() {
    let (dir, mut sink) = streaming_sink("partial_temp");
    record_two(&mut sink);
    sink.test_fail_next_flush_at(TraceFlushFailure::PartialShard(0));

    assert!(sink.flush_committed().is_err());
    assert_eq!(sink.metadata().streamed_rows, 0);
    assert_eq!(sink.retained_records().len(), 2);
    if dir.exists() {
        assert!(fs::read_dir(&dir).unwrap().all(|entry| {
            let name = entry.unwrap().file_name();
            !name.to_string_lossy().contains(".tmp")
        }));
    }

    sink.flush_committed().unwrap();
    assert_consistent_two_row_stream(&dir, &sink);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn stale_stream_directory_is_reconciled_without_overwriting_committed_history() {
    let (dir, mut sink) = streaming_sink("stale_directory");
    fs::create_dir_all(&dir).unwrap();
    let committed = dir.join("reservation_trace_000000.jsonl");
    fs::write(&committed, b"committed\n").unwrap();
    fs::write(
        dir.join("manifest.json"),
        serde_json::to_vec(&serde_json::json!({
            "schema": "hybridqc.reservation_trace_stream.v1",
            "mode": "streaming",
            "rows": 7,
            "shards": 1,
            "shard_rows_target": 1,
        }))
        .unwrap(),
    )
    .unwrap();
    sink.record(record(0)).unwrap();

    assert!(sink.flush_committed().is_err());
    assert_eq!(fs::read(&committed).unwrap(), b"committed\n");
    assert_eq!(sink.metadata().streamed_rows, 0);
    assert_eq!(sink.retained_records().len(), 1);

    fs::remove_file(dir.join("manifest.json")).unwrap();
    fs::write(dir.join("reservation_trace_000004.jsonl"), b"orphan\n").unwrap();
    sink.flush_committed().unwrap();
    assert!(!dir.join("reservation_trace_000004.jsonl").exists());
    fs::remove_dir_all(dir).unwrap();
}
