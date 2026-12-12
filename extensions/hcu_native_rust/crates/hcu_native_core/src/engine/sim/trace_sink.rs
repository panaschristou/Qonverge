use super::*;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ReservationTraceMode {
    Off,
    Memory,
    Streaming,
    Sampled,
    Digest,
}

#[derive(Clone, Debug, Default)]
pub(super) struct ReservationTraceAggregate {
    count: usize,
    service_s: f64,
    wait_s: f64,
    busy_s: f64,
    queue_area_s: f64,
}

impl ReservationTraceAggregate {
    fn record(&mut self, row: &NativeReservationTraceRow) {
        let duration_s = row.duration_s.max(0.0);
        self.count = self.count.saturating_add(1);
        self.service_s += duration_s;
        self.wait_s += row.wait_s.max(0.0);
        self.busy_s += duration_s * row.demand.max(0.0);
        self.queue_area_s += row.queue_area_s.max(0.0);
    }

    fn to_value(&self) -> serde_json::Value {
        serde_json::json!({
            "count": self.count,
            "service_s": self.service_s,
            "wait_s": self.wait_s,
            "busy_s": self.busy_s,
            "queue_area_s": self.queue_area_s,
        })
    }
}

impl ReservationTraceMode {
    fn from_env() -> Self {
        if let Ok(raw) = std::env::var("HYBRIDQC_RESERVATION_TRACE_MODE") {
            match raw.trim().to_ascii_lowercase().as_str() {
                "0" | "false" | "no" | "off" | "none" => return Self::Off,
                "stream" | "streaming" | "jsonl" | "disk" => return Self::Streaming,
                "sample" | "sampled" | "samples" => return Self::Sampled,
                "digest" | "hash" | "hashed" => return Self::Digest,
                "1" | "true" | "yes" | "memory" | "in_memory" => return Self::Memory,
                _ => return Self::Memory,
            }
        }
        std::env::var("HYBRIDQC_RETAIN_RESERVATION_TRACE")
            .ok()
            .map(|raw| {
                let normalized = raw.trim().to_ascii_lowercase();
                if normalized == "0" || normalized == "false" || normalized == "no" {
                    Self::Off
                } else {
                    Self::Memory
                }
            })
            .unwrap_or(Self::Memory)
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Memory => "memory",
            Self::Streaming => "streaming",
            Self::Sampled => "sampled",
            Self::Digest => "digest",
        }
    }
}

impl Engine {
    pub(super) fn reservation_trace_mode_from_env() -> ReservationTraceMode {
        ReservationTraceMode::from_env()
    }

    pub(super) fn reservation_trace_stream_dir_from_env() -> Option<PathBuf> {
        std::env::var("HYBRIDQC_RESERVATION_TRACE_DIR")
            .ok()
            .map(|raw| PathBuf::from(raw.trim()))
            .or_else(|| {
                if ReservationTraceMode::from_env() == ReservationTraceMode::Streaming {
                    Some(
                        std::env::temp_dir()
                            .join(format!("hybridqc_reservation_trace_{}", std::process::id())),
                    )
                } else {
                    None
                }
            })
    }

    pub(super) fn reservation_trace_stream_shard_rows_from_env() -> usize {
        std::env::var("HYBRIDQC_RESERVATION_TRACE_SHARD_ROWS")
            .ok()
            .and_then(|raw| raw.trim().parse::<usize>().ok())
            .filter(|rows| *rows > 0)
            .unwrap_or(1_000_000)
    }

    pub(super) fn reservation_trace_sample_rows_from_env() -> usize {
        std::env::var("HYBRIDQC_RESERVATION_TRACE_SAMPLE_ROWS")
            .ok()
            .and_then(|raw| raw.trim().parse::<usize>().ok())
            .unwrap_or(10)
    }

    pub(super) fn reservation_trace_memory_retained(&self) -> bool {
        self.reservation_trace_mode == ReservationTraceMode::Memory
    }

    pub(super) fn reservation_trace_enabled(&self) -> bool {
        self.reservation_trace_mode != ReservationTraceMode::Off
    }

    pub(super) fn reservation_trace_mode_label(&self) -> &'static str {
        self.reservation_trace_mode.as_str()
    }

    pub(super) fn next_reservation_trace_commit_idx(&mut self) -> usize {
        let commit_idx = self.reservation_trace_next_commit_idx;
        self.reservation_trace_next_commit_idx =
            self.reservation_trace_next_commit_idx.saturating_add(1);
        commit_idx
    }

    pub(super) fn record_reservation_trace_row(&mut self, row: NativeReservationTraceRow) {
        self.record_reservation_trace_digest(&row);
        match self.reservation_trace_mode {
            ReservationTraceMode::Off => {}
            ReservationTraceMode::Memory => {
                self.reservation_trace.push(row);
            }
            ReservationTraceMode::Streaming => {
                self.reservation_trace.push(row);
                if self.reservation_trace.len() >= self.reservation_trace_stream_shard_rows {
                    if let Err(err) = self.flush_reservation_trace_stream_shard() {
                        self.record_reservation_trace_stream_error(err);
                    }
                }
            }
            ReservationTraceMode::Sampled | ReservationTraceMode::Digest => {}
        }
    }

    pub(super) fn flush_reservation_trace_sink(&mut self) -> Result<(), SimError> {
        if self.reservation_trace_mode == ReservationTraceMode::Streaming {
            self.flush_reservation_trace_stream_shard()?;
            self.write_reservation_trace_stream_manifest()?;
        }
        if let Some(err) = self.reservation_trace_stream_error.take() {
            return Err(SimError::SchemaValidation(err));
        }
        Ok(())
    }

    pub(super) fn reservation_trace_hash_seed() -> u64 {
        14_695_981_039_346_656_037_u64
    }

    pub(super) fn reservation_trace_metadata(&self) -> HashMap<String, serde_json::Value> {
        let by_resource = Self::aggregate_map_to_value(&self.reservation_trace_by_resource);
        let by_stage = Self::aggregate_map_to_value(&self.reservation_trace_by_stage);
        let by_source = Self::aggregate_map_to_value(&self.reservation_trace_by_source);
        let first_rows = self
            .reservation_trace_first_rows
            .iter()
            .map(|row| serde_json::to_value(row).unwrap_or(serde_json::Value::Null))
            .collect::<Vec<_>>();
        let last_rows = self
            .reservation_trace_last_rows
            .iter()
            .map(|row| serde_json::to_value(row).unwrap_or(serde_json::Value::Null))
            .collect::<Vec<_>>();
        let mut metadata = HashMap::new();
        metadata.insert(
            "schema".to_string(),
            serde_json::Value::String("hybridqc.reservation_trace_metadata.v1".to_string()),
        );
        metadata.insert(
            "mode".to_string(),
            serde_json::Value::String(self.reservation_trace_mode_label().to_string()),
        );
        metadata.insert(
            "row_count".to_string(),
            serde_json::json!(self.reservation_trace_total_rows),
        );
        metadata.insert(
            "ordered_fnv1a64".to_string(),
            serde_json::Value::String(format!("{:016x}", self.reservation_trace_ordered_hash)),
        );
        metadata.insert(
            "order_insensitive_fnv1a64".to_string(),
            serde_json::Value::String(format!("{:016x}", self.reservation_trace_unordered_hash)),
        );
        metadata.insert(
            "time_bounds".to_string(),
            serde_json::json!({
                "min_start_s": self.reservation_trace_min_start_s,
                "max_done_s": self.reservation_trace_max_done_s,
            }),
        );
        metadata.insert(
            "totals".to_string(),
            self.reservation_trace_totals.to_value(),
        );
        metadata.insert("by_resource".to_string(), by_resource);
        metadata.insert("by_stage".to_string(), by_stage);
        metadata.insert("by_source".to_string(), by_source);
        metadata.insert(
            "sample_rows".to_string(),
            serde_json::json!({
                "target": self.reservation_trace_sample_rows,
                "first": first_rows,
                "last": last_rows,
            }),
        );
        metadata.insert(
            "diagnostic_effect_ledgers".to_string(),
            serde_json::json!({
                "qec_reservation_metric_effect_count": self.qec_reservation_metric_effects.len(),
                "qec_queue_area_metric_effect_count": self.qec_queue_area_metric_effects.len(),
                "qec_queue_area_metric_effect_total_s": self
                    .qec_queue_area_metric_effects
                    .iter()
                    .map(|effect| effect.area_s.max(0.0))
                    .sum::<f64>(),
                "qec_busy_wall_metric_effect_count": self.qec_busy_wall_metric_effects.len(),
                "qec_busy_wall_metric_effect_total_s": self
                    .qec_busy_wall_metric_effects
                    .iter()
                    .map(|effect| effect.busy_wall_s.max(0.0))
                    .sum::<f64>(),
                "retention": if self.reservation_trace_memory_retained() {
                    "memory"
                } else {
                    "aggregate_only"
                },
            }),
        );
        if self.reservation_trace_mode == ReservationTraceMode::Streaming {
            metadata.insert(
                "streaming".to_string(),
                serde_json::json!({
                    "dir": self.reservation_trace_stream_dir.as_ref().map(|path| path.display().to_string()),
                    "shards": self.reservation_trace_stream_shard_idx,
                    "shard_rows_target": self.reservation_trace_stream_shard_rows,
                }),
            );
        }
        metadata
    }

    fn record_reservation_trace_stream_error(&mut self, err: SimError) {
        if self.reservation_trace_stream_error.is_none() {
            self.reservation_trace_stream_error = Some(err.to_string());
        }
    }

    fn record_reservation_trace_digest(&mut self, row: &NativeReservationTraceRow) {
        self.reservation_trace_total_rows = self.reservation_trace_total_rows.saturating_add(1);
        let row_hash = self.reservation_trace_row_hash(row);
        self.reservation_trace_ordered_hash =
            Self::fnv1a64_update_u64(self.reservation_trace_ordered_hash, row_hash);
        self.reservation_trace_unordered_hash =
            self.reservation_trace_unordered_hash.wrapping_add(row_hash);
        self.reservation_trace_min_start_s = Some(
            self.reservation_trace_min_start_s
                .map(|current| current.min(row.start_s))
                .unwrap_or(row.start_s),
        );
        self.reservation_trace_max_done_s = Some(
            self.reservation_trace_max_done_s
                .map(|current| current.max(row.done_s))
                .unwrap_or(row.done_s),
        );
        self.reservation_trace_totals.record(row);
        self.reservation_trace_by_resource
            .entry(row.resource.clone())
            .or_default()
            .record(row);
        self.reservation_trace_by_stage
            .entry(row.stage.clone())
            .or_default()
            .record(row);
        self.reservation_trace_by_source
            .entry(row.source.clone())
            .or_default()
            .record(row);
        if self.reservation_trace_sample_rows > 0 {
            if self.reservation_trace_first_rows.len() < self.reservation_trace_sample_rows {
                self.reservation_trace_first_rows.push(row.clone());
            }
            if self.reservation_trace_last_rows.len() == self.reservation_trace_sample_rows {
                self.reservation_trace_last_rows.pop_front();
            }
            self.reservation_trace_last_rows.push_back(row.clone());
        }
    }

    fn reservation_trace_row_hash(&self, row: &NativeReservationTraceRow) -> u64 {
        let mut hash = Self::reservation_trace_hash_seed();
        if let Ok(bytes) = serde_json::to_vec(row) {
            hash = Self::fnv1a64_update_bytes(hash, &bytes);
        }
        hash
    }

    fn fnv1a64_update_u64(hash: u64, value: u64) -> u64 {
        Self::fnv1a64_update_bytes(hash, &value.to_le_bytes())
    }

    fn fnv1a64_update_bytes(mut hash: u64, bytes: &[u8]) -> u64 {
        for byte in bytes {
            hash ^= *byte as u64;
            hash = hash.wrapping_mul(1_099_511_628_211);
        }
        hash
    }

    fn aggregate_map_to_value(
        map: &HashMap<String, ReservationTraceAggregate>,
    ) -> serde_json::Value {
        let mut object = serde_json::Map::new();
        let mut keys = map.keys().collect::<Vec<_>>();
        keys.sort();
        for key in keys {
            if let Some(value) = map.get(key) {
                object.insert(key.clone(), value.to_value());
            }
        }
        serde_json::Value::Object(object)
    }

    fn reservation_trace_stream_dir(&self) -> Result<&Path, SimError> {
        self.reservation_trace_stream_dir.as_deref().ok_or_else(|| {
            SimError::SchemaValidation(
                "streaming reservation trace mode requires a trace directory".to_string(),
            )
        })
    }

    fn flush_reservation_trace_stream_shard(&mut self) -> Result<(), SimError> {
        if self.reservation_trace.is_empty() {
            return Ok(());
        }
        let dir = self.reservation_trace_stream_dir()?.to_path_buf();
        fs::create_dir_all(&dir).map_err(|err| {
            SimError::SchemaValidation(format!(
                "failed to create reservation trace directory {}: {err}",
                dir.display()
            ))
        })?;
        let shard_idx = self.reservation_trace_stream_shard_idx;
        let path = dir.join(format!("reservation_trace_{shard_idx:06}.jsonl"));
        let file = File::create(&path).map_err(|err| {
            SimError::SchemaValidation(format!(
                "failed to create reservation trace shard {}: {err}",
                path.display()
            ))
        })?;
        let mut writer = BufWriter::new(file);
        for row in &self.reservation_trace {
            serde_json::to_writer(&mut writer, row).map_err(|err| {
                SimError::SchemaValidation(format!(
                    "failed to serialize reservation trace row to {}: {err}",
                    path.display()
                ))
            })?;
            writer.write_all(b"\n").map_err(|err| {
                SimError::SchemaValidation(format!(
                    "failed to write reservation trace row to {}: {err}",
                    path.display()
                ))
            })?;
        }
        writer.flush().map_err(|err| {
            SimError::SchemaValidation(format!(
                "failed to flush reservation trace shard {}: {err}",
                path.display()
            ))
        })?;
        self.reservation_trace.clear();
        self.reservation_trace_stream_shard_idx =
            self.reservation_trace_stream_shard_idx.saturating_add(1);
        Ok(())
    }

    fn write_reservation_trace_stream_manifest(&self) -> Result<(), SimError> {
        let dir = self.reservation_trace_stream_dir()?;
        fs::create_dir_all(dir).map_err(|err| {
            SimError::SchemaValidation(format!(
                "failed to create reservation trace directory {}: {err}",
                dir.display()
            ))
        })?;
        let manifest = serde_json::json!({
            "schema": "hybridqc.reservation_trace_stream.v1",
            "mode": self.reservation_trace_mode_label(),
            "rows": self.reservation_trace_total_rows,
            "shards": self.reservation_trace_stream_shard_idx,
            "shard_rows_target": self.reservation_trace_stream_shard_rows,
        });
        let path = dir.join("manifest.json");
        fs::write(
            &path,
            serde_json::to_string_pretty(&manifest)
                .map_err(|err| SimError::SchemaValidation(err.to_string()))?,
        )
        .map_err(|err| {
            SimError::SchemaValidation(format!(
                "failed to write reservation trace manifest {}: {err}",
                path.display()
            ))
        })
    }
}
