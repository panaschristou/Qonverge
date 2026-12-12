#[cfg(test)]
use super::TraceFlushFailure;
use super::{
    fs, trace_io, BufWriter, BufferedTraceSink, EngineV2Error, File, Path, PathBuf, TraceRecord,
    Write,
};

impl BufferedTraceSink {
    pub(super) fn stream_dir(&self) -> PathBuf {
        self.config.stream_dir.clone().unwrap_or_else(|| {
            std::env::temp_dir().join(format!("hybridqc_reservation_trace_{}", std::process::id()))
        })
    }

    pub(super) fn write_stream(&mut self) -> Result<(), EngineV2Error> {
        if self.retained.is_empty() {
            return Ok(());
        }
        let dir = self.stream_dir();
        fs::create_dir_all(&dir).map_err(trace_io)?;
        self.reconcile_stream_dir(&dir)?;
        let retained_rows = self.retained.iter().try_fold(0_u64, |total, retained| {
            total
                .checked_add(retained.span.row_count())
                .ok_or(EngineV2Error::IdentityOverflow("trace row"))
        })?;
        let shard_rows = u64::try_from(self.config.stream_shard_rows)
            .map_err(|_| EngineV2Error::IdentityOverflow("trace shard rows"))?;
        let shard_count_u64 = retained_rows.div_ceil(shard_rows);
        let shard_count = usize::try_from(shard_count_u64)
            .map_err(|_| EngineV2Error::IdentityOverflow("trace shard"))?;
        let final_rows = self
            .streamed_rows
            .checked_add(retained_rows)
            .ok_or(EngineV2Error::IdentityOverflow("trace row"))?;
        let final_shards = self
            .stream_shards
            .checked_add(shard_count_u64)
            .ok_or(EngineV2Error::IdentityOverflow("trace shard"))?;
        let mut staged = Vec::new();
        staged
            .try_reserve_exact(trace_staging_capacity(shard_count)?)
            .map_err(trace_io)?;
        for relative_shard in 0..shard_count {
            let relative_shard_u64 = u64::try_from(relative_shard)
                .map_err(|_| EngineV2Error::IdentityOverflow("trace shard"))?;
            let start = relative_shard_u64
                .checked_mul(shard_rows)
                .ok_or(EngineV2Error::IdentityOverflow("trace row"))?;
            let end = start
                .checked_add(shard_rows)
                .map(|end| end.min(retained_rows))
                .ok_or(EngineV2Error::IdentityOverflow("trace row"))?;
            let mut bytes = Vec::new();
            let mut span_start = 0_u64;
            for retained in &self.retained {
                let span = &retained.span;
                let span_end = span_start
                    .checked_add(span.row_count())
                    .ok_or(EngineV2Error::IdentityOverflow("trace row"))?;
                let overlap_start = start.max(span_start);
                let overlap_end = end.min(span_end);
                if overlap_start < overlap_end {
                    for global_index in overlap_start..overlap_end {
                        let record = span.record_at(global_index - span_start)?;
                        let row = record.to_native_row(
                            self.streamed_rows
                                .checked_add(global_index)
                                .ok_or(EngineV2Error::IdentityOverflow("trace row"))?,
                        )?;
                        serde_json::to_writer(&mut bytes, &row)
                            .map_err(|error| trace_io(error.to_string()))?;
                        bytes.push(b'\n');
                    }
                }
                span_start = span_end;
                if span_start >= end {
                    break;
                }
            }
            let shard_index = self
                .stream_shards
                .checked_add(
                    u64::try_from(relative_shard)
                        .map_err(|_| EngineV2Error::IdentityOverflow("trace shard"))?,
                )
                .ok_or(EngineV2Error::IdentityOverflow("trace shard"))?;
            let final_path = dir.join(format!("reservation_trace_{shard_index:06}.jsonl"));
            if let Err(error) = self.stage_file(&final_path, &bytes, relative_shard) {
                cleanup_staged(&staged);
                return Err(error);
            }
            staged.push(final_path);
        }
        let manifest = serde_json::json!({
            "schema": "hybridqc.reservation_trace_stream.v1",
            "mode": self.config.mode.as_str(),
            "rows": final_rows,
            "shards": final_shards,
            "shard_rows_target": self.config.stream_shard_rows,
        });
        let manifest_path = dir.join("manifest.json");
        let manifest_bytes =
            serde_json::to_vec_pretty(&manifest).map_err(|error| trace_io(error.to_string()))?;
        if let Err(error) = self.stage_file(&manifest_path, &manifest_bytes, usize::MAX) {
            cleanup_staged(&staged);
            return Err(error);
        }
        staged.push(manifest_path.clone());

        for (relative_shard, final_path) in staged[..shard_count].iter().enumerate() {
            self.publish_file(final_path, Some(relative_shard))?;
        }
        self.publish_file(&manifest_path, None)?;
        cleanup_staged(&staged);
        self.streamed_rows = final_rows;
        self.stream_shards = final_shards;
        self.retained.clear();
        self.retained_records.clear();
        self.retained_records_view.take();
        Ok(())
    }

    fn reconcile_stream_dir(&self, dir: &Path) -> Result<(), EngineV2Error> {
        let manifest_path = dir.join("manifest.json");
        let committed_shards = if manifest_path.exists() {
            let manifest: serde_json::Value =
                serde_json::from_slice(&fs::read(&manifest_path).map_err(trace_io)?)
                    .map_err(|error| trace_io(error.to_string()))?;
            let rows = manifest.get("rows").and_then(serde_json::Value::as_u64);
            let shards = manifest.get("shards").and_then(serde_json::Value::as_u64);
            if rows != Some(self.streamed_rows) || shards != Some(self.stream_shards) {
                return Err(trace_io(
                    "stream manifest does not match this sink's committed counters",
                ));
            }
            self.stream_shards
        } else {
            if self.streamed_rows != 0 || self.stream_shards != 0 {
                return Err(trace_io(
                    "stream manifest is absent for nonzero committed counters",
                ));
            }
            0
        };

        for entry in fs::read_dir(dir).map_err(trace_io)? {
            let entry = entry.map_err(trace_io)?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let is_temporary = (name.starts_with(".reservation_trace_")
                || name == ".manifest.json.tmp")
                && name.ends_with(".tmp");
            if is_temporary {
                fs::remove_file(entry.path()).map_err(trace_io)?;
                continue;
            }
            let Some(index) = stream_shard_index(&name) else {
                continue;
            };
            if index >= committed_shards {
                fs::remove_file(entry.path()).map_err(trace_io)?;
            }
        }
        Ok(())
    }

    fn stage_file(
        &mut self,
        final_path: &Path,
        bytes: &[u8],
        relative_shard: usize,
    ) -> Result<(), EngineV2Error> {
        #[cfg(not(test))]
        let _ = relative_shard;
        let temporary = temporary_path(final_path)?;
        let file = File::create(&temporary).map_err(trace_io)?;
        let mut writer = BufWriter::new(file);
        #[cfg(test)]
        if self.flush_failure == Some(TraceFlushFailure::PartialShard(relative_shard)) {
            self.flush_failure = None;
            writer
                .write_all(&bytes[..bytes.len() / 2])
                .map_err(trace_io)?;
            writer.flush().map_err(trace_io)?;
            drop(writer);
            let _ = fs::remove_file(&temporary);
            return Err(trace_io("injected partial shard failure"));
        }
        writer.write_all(bytes).map_err(trace_io)?;
        writer.flush().map_err(trace_io)?;
        Ok(())
    }

    fn publish_file(
        &mut self,
        final_path: &Path,
        relative_shard: Option<usize>,
    ) -> Result<(), EngineV2Error> {
        #[cfg(not(test))]
        let _ = relative_shard;
        #[cfg(test)]
        {
            let failure = relative_shard.map_or(
                TraceFlushFailure::PublishManifest,
                TraceFlushFailure::PublishShard,
            );
            if self.flush_failure == Some(failure) {
                self.flush_failure = None;
                return Err(trace_io("injected trace publication failure"));
            }
        }
        fs::rename(temporary_path(final_path)?, final_path).map_err(trace_io)
    }
}

fn temporary_path(final_path: &Path) -> Result<PathBuf, EngineV2Error> {
    let name = final_path
        .file_name()
        .ok_or_else(|| trace_io("trace path has no file name"))?
        .to_string_lossy();
    Ok(final_path.with_file_name(format!(".{name}.tmp")))
}

fn stream_shard_index(name: &str) -> Option<u64> {
    name.strip_prefix("reservation_trace_")?
        .strip_suffix(".jsonl")?
        .parse()
        .ok()
}

pub(super) fn trace_staging_capacity(shard_count: usize) -> Result<usize, EngineV2Error> {
    shard_count
        .checked_add(1)
        .ok_or(EngineV2Error::IdentityOverflow("trace shard"))
}

pub(super) fn trace_record_authority_value(record: &TraceRecord, commit: u64) -> serde_json::Value {
    serde_json::json!({
        "commit_idx": commit,
        "source": record.source,
        "stage_signature": record.stage_signature,
        "allocation": record.allocation.0,
        "instance": record.instance.0,
        "job_id": record.job.0,
        "task_index": record.task_index,
        "resource": record.resource.0,
        "resource_label": record.resource_label,
        "stage": record.stage,
        "batch": record.batch,
        "sequence": record.sequence.0,
        "enqueued_at_tick": record.enqueued_at.raw().to_string(),
        "started_at_tick": record.started_at.raw().to_string(),
        "completed_at_tick": record.completed_at.raw().to_string(),
        "lane": record.lane.map(|lane| lane.0),
        "route_path": record.route_path.iter().map(|link| link.0).collect::<Vec<_>>(),
        "capacity_units": record.capacity_units.to_string(),
        "capacity_scale": record.capacity_scale.to_string(),
        "queue_area_ticks": record.queue_area_ticks.to_string(),
    })
}

fn cleanup_staged(final_paths: &[PathBuf]) {
    for final_path in final_paths {
        if let Ok(temporary) = temporary_path(final_path) {
            let _ = fs::remove_file(temporary);
        }
    }
}
