use super::{
    enforce_expansion_limit, materialize_trace_map, sealed, trace_invariant, validate_index_range,
    validate_time_range, AccountingDelta, BufferedTraceSink, CompactTraceRange, EngineV2Error,
    Range, ReceiptTraceSpan, Tick, TraceAggregate, TraceAggregation, TraceConflict,
    TraceConflictQuery, TraceDigest, TraceMetadata, TraceMode, TraceRecord, TraceSink,
};

impl BufferedTraceSink {
    fn require_exact_retained_authority(&self) -> Result<(), EngineV2Error> {
        if !matches!(self.config.mode, TraceMode::Memory | TraceMode::Streaming)
            || (self.config.mode == TraceMode::Streaming && self.streamed_rows != 0)
        {
            return Err(EngineV2Error::ModelValidation(
                "exact trace query requires retained in-memory authority".to_string(),
            ));
        }
        Ok(())
    }
}

impl sealed::Sealed for BufferedTraceSink {}

impl TraceSink for BufferedTraceSink {
    fn record(&mut self, record: TraceRecord) -> Result<(), EngineV2Error> {
        let delta = AccountingDelta::from_completed_record(record)?;
        let plan = self.plan_delta(&delta, true)?;
        self.commit_plan(plan);
        Ok(())
    }

    fn record_delta(&mut self, delta: &AccountingDelta) -> Result<(), EngineV2Error> {
        let plan = self.plan_delta(delta, true)?;
        self.commit_plan(plan);
        Ok(())
    }

    fn revert_delta(&mut self, delta: &AccountingDelta) -> Result<(), EngineV2Error> {
        let plan = self.plan_delta(delta, false)?;
        self.commit_plan(plan);
        Ok(())
    }

    fn expand_range(&self, range: Range<Tick>) -> Result<Vec<TraceRecord>, EngineV2Error> {
        if range.end < range.start {
            return Err(EngineV2Error::TimeRegression {
                current: range.start.raw(),
                requested: range.end.raw(),
            });
        }
        if range.start == range.end {
            #[cfg(test)]
            self.last_expansion_peak.set(0);
            return Ok(Vec::new());
        }
        self.require_exact_retained_authority()?;
        let mut matching = Vec::new();
        #[cfg(test)]
        self.last_expansion_peak.set(0);
        for retained in &self.retained {
            retained
                .span
                .append_overlapping(&range, self.config.expansion_limit, &mut matching)?;
            #[cfg(test)]
            self.last_expansion_peak
                .set(self.last_expansion_peak.get().max(matching.len()));
        }
        Ok(matching)
    }

    fn expand_index_range(&self, range: Range<u64>) -> Result<Vec<TraceRecord>, EngineV2Error> {
        self.require_exact_retained_authority()?;
        validate_index_range(&range, self.accumulator.scalars.row_count)?;
        let row_count = range.end - range.start;
        enforce_expansion_limit(row_count, self.config.expansion_limit)?;
        let capacity = usize::try_from(row_count)
            .map_err(|_| EngineV2Error::IdentityOverflow("trace expansion"))?;
        let mut records = Vec::with_capacity(capacity);
        let mut next = range.start;
        for retained in &self.retained {
            let span_end = retained
                .commit_start
                .checked_add(retained.span.row_count())
                .ok_or(EngineV2Error::IdentityOverflow("trace commit index"))?;
            let overlap_start = next.max(retained.commit_start);
            let overlap_end = range.end.min(span_end);
            if overlap_start >= overlap_end {
                continue;
            }
            if overlap_start != next {
                return Err(trace_invariant(
                    "retained trace authority has an index-range gap",
                ));
            }
            for commit in overlap_start..overlap_end {
                records.push(retained.span.record_at(commit - retained.commit_start)?);
            }
            next = overlap_end;
            if next == range.end {
                break;
            }
        }
        if next != range.end {
            return Err(trace_invariant(
                "retained trace authority does not cover the requested index range",
            ));
        }
        Ok(records)
    }

    fn first_conflict(
        &self,
        query: &TraceConflictQuery,
    ) -> Result<Option<TraceConflict>, EngineV2Error> {
        self.require_exact_retained_authority()?;
        validate_time_range(&query.interval)?;
        let mut first: Option<TraceConflict> = None;
        for retained in &self.retained {
            let Some(conflict) = retained.span.first_conflict(retained.commit_start, query)? else {
                continue;
            };
            let replace = first.as_ref().is_none_or(|current| {
                (
                    conflict.record.started_at,
                    conflict.record.completed_at,
                    conflict.commit_index,
                ) < (
                    current.record.started_at,
                    current.record.completed_at,
                    current.commit_index,
                )
            });
            if replace {
                first = Some(conflict);
            }
        }
        Ok(first)
    }

    fn aggregation(&self) -> TraceAggregation {
        let scalars = self.accumulator.scalars;
        TraceAggregation {
            totals: TraceAggregate {
                count: scalars.row_count,
                service_ticks: scalars.service_ticks,
                wait_ticks: scalars.wait_ticks,
                busy_capacity_ticks: scalars.busy_capacity_ticks,
                queue_area_ticks: scalars.queue_area_ticks,
            },
            by_resource: materialize_trace_map(&self.accumulator.by_resource),
            by_stage: materialize_trace_map(&self.accumulator.by_stage),
            by_source: materialize_trace_map(&self.accumulator.by_source),
        }
    }

    fn authority_digest(&self) -> TraceDigest {
        self.accumulator.scalars.authority_digest
    }

    fn metadata(&self) -> TraceMetadata {
        let scalars = self.accumulator.scalars;
        TraceMetadata {
            mode: self.config.mode,
            row_count: scalars.row_count,
            authority_digest: scalars.authority_digest,
            ordered_fnv1a64: scalars
                .digest_complete
                .then(|| format!("{:016x}", scalars.ordered_hash)),
            order_insensitive_fnv1a64: scalars
                .digest_complete
                .then(|| format!("{:016x}", scalars.unordered_hash)),
            digest_complete: scalars.digest_complete,
            compact_ranges: self
                .retained
                .iter()
                .filter_map(|retained| match &retained.span {
                    ReceiptTraceSpan::Structural(range) => Some(CompactTraceRange::structural(
                        retained.commit_start,
                        (**range).clone(),
                    )),
                    ReceiptTraceSpan::Record(_) => None,
                })
                .collect(),
            min_start_tick: scalars.min_start,
            max_done_tick: scalars.max_done,
            service_ticks: scalars.service_ticks,
            wait_ticks: scalars.wait_ticks,
            busy_capacity_ticks: scalars.busy_capacity_ticks,
            queue_area_ticks: scalars.queue_area_ticks,
            trace_coverage: scalars.trace_coverage,
            first_rows: self
                .first_rows
                .iter()
                .map(|record| (**record).clone())
                .collect(),
            last_rows: self
                .last_rows
                .iter()
                .map(|record| (**record).clone())
                .collect(),
            sample_rows: self.config.sample_rows,
            by_resource: materialize_trace_map(&self.accumulator.by_resource),
            by_stage: materialize_trace_map(&self.accumulator.by_stage),
            by_source: materialize_trace_map(&self.accumulator.by_source),
            qec_start: materialize_trace_map(&self.accumulator.qec_start),
            qec_final_apply: materialize_trace_map(&self.accumulator.qec_final_apply),
            streamed_rows: self.streamed_rows,
            stream_shards: self.stream_shards,
            stream_dir: (self.config.mode == TraceMode::Streaming).then(|| self.stream_dir()),
            stream_shard_rows: self.config.stream_shard_rows,
        }
    }

    fn retained_records(&self) -> &[TraceRecord] {
        self.retained_records_view
            .get_or_init(|| {
                self.retained_records
                    .iter()
                    .map(|record| (**record).clone())
                    .collect()
            })
            .as_slice()
    }

    fn flush_committed(&mut self) -> Result<(), EngineV2Error> {
        if self.config.mode == TraceMode::Streaming {
            self.write_stream()?;
        }
        self.seal_committed_history();
        Ok(())
    }
}
