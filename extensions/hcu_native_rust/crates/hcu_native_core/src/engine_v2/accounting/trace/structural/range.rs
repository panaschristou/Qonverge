use super::{
    trace_invariant, DurationTick, EngineV2Error, InstanceRange, JobId, LaneId, QueueIdentity,
    ResourceId, SequenceRange, StructuralPeriodicTraceRange, StructuralTraceAllocationFormula,
    StructuralTraceLaneFormula, StructuralTraceRange, Tick, TraceMetricProjection, TraceOrderProof,
    TraceRangeDigest, TraceRecord,
};

impl StructuralTraceRange {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        row_count: u64,
        prefix: Vec<TraceRecord>,
        completion_bases: Vec<Tick>,
        service_duration: DurationTick,
        first_descriptor_offset: u64,
        instances: InstanceRange,
        public_sequences: Option<SequenceRange>,
        retained_queue: Option<QueueIdentity>,
        job: JobId,
        allocation_frontier: u64,
        lanes: Vec<StructuralTraceLaneFormula>,
        queued_enqueued_at: Tick,
        source: String,
        stage_signature: String,
        stage: String,
        task_index: Option<u64>,
        queue_area_override: Option<i128>,
    ) -> Result<Self, EngineV2Error> {
        Self::new_with_options(
            row_count,
            prefix,
            completion_bases,
            service_duration,
            first_descriptor_offset,
            1,
            instances,
            public_sequences,
            None,
            None,
            retained_queue,
            job,
            allocation_frontier,
            lanes,
            queued_enqueued_at,
            source,
            stage_signature,
            stage,
            task_index,
            queue_area_override,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_batch(
        row_count: u64,
        prefix: Vec<TraceRecord>,
        first_tail_started_at: Tick,
        service_duration: DurationTick,
        prefetched_batches: u64,
        first_descriptor_offset: u64,
        descriptor_stride: u64,
        instances: InstanceRange,
        generated_sequences: SequenceRange,
        job: JobId,
        allocation_frontier: u64,
        allocation_stride: u64,
        allocation: StructuralTraceAllocationFormula,
    ) -> Result<Self, EngineV2Error> {
        Self::new_with_options(
            row_count,
            prefix,
            vec![first_tail_started_at],
            service_duration,
            first_descriptor_offset,
            descriptor_stride,
            instances,
            None,
            Some(generated_sequences),
            Some(prefetched_batches),
            None,
            job,
            allocation_frontier,
            vec![StructuralTraceLaneFormula::new(
                0,
                allocation_stride,
                Some(allocation),
            )?],
            first_tail_started_at,
            "batch".to_string(),
            "batch:DQC_BATCH".to_string(),
            "DQC_BATCH".to_string(),
            None,
            Some(0),
            Some("DQC_BATCH".to_string()),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn new_with_options(
        row_count: u64,
        prefix: Vec<TraceRecord>,
        completion_bases: Vec<Tick>,
        service_duration: DurationTick,
        first_descriptor_offset: u64,
        descriptor_stride: u64,
        instances: InstanceRange,
        public_sequences: Option<SequenceRange>,
        generated_sequences: Option<SequenceRange>,
        batch_prefetch_batches: Option<u64>,
        retained_queue: Option<QueueIdentity>,
        job: JobId,
        allocation_frontier: u64,
        lanes: Vec<StructuralTraceLaneFormula>,
        queued_enqueued_at: Tick,
        source: String,
        stage_signature: String,
        stage: String,
        task_index: Option<u64>,
        queue_area_override: Option<i128>,
        batch: Option<String>,
    ) -> Result<Self, EngineV2Error> {
        let prefix_len = u64::try_from(prefix.len())
            .map_err(|_| EngineV2Error::IdentityOverflow("structural trace prefix"))?;
        if row_count == 0 || prefix_len > row_count {
            return Err(trace_invariant(
                "structural trace range has an invalid row cardinality",
            ));
        }
        let tail_count = row_count - prefix_len;
        let periodic = if tail_count == 0 {
            None
        } else {
            let width = u64::try_from(completion_bases.len())
                .map_err(|_| EngineV2Error::IdentityOverflow("structural trace width"))?;
            if width == 0 || lanes.len() != completion_bases.len() || prefix_len != width {
                return Err(trace_invariant(
                    "structural trace periodic tail lacks one complete lane prefix",
                ));
            }
            let mut expected_prefix = 0_u64;
            for lane in &lanes {
                if lane.allocation_prefix != expected_prefix {
                    return Err(trace_invariant(
                        "structural trace allocation prefixes are noncanonical",
                    ));
                }
                expected_prefix = expected_prefix.checked_add(lane.allocation_count).ok_or(
                    EngineV2Error::IdentityOverflow("structural trace allocation cycle"),
                )?;
            }
            let last_offset = (tail_count - 1)
                .checked_mul(descriptor_stride)
                .and_then(|offset| first_descriptor_offset.checked_add(offset))
                .ok_or(EngineV2Error::IdentityOverflow(
                    "structural trace descriptor offset",
                ))?;
            instances.at(last_offset)?;
            if descriptor_stride == 0
                || usize::from(public_sequences.is_some())
                    + usize::from(generated_sequences.is_some())
                    + usize::from(retained_queue.is_some())
                    > 1
            {
                return Err(trace_invariant(
                    "structural trace range has invalid descriptor or queue authority",
                ));
            }
            if let Some(sequences) = public_sequences {
                sequences.at(last_offset)?;
            }
            if let Some(sequences) = generated_sequences {
                sequences.at(tail_count - 1)?;
            }
            Some(StructuralPeriodicTraceRange {
                row_count: tail_count,
                completion_bases: completion_bases.into(),
                service_duration,
                first_descriptor_offset,
                descriptor_stride,
                instances,
                public_sequences,
                generated_sequences,
                batch_prefetch_batches,
                retained_queue,
                job,
                allocation_frontier,
                cycle_allocation_count: expected_prefix,
                lanes: lanes.into(),
                queued_enqueued_at,
                source,
                stage_signature,
                stage,
                task_index,
                queue_area_override,
                batch,
            })
        };
        let range = Self {
            row_count,
            prefix: prefix.into(),
            periodic,
        };
        range.validate()?;
        Ok(range)
    }

    pub const fn row_count(&self) -> u64 {
        self.row_count
    }

    pub fn record_at(&self, index: u64) -> Result<TraceRecord, EngineV2Error> {
        if index >= self.row_count {
            return Err(trace_invariant(
                "structural trace range index is out of bounds",
            ));
        }
        let prefix_len = u64::try_from(self.prefix.len())
            .map_err(|_| EngineV2Error::IdentityOverflow("structural trace prefix"))?;
        if index < prefix_len {
            return Ok(self.prefix[usize::try_from(index)
                .map_err(|_| EngineV2Error::IdentityOverflow("structural trace prefix"))?]
            .clone());
        }
        self.periodic
            .as_ref()
            .ok_or_else(|| trace_invariant("structural trace range has no periodic tail"))?
            .record_at(index - prefix_len)
    }

    pub(crate) fn validate(&self) -> Result<(), EngineV2Error> {
        if self.row_count == 0
            || u64::try_from(self.prefix.len())
                .map_err(|_| EngineV2Error::IdentityOverflow("structural trace prefix"))?
                > self.row_count
        {
            return Err(trace_invariant(
                "structural trace range has invalid bounded authority",
            ));
        }
        for record in self.prefix.iter() {
            record.validate()?;
        }
        match &self.periodic {
            Some(periodic) => periodic.validate(self.prefix.len(), self.row_count),
            None if self.prefix.len() == usize::try_from(self.row_count).unwrap_or(usize::MAX) => {
                Ok(())
            }
            None => Err(trace_invariant(
                "structural trace range omits periodic row authority",
            )),
        }
    }

    pub(crate) fn projection(&self) -> Result<TraceMetricProjection, EngineV2Error> {
        self.validate()?;
        let mut projection = TraceMetricProjection::default();
        for record in self.prefix.iter() {
            projection.checked_record(record)?;
        }
        if let Some(periodic) = &self.periodic {
            projection.checked_merge(periodic.projection()?)?;
        }
        if projection.row_count != self.row_count {
            return Err(trace_invariant(
                "structural trace projection does not conserve row cardinality",
            ));
        }
        Ok(projection)
    }

    pub(in crate::engine_v2::accounting::trace) fn authority_digest(
        &self,
        commit_start: u64,
    ) -> Result<TraceRangeDigest, EngineV2Error> {
        Ok(self.authority_digest_counted(commit_start)?.0)
    }

    pub(in crate::engine_v2::accounting::trace) fn authority_digest_counted(
        &self,
        commit_start: u64,
    ) -> Result<(TraceRangeDigest, usize), EngineV2Error> {
        self.validate()?;
        commit_start
            .checked_add(self.row_count - 1)
            .ok_or(EngineV2Error::IdentityOverflow("trace commit index"))?;
        let mut digest = TraceRangeDigest::default();
        let mut scalar_rows_visited = 0_usize;
        for (index, record) in self.prefix.iter().enumerate() {
            let index = u64::try_from(index)
                .map_err(|_| EngineV2Error::IdentityOverflow("trace digest row"))?;
            let commit = commit_start
                .checked_add(index)
                .ok_or(EngineV2Error::IdentityOverflow("trace commit index"))?;
            digest = digest.checked_append(TraceRangeDigest::from_record(record, commit))?;
            scalar_rows_visited = scalar_rows_visited
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("trace digest work"))?;
        }
        if let Some(periodic) = &self.periodic {
            let prefix_len = u64::try_from(self.prefix.len())
                .map_err(|_| EngineV2Error::IdentityOverflow("trace digest row"))?;
            let periodic_start = commit_start
                .checked_add(prefix_len)
                .ok_or(EngineV2Error::IdentityOverflow("trace commit index"))?;
            let (periodic_digest, periodic_work) =
                periodic.authority_digest_counted(periodic_start)?;
            digest = digest.checked_append(periodic_digest)?;
            scalar_rows_visited = scalar_rows_visited
                .checked_add(periodic_work)
                .ok_or(EngineV2Error::IdentityOverflow("trace digest work"))?;
        }
        if digest.row_count != self.row_count {
            return Err(trace_invariant(
                "structural trace digest does not conserve row cardinality",
            ));
        }
        Ok((digest, scalar_rows_visited))
    }

    pub(in crate::engine_v2::accounting::trace) fn query_order_proof(
        &self,
    ) -> Result<Option<TraceOrderProof>, EngineV2Error> {
        self.validate()?;
        let mut proof: Option<TraceOrderProof> = None;
        for record in self.prefix.iter() {
            let next = TraceOrderProof::from_record(record)?;
            proof = match proof {
                Some(current) => current.checked_append(next),
                None => Some(next),
            };
            if proof.is_none() {
                return Ok(None);
            }
        }
        if let Some(periodic) = &self.periodic {
            let first = periodic.record_at(0)?;
            let last = periodic.record_at(periodic.row_count - 1)?;
            let periodic_proof = TraceOrderProof {
                first_completed_at: first.completed_at,
                last_completed_at: last.completed_at,
                max_service_ticks: periodic.service_duration.raw(),
            };
            proof = match proof {
                Some(current) => current.checked_append(periodic_proof),
                None => Some(periodic_proof),
            };
        }
        Ok(proof)
    }

    pub(in crate::engine_v2::accounting::trace) fn has_resource_lane(
        &self,
        resource: ResourceId,
        lane: Option<LaneId>,
    ) -> bool {
        self.prefix.iter().any(|record| {
            record.resource == resource && lane.is_none_or(|lane| record.lane == Some(lane))
        }) || self.periodic.as_ref().is_some_and(|periodic| {
            periodic.lanes.iter().any(|formula| {
                let (formula_resource, formula_lane) = formula
                    .allocation
                    .as_ref()
                    .map_or((ResourceId(0), None), |allocation| {
                        (allocation.resource, allocation.lane)
                    });
                formula_resource == resource && lane.is_none_or(|lane| formula_lane == Some(lane))
            })
        })
    }

    #[cfg(test)]
    pub(in crate::engine_v2::accounting::trace) fn authority_digest_with_work(
        &self,
        commit_start: u64,
    ) -> Result<(TraceRangeDigest, usize), EngineV2Error> {
        self.authority_digest_counted(commit_start)
    }
}
