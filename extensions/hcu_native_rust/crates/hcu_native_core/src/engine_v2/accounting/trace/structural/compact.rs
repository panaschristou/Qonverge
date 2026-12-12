use super::{
    trace_record_authority_value, CompactTraceAuthority, CompactTraceRange, EngineV2Error, LaneId,
    ResourceId, StructuralTraceRange, TraceAggregation, TraceDigest, TraceMetricProjection,
    TraceOrderProof, TraceRecord,
};

impl CompactTraceRange {
    pub(in crate::engine_v2::accounting::trace) fn structural(
        commit_start: u64,
        range: StructuralTraceRange,
    ) -> Self {
        Self {
            commit_start,
            authority: CompactTraceAuthority::Structural(range),
        }
    }

    pub const fn commit_start(&self) -> u64 {
        self.commit_start
    }

    pub fn row_count(&self) -> u64 {
        match &self.authority {
            CompactTraceAuthority::Structural(range) => range.row_count(),
        }
    }

    pub fn record_at(&self, index: u64) -> Result<TraceRecord, EngineV2Error> {
        match &self.authority {
            CompactTraceAuthority::Structural(range) => range.record_at(index),
        }
    }

    pub(in crate::engine_v2::accounting::trace) fn projection(
        &self,
    ) -> Result<TraceMetricProjection, EngineV2Error> {
        match &self.authority {
            CompactTraceAuthority::Structural(range) => range.projection(),
        }
    }

    pub(in crate::engine_v2::accounting::trace) fn authority_digest_counted(
        &self,
    ) -> Result<(TraceDigest, usize), EngineV2Error> {
        match &self.authority {
            CompactTraceAuthority::Structural(range) => {
                range.authority_digest_counted(self.commit_start)
            }
        }
    }

    pub(in crate::engine_v2::accounting::trace) fn query_order_proof(
        &self,
    ) -> Result<Option<TraceOrderProof>, EngineV2Error> {
        match &self.authority {
            CompactTraceAuthority::Structural(range) => range.query_order_proof(),
        }
    }

    pub(in crate::engine_v2::accounting::trace) fn has_resource_lane(
        &self,
        resource: ResourceId,
        lane: Option<LaneId>,
    ) -> bool {
        match &self.authority {
            CompactTraceAuthority::Structural(range) => range.has_resource_lane(resource, lane),
        }
    }

    pub fn metadata_value(&self) -> Result<serde_json::Value, EngineV2Error> {
        let range = match &self.authority {
            CompactTraceAuthority::Structural(range) => range,
        };
        let digest = range.authority_digest(self.commit_start)?;
        let aggregate = TraceAggregation::from_projection(range.projection()?)?;
        let prefix = range
            .prefix
            .iter()
            .enumerate()
            .map(|(offset, record)| {
                let offset = u64::try_from(offset)
                    .map_err(|_| EngineV2Error::IdentityOverflow("trace commit index"))?;
                let commit = self
                    .commit_start
                    .checked_add(offset)
                    .ok_or(EngineV2Error::IdentityOverflow("trace commit index"))?;
                Ok(trace_record_authority_value(record, commit))
            })
            .collect::<Result<Vec<_>, EngineV2Error>>()?;
        let periodic = range.periodic.as_ref().map(|periodic| {
            let lanes = periodic
                .lanes
                .iter()
                .map(|lane| {
                    let allocation = lane.allocation.as_ref().map(|allocation| {
                        serde_json::json!({
                            "retained_allocation": allocation.retained_allocation.map(|allocation| allocation.0),
                            "resource": allocation.resource.0,
                            "resource_label": allocation.resource_label,
                            "lane": allocation.lane.map(|lane| lane.0),
                            "route_path": allocation
                                .route_path
                                .iter()
                                .map(|link| link.0)
                                .collect::<Vec<_>>(),
                            "capacity_units": allocation.capacity_units.to_string(),
                        })
                    });
                    serde_json::json!({
                        "allocation_prefix": lane.allocation_prefix,
                        "allocation_count": lane.allocation_count,
                        "allocation": allocation,
                    })
                })
                .collect::<Vec<_>>();
            serde_json::json!({
                "row_count": periodic.row_count,
                "completion_bases_ticks": periodic
                    .completion_bases
                    .iter()
                    .map(|tick| tick.raw().to_string())
                    .collect::<Vec<_>>(),
                "service_duration_ticks": periodic.service_duration.raw().to_string(),
                "first_descriptor_offset": periodic.first_descriptor_offset,
                "descriptor_stride": periodic.descriptor_stride,
                "instances": {
                    "first": periodic.instances.first().0,
                    "len": periodic.instances.len(),
                },
                "public_sequences": periodic.public_sequences.map(|sequences| serde_json::json!({
                    "first": sequences.first().0,
                    "len": sequences.len(),
                })),
                "generated_sequences": periodic.generated_sequences.map(|sequences| serde_json::json!({
                    "first": sequences.first().0,
                    "len": sequences.len(),
                })),
                "batch_prefetch_batches": periodic.batch_prefetch_batches,
                "retained_queue": periodic.retained_queue.map(|queue| serde_json::json!({
                    "enqueued_at_tick": queue.enqueued_at.raw().to_string(),
                    "sequence": queue.sequence.0,
                })),
                "job_id": periodic.job.0,
                "allocation_frontier": periodic.allocation_frontier,
                "cycle_allocation_count": periodic.cycle_allocation_count,
                "lanes": lanes,
                "queued_enqueued_at_tick": periodic.queued_enqueued_at.raw().to_string(),
                "source": periodic.source,
                "stage_signature": periodic.stage_signature,
                "stage": periodic.stage,
                "task_index": periodic.task_index,
                "queue_area_override_ticks": periodic.queue_area_override.map(|value| value.to_string()),
                "batch": periodic.batch,
            })
        });
        Ok(serde_json::json!({
            "schema": "hybridqc.reservation_trace_range.v1",
            "commit_start": self.commit_start,
            "row_count": range.row_count,
            "prefix": prefix,
            "periodic": periodic,
            "digest": digest.metadata_value(),
            "aggregate": aggregate.metadata_value(),
        }))
    }
}
