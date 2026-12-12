use super::{
    checked_aggregate_add, checked_projection_add_i128, checked_projection_add_u128,
    trace_invariant, trace_record_digest_token, wrapping_sum_first_n, wrapping_sum_squares_first_n,
    AllocationId, DurationTick, EngineV2Error, ResourceId, SequenceId,
    StructuralPeriodicTraceRange, Tick, TraceAggregate, TraceMetricProjection, TraceRangeDigest,
    TraceRecord,
};

impl StructuralPeriodicTraceRange {
    pub(super) fn width(&self) -> Result<u64, EngineV2Error> {
        u64::try_from(self.completion_bases.len())
            .map_err(|_| EngineV2Error::IdentityOverflow("structural trace width"))
    }

    pub(super) fn completion_at(&self, index: u64) -> Result<Tick, EngineV2Error> {
        let width = self.width()?;
        let position = usize::try_from(index % width)
            .map_err(|_| EngineV2Error::IdentityOverflow("structural trace lane"))?;
        let cycles = index / width;
        let delta = self
            .service_duration
            .raw()
            .checked_mul(i128::from(cycles))
            .ok_or(EngineV2Error::TickOverflow)?;
        Tick::new(
            self.completion_bases[position]
                .raw()
                .checked_add(delta)
                .ok_or(EngineV2Error::TickOverflow)?,
        )
    }

    pub(super) fn validate(
        &self,
        prefix_len: usize,
        total_count: u64,
    ) -> Result<(), EngineV2Error> {
        let width = self.width()?;
        if self.row_count == 0
            || self.service_duration == DurationTick::ZERO
            || self.lanes.len() != self.completion_bases.len()
            || prefix_len != self.completion_bases.len()
            || u64::try_from(prefix_len)
                .ok()
                .and_then(|prefix| prefix.checked_add(self.row_count))
                != Some(total_count)
            || self.source.is_empty()
            || self.stage_signature.is_empty()
            || self.stage.is_empty()
            || self.queue_area_override.is_some_and(|value| value < 0)
            || self.descriptor_stride == 0
            || self
                .completion_bases
                .windows(2)
                .any(|pair| pair[0] > pair[1])
        {
            return Err(trace_invariant(
                "structural periodic trace formula is invalid",
            ));
        }
        let next_cycle = self.completion_at(width)?;
        if self
            .completion_bases
            .last()
            .is_some_and(|last| *last > next_cycle)
            || self.queued_enqueued_at > self.completion_bases[0]
            || self
                .retained_queue
                .is_some_and(|queue| queue.enqueued_at > self.completion_bases[0])
            || usize::from(self.public_sequences.is_some())
                + usize::from(self.generated_sequences.is_some())
                + usize::from(self.retained_queue.is_some())
                > 1
            || match self.batch_prefetch_batches {
                Some(prefetch) => {
                    self.generated_sequences.is_none()
                        || self.batch.is_none()
                        || width != 1
                        || prefetch > self.row_count
                }
                None => self.generated_sequences.is_some(),
            }
        {
            return Err(trace_invariant(
                "structural periodic trace timing is nonmonotonic",
            ));
        }
        let mut expected_prefix = 0_u64;
        for lane in self.lanes.iter() {
            if lane.allocation_prefix != expected_prefix
                || lane.allocation.is_some()
                    != (lane.allocation_count > 0
                        || lane
                            .allocation
                            .as_ref()
                            .is_some_and(|allocation| allocation.retained_allocation.is_some()))
            {
                return Err(trace_invariant(
                    "structural periodic trace allocation formula is noncanonical",
                ));
            }
            expected_prefix = expected_prefix.checked_add(lane.allocation_count).ok_or(
                EngineV2Error::IdentityOverflow("structural trace allocation cycle"),
            )?;
        }
        if expected_prefix != self.cycle_allocation_count {
            return Err(trace_invariant(
                "structural periodic trace allocation cycle is inconsistent",
            ));
        }
        let last_offset = self
            .row_count
            .checked_sub(1)
            .and_then(|count| count.checked_mul(self.descriptor_stride))
            .and_then(|offset| self.first_descriptor_offset.checked_add(offset))
            .ok_or(EngineV2Error::IdentityOverflow(
                "structural trace descriptor offset",
            ))?;
        self.instances.at(last_offset)?;
        if let Some(sequences) = self.public_sequences {
            sequences.at(last_offset)?;
        }
        if let Some(sequences) = self.generated_sequences {
            sequences.at(self.row_count - 1)?;
        }
        Ok(())
    }

    pub(super) fn record_at(&self, index: u64) -> Result<TraceRecord, EngineV2Error> {
        if index >= self.row_count {
            return Err(trace_invariant(
                "structural periodic trace index is out of bounds",
            ));
        }
        let width = self.width()?;
        let position = usize::try_from(index % width)
            .map_err(|_| EngineV2Error::IdentityOverflow("structural trace lane"))?;
        let lane = &self.lanes[position];
        let descriptor_offset = index
            .checked_mul(self.descriptor_stride)
            .and_then(|offset| self.first_descriptor_offset.checked_add(offset))
            .ok_or(EngineV2Error::IdentityOverflow(
                "structural trace descriptor offset",
            ))?;
        let instance = self.instances.at(descriptor_offset)?;
        let started_at = self.completion_at(index)?;
        let completed_at = started_at.checked_add(self.service_duration)?;
        let (enqueued_at, sequence) = if let Some(queue) = self.retained_queue {
            (queue.enqueued_at, queue.sequence)
        } else {
            let enqueued_at = if let Some(prefetched_batches) = self.batch_prefetch_batches {
                let batch_index = index
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow("batch trace index"))?;
                let wait = DurationTick::new(
                    self.service_duration
                        .raw()
                        .checked_mul(i128::from(batch_index.min(prefetched_batches)))
                        .ok_or(EngineV2Error::TickOverflow)?,
                )?;
                started_at.checked_sub(wait)?
            } else if self.public_sequences.is_none() {
                started_at
            } else if index == 0 {
                self.queued_enqueued_at
            } else {
                self.completion_at(index - 1)?
            };
            let sequence = if let Some(sequences) = self.generated_sequences {
                sequences.at(index)?
            } else {
                self.public_sequences
                    .map(|sequences| sequences.at(descriptor_offset))
                    .transpose()?
                    .unwrap_or(SequenceId(instance.0))
            };
            (enqueued_at, sequence)
        };
        let (
            allocation,
            resource,
            resource_label,
            public_lane,
            route_path,
            capacity_units,
            capacity_scale,
        ) = match &lane.allocation {
            Some(allocation) => {
                let generated = || {
                    let allocation_offset = (index / width)
                        .checked_mul(self.cycle_allocation_count)
                        .and_then(|offset| offset.checked_add(lane.allocation_prefix))
                        .ok_or(EngineV2Error::IdentityOverflow(
                            "structural trace allocation",
                        ))?;
                    Ok(AllocationId(
                        self.allocation_frontier
                            .checked_add(allocation_offset)
                            .ok_or(EngineV2Error::IdentityOverflow(
                                "structural trace allocation",
                            ))?,
                    ))
                };
                (
                    allocation.retained_allocation.map_or_else(generated, Ok)?,
                    allocation.resource,
                    allocation.resource_label.clone(),
                    allocation.lane,
                    allocation.route_path.to_vec(),
                    allocation.capacity_units,
                    allocation.capacity_scale,
                )
            }
            None => (
                AllocationId(u64::MAX - instance.0),
                ResourceId(0),
                "resource_0".to_string(),
                None,
                Vec::new(),
                0,
                1,
            ),
        };
        let mut record = TraceRecord::new(
            allocation,
            instance,
            self.job,
            resource,
            self.stage.clone(),
            sequence,
            enqueued_at,
            started_at,
            completed_at,
            capacity_units,
        )?;
        record = record.with_capacity_scale(capacity_scale)?;
        record.source = self.source.clone();
        record.stage_signature = self.stage_signature.clone();
        record.resource_label = resource_label;
        record.task_index = self.task_index;
        record.lane = public_lane;
        record.route_path = route_path;
        if let Some(batch) = &self.batch {
            record = record.with_batch(batch.clone());
        }
        if let Some(queue_area) = self.queue_area_override {
            record = record.with_queue_area_ticks(queue_area)?;
        }
        record.validate()?;
        Ok(record)
    }

    pub(super) fn projection(&self) -> Result<TraceMetricProjection, EngineV2Error> {
        let width = self.width()?;
        let full_cycles = self.row_count / width;
        let partial_cycle = self.row_count % width;
        let service = self.service_duration.raw();
        let mut projection = TraceMetricProjection {
            row_count: self.row_count,
            min_start: Some(self.completion_at(0)?),
            max_done: Some(
                self.completion_at(self.row_count - 1)?
                    .checked_add(self.service_duration)?,
            ),
            ..TraceMetricProjection::default()
        };
        let mut total_wait = 0_i128;
        let mut total_busy = 0_u128;
        let mut total_queue_area = 0_i128;
        for (position, lane) in self.lanes.iter().enumerate() {
            let position_u64 = u64::try_from(position)
                .map_err(|_| EngineV2Error::IdentityOverflow("structural trace lane"))?;
            let count = full_cycles + u64::from(position_u64 < partial_cycle);
            if count == 0 {
                continue;
            }
            let wait =
                if let Some(queue) = self.retained_queue {
                    let first_wait = self.completion_bases[position]
                        .checked_duration_since(queue.enqueued_at)?
                        .raw();
                    let recurring_wait = self
                        .service_duration
                        .raw()
                        .checked_mul(i128::from(count))
                        .and_then(|value| value.checked_mul(i128::from(count - 1)))
                        .and_then(|value| value.checked_div(2))
                        .ok_or(EngineV2Error::TickOverflow)?;
                    first_wait
                        .checked_mul(i128::from(count))
                        .and_then(|value| value.checked_add(recurring_wait))
                        .ok_or(EngineV2Error::TickOverflow)?
                } else if let Some(prefetched_batches) = self.batch_prefetch_batches {
                    let ramp = count.min(prefetched_batches);
                    let ramp_sum = i128::from(ramp)
                        .checked_mul(
                            i128::from(ramp)
                                .checked_add(1)
                                .ok_or(EngineV2Error::TickOverflow)?,
                        )
                        .and_then(|value| value.checked_div(2))
                        .ok_or(EngineV2Error::TickOverflow)?;
                    let steady_sum = i128::from(count - ramp)
                        .checked_mul(i128::from(prefetched_batches))
                        .ok_or(EngineV2Error::TickOverflow)?;
                    self.service_duration
                        .raw()
                        .checked_mul(
                            ramp_sum
                                .checked_add(steady_sum)
                                .ok_or(EngineV2Error::TickOverflow)?,
                        )
                        .ok_or(EngineV2Error::TickOverflow)?
                } else if self.public_sequences.is_none() {
                    0
                } else {
                    let gap =
                        if position == 0 {
                            self.completion_at(width)?
                                .checked_duration_since(*self.completion_bases.last().ok_or_else(
                                    || trace_invariant("structural trace has no lanes"),
                                )?)?
                                .raw()
                        } else {
                            self.completion_bases[position]
                                .checked_duration_since(self.completion_bases[position - 1])?
                                .raw()
                        };
                    let recurring_gaps = count - u64::from(position == 0);
                    let special_wait = if position == 0 {
                        self.completion_bases[0]
                            .checked_duration_since(self.queued_enqueued_at)?
                            .raw()
                    } else {
                        0
                    };
                    gap.checked_mul(i128::from(recurring_gaps))
                        .and_then(|value| value.checked_add(special_wait))
                        .ok_or(EngineV2Error::TickOverflow)?
                };
            let lane_service = service
                .checked_mul(i128::from(count))
                .ok_or(EngineV2Error::TickOverflow)?;
            let (resource, resource_label, capacity_units) = lane.allocation.as_ref().map_or(
                (ResourceId(0), "resource_0".to_string(), 0_u128),
                |allocation| {
                    (
                        allocation.resource,
                        allocation.resource_label.clone(),
                        allocation.capacity_units,
                    )
                },
            );
            let busy = u128::try_from(lane_service)
                .map_err(|_| EngineV2Error::CapacityOverflow)?
                .checked_mul(capacity_units)
                .ok_or(EngineV2Error::CapacityOverflow)?;
            let queue_area = match self.queue_area_override {
                Some(value) => value
                    .checked_mul(i128::from(count))
                    .ok_or(EngineV2Error::TickOverflow)?,
                None => wait,
            };
            checked_projection_add_i128(&mut projection.resource_service, resource, lane_service)?;
            checked_projection_add_i128(&mut projection.resource_wait, resource, wait)?;
            checked_projection_add_u128(&mut projection.resource_busy, resource, busy)?;
            checked_projection_add_i128(&mut projection.queue_area, resource, queue_area)?;
            let aggregate = TraceAggregate {
                count,
                service_ticks: lane_service,
                wait_ticks: wait,
                busy_capacity_ticks: busy,
                queue_area_ticks: queue_area,
            };
            checked_aggregate_add(&mut projection.by_resource, resource_label, aggregate)?;
            total_wait = total_wait
                .checked_add(wait)
                .ok_or(EngineV2Error::TickOverflow)?;
            total_busy = total_busy
                .checked_add(busy)
                .ok_or(EngineV2Error::CapacityOverflow)?;
            total_queue_area = total_queue_area
                .checked_add(queue_area)
                .ok_or(EngineV2Error::TickOverflow)?;
        }
        let total_service = service
            .checked_mul(i128::from(self.row_count))
            .ok_or(EngineV2Error::TickOverflow)?;
        projection
            .stage_service
            .insert(self.stage.clone(), total_service);
        projection.stage_wait.insert(self.stage.clone(), total_wait);
        projection
            .stage_count
            .insert(self.stage.clone(), self.row_count);
        if let Some(batch) = &self.batch {
            projection.batch_count.insert(batch.clone(), self.row_count);
        }
        let aggregate = TraceAggregate {
            count: self.row_count,
            service_ticks: total_service,
            wait_ticks: total_wait,
            busy_capacity_ticks: total_busy,
            queue_area_ticks: total_queue_area,
        };
        projection
            .by_stage
            .insert(self.stage.clone(), aggregate.clone());
        projection.by_source.insert(self.source.clone(), aggregate);
        projection.record_qec_boundary(
            &self.source,
            &self.stage,
            self.job,
            self.task_index,
            projection
                .min_start
                .expect("nonempty structural projection has a start boundary"),
            projection
                .max_done
                .expect("nonempty structural projection has a completion boundary"),
        );
        Ok(projection)
    }

    pub(super) fn authority_digest_counted(
        &self,
        commit_start: u64,
    ) -> Result<(TraceRangeDigest, usize), EngineV2Error> {
        let width = self.width()?;
        if let Some(prefetched_batches) = self.batch_prefetch_batches {
            if width != 1 {
                return Err(trace_invariant(
                    "compact batch digest requires one trace row per batch",
                ));
            }
            let ramp_count = self.row_count.min(prefetched_batches);
            let (mut digest, mut scalar_rows_visited) =
                self.affine_authority_digest(commit_start, 0, ramp_count)?;
            let steady_count = self.row_count - ramp_count;
            if steady_count > 0 {
                let (steady, steady_work) =
                    self.affine_authority_digest(commit_start, ramp_count, steady_count)?;
                digest = digest.checked_append(steady)?;
                scalar_rows_visited = scalar_rows_visited
                    .checked_add(steady_work)
                    .ok_or(EngineV2Error::IdentityOverflow("trace digest work"))?;
            }
            return Ok((digest, scalar_rows_visited));
        }
        let full_cycles = self.row_count / width;
        if full_cycles < 3 {
            return self.scalar_authority_digest(commit_start, 0, self.row_count);
        }

        // Cycle zero has a distinct enqueue origin. Later row tokens are affine in cycle,
        // so two retained-width representatives determine the complete periodic digest.
        let (mut digest, mut scalar_rows_visited) =
            self.scalar_authority_digest(commit_start, 0, width)?;
        let remaining_full_cycles = full_cycles - 1;
        let sum_cycles = wrapping_sum_first_n(remaining_full_cycles);
        let sum_cycle_squares = wrapping_sum_squares_first_n(remaining_full_cycles);
        let mut closed = TraceRangeDigest {
            row_count: remaining_full_cycles.checked_mul(width).ok_or(
                EngineV2Error::IdentityOverflow("trace digest periodic rows"),
            )?,
            ..TraceRangeDigest::default()
        };

        for position in 0..width {
            let cycle_one_index = width
                .checked_add(position)
                .ok_or(EngineV2Error::IdentityOverflow("trace digest row"))?;
            let cycle_two_index = width
                .checked_mul(2)
                .and_then(|offset| offset.checked_add(position))
                .ok_or(EngineV2Error::IdentityOverflow("trace digest row"))?;
            let cycle_one = self.digest_token_at(cycle_one_index, commit_start)?;
            let cycle_two = self.digest_token_at(cycle_two_index, commit_start)?;
            scalar_rows_visited = scalar_rows_visited
                .checked_add(2)
                .ok_or(EngineV2Error::IdentityOverflow("trace digest work"))?;
            let slope = cycle_two.wrapping_sub(cycle_one);
            let token_sum = u128::from(remaining_full_cycles)
                .wrapping_mul(cycle_one)
                .wrapping_add(sum_cycles.wrapping_mul(slope));
            closed.order_insensitive = closed.order_insensitive.wrapping_add(token_sum);
            closed.ordered = closed
                .ordered
                .wrapping_add(
                    u128::from(width)
                        .wrapping_mul(cycle_one)
                        .wrapping_mul(sum_cycles),
                )
                .wrapping_add(
                    u128::from(width)
                        .wrapping_mul(slope)
                        .wrapping_mul(sum_cycle_squares),
                )
                .wrapping_add(u128::from(position + 1).wrapping_mul(token_sum));
        }
        digest = digest.checked_append(closed)?;

        let partial_cycle = self.row_count % width;
        if partial_cycle > 0 {
            let partial_start = full_cycles
                .checked_mul(width)
                .ok_or(EngineV2Error::IdentityOverflow("trace digest row"))?;
            let (partial, partial_work) =
                self.scalar_authority_digest(commit_start, partial_start, partial_cycle)?;
            digest = digest.checked_append(partial)?;
            scalar_rows_visited = scalar_rows_visited
                .checked_add(partial_work)
                .ok_or(EngineV2Error::IdentityOverflow("trace digest work"))?;
        }
        if digest.row_count != self.row_count {
            return Err(trace_invariant(
                "structural periodic digest does not conserve row cardinality",
            ));
        }
        Ok((digest, scalar_rows_visited))
    }

    pub(super) fn affine_authority_digest(
        &self,
        commit_start: u64,
        first_index: u64,
        row_count: u64,
    ) -> Result<(TraceRangeDigest, usize), EngineV2Error> {
        if row_count < 2 {
            return self.scalar_authority_digest(commit_start, first_index, row_count);
        }
        let first = self.digest_token_at(first_index, commit_start)?;
        let second_index = first_index
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("trace digest row"))?;
        let slope = self
            .digest_token_at(second_index, commit_start)?
            .wrapping_sub(first);
        let sum_indices = wrapping_sum_first_n(row_count);
        let sum_squares = wrapping_sum_squares_first_n(row_count);
        let token_sum = u128::from(row_count)
            .wrapping_mul(first)
            .wrapping_add(sum_indices.wrapping_mul(slope));
        let ordered = first
            .wrapping_mul(u128::from(row_count).wrapping_add(sum_indices))
            .wrapping_add(slope.wrapping_mul(sum_indices.wrapping_add(sum_squares)));
        Ok((
            TraceRangeDigest {
                row_count,
                ordered,
                order_insensitive: token_sum,
            },
            2,
        ))
    }

    pub(super) fn scalar_authority_digest(
        &self,
        commit_start: u64,
        first_index: u64,
        row_count: u64,
    ) -> Result<(TraceRangeDigest, usize), EngineV2Error> {
        let mut digest = TraceRangeDigest::default();
        let mut scalar_rows_visited = 0_usize;
        let end = first_index
            .checked_add(row_count)
            .ok_or(EngineV2Error::IdentityOverflow("trace digest row"))?;
        for index in first_index..end {
            let commit = commit_start
                .checked_add(index)
                .ok_or(EngineV2Error::IdentityOverflow("trace commit index"))?;
            digest = digest.checked_append(TraceRangeDigest::from_record(
                &self.record_at(index)?,
                commit,
            ))?;
            scalar_rows_visited = scalar_rows_visited
                .checked_add(1)
                .ok_or(EngineV2Error::IdentityOverflow("trace digest work"))?;
        }
        Ok((digest, scalar_rows_visited))
    }

    pub(super) fn digest_token_at(
        &self,
        index: u64,
        commit_start: u64,
    ) -> Result<u128, EngineV2Error> {
        let commit = commit_start
            .checked_add(index)
            .ok_or(EngineV2Error::IdentityOverflow("trace commit index"))?;
        Ok(trace_record_digest_token(&self.record_at(index)?, commit))
    }
}
