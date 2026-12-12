use super::{
    encode_option_u64, encode_string, encode_template_ids, resource_class_tag, CandidateClass,
    CanonicalSignatureSink, EngineV2Error, LoopBound, NodeTemplate, OperationScheduling,
};

impl NodeTemplate {
    pub(super) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        match self {
            Self::Operation(template) => {
                sink.write_u8(0)?;
                encode_string(sink, &template.name)?;
                sink.write_u128(template.work.raw())?;
                template.scheduling.encode_signature(sink)?;
                match template.iteration_partition {
                    Some(partition) => {
                        sink.write_u8(1)?;
                        partition.encode_signature(sink)?;
                    }
                    None => sink.write_u8(0)?,
                }
            }
            Self::Sequence(template) => {
                sink.write_u8(1)?;
                encode_template_ids(sink, &template.children)?;
            }
            Self::Fork(template) => {
                sink.write_u8(2)?;
                encode_template_ids(sink, &template.children)?;
                sink.write_u32(template.join.0)?;
            }
            Self::Join(template) => {
                sink.write_u8(3)?;
                sink.write_u32(template.expected_children)?;
            }
            Self::Loop(template) => {
                sink.write_u8(4)?;
                sink.write_u32(template.body.0)?;
                match template.bound {
                    LoopBound::Count(iterations) => {
                        sink.write_u8(0)?;
                        sink.write_u64(iterations)?;
                    }
                    LoopBound::Runtime => sink.write_u8(1)?,
                }
            }
            Self::Conditional(template) => {
                sink.write_u8(5)?;
                encode_template_ids(sink, &template.branches)?;
                match &template.resolver {
                    Some(resolver) => {
                        sink.write_u8(1)?;
                        resolver.encode_signature(sink)?;
                    }
                    None => sink.write_u8(0)?,
                }
            }
            Self::Retry(template) => {
                sink.write_u8(6)?;
                sink.write_u32(template.body.0)?;
                sink.write_u32(template.max_attempts)?;
            }
            Self::Spawn(template) => {
                sink.write_u8(7)?;
                sink.write_u32(template.child.0)?;
                encode_option_u64(sink, template.count)?;
                match &template.spec {
                    Some(spec) => {
                        sink.write_u8(1)?;
                        spec.encode_signature(sink)?;
                    }
                    None => sink.write_u8(0)?,
                }
            }
            Self::Barrier(template) => {
                sink.write_u8(8)?;
                sink.write_u32(template.participants)?;
            }
            Self::Window(template) => {
                sink.write_u8(9)?;
                sink.write_u32(template.body.0)?;
                sink.write_u64(template.count)?;
                sink.write_u32(template.max_in_flight)?;
            }
            Self::Transfer(template) => {
                sink.write_u8(10)?;
                encode_string(sink, &template.stage)?;
                sink.write_u32(template.source.0)?;
                sink.write_u32(template.destination.0)?;
                sink.write_u64(template.payload_bytes)?;
                sink.write_u8(template.route_policy.tag())?;
                match template.duration_override {
                    Some(duration) => {
                        sink.write_u8(1)?;
                        sink.write_i128(duration.raw())?;
                    }
                    None => sink.write_u8(0)?,
                }
                match template.persistent_output_buffer {
                    Some(resource) => {
                        sink.write_u8(1)?;
                        sink.write_u32(resource.0)?;
                    }
                    None => sink.write_u8(0)?,
                }
            }
            Self::Acquire(template) => {
                sink.write_u8(11)?;
                template.ownership.encode_signature(sink)?;
            }
            Self::Release(template) => {
                sink.write_u8(12)?;
                template.ownership.encode_signature(sink)?;
            }
        }
        Ok(())
    }
}

impl OperationScheduling {
    #[cfg(test)]
    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        self.encode_signature(bytes)
            .expect("Vec-backed operation-scheduling signatures are infallible");
    }

    pub(super) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_bytes(b"OPS2")?;
        sink.write_len(self.demands.len(), "operation demand count")?;
        for demand in &self.demands {
            demand.encode_signature(sink)?;
        }
        self.eligibility.encode_signature(sink)?;
        sink.write_i128(self.duration.raw())?;
        sink.write_u8(resource_class_tag(self.resource))?;
        sink.write_u8(match self.class {
            CandidateClass::Regular => 0,
            CandidateClass::Batch => 1,
            CandidateClass::DqcControlStage => 2,
            CandidateClass::OwnershipContinuation => 3,
        })?;
        sink.write_i128(self.task_device_workload.raw())?;
        sink.write_i128(self.next_node_workload.raw())?;
        sink.write_u8(u8::from(self.feeds_qa))?;
        sink.write_u8(u8::from(self.feeds_dqc))?;
        sink.write_u64(self.qec_drain_overage)?;
        match &self.public_trace {
            Some(trace) => {
                sink.write_u8(1)?;
                encode_string(sink, &trace.source)?;
                encode_string(sink, &trace.stage_signature)?;
                encode_string(sink, &trace.resource_label)?;
                sink.write_len(trace.resource_labels.len(), "trace resource-label count")?;
                for (resource, label) in &trace.resource_labels {
                    sink.write_u32(resource.0)?;
                    encode_string(sink, label)?;
                }
                sink.write_u64(trace.task_index)?;
                sink.write_u128(trace.capacity_units)?;
                sink.write_u128(trace.capacity_scale)?;
                match trace.queue_area_ticks {
                    Some(queue_area_ticks) => {
                        sink.write_u8(1)?;
                        sink.write_i128(queue_area_ticks)?;
                    }
                    None => sink.write_u8(0)?,
                }
            }
            None => sink.write_u8(0)?,
        }
        Ok(())
    }
}
