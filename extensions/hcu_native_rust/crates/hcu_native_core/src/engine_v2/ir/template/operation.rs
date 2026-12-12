use super::{
    encode_string, Arc, BTreeMap, CandidateClass, CanonicalSignatureSink, ConstructionContext,
    DurationTick, EngineV2Error, ResourceClass, ResourceDemand, ResourceId, WorkAmount,
};

#[cfg(test)]
thread_local! {
    static LEGACY_SCALAR_PROJECTION_CONTROL: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[derive(Clone, Debug, Default, Eq, Hash, PartialEq)]
pub enum ResourceEligibility {
    #[default]
    StaticDemands,
    Exact(ResourceId),
    SameBase {
        base: String,
        candidates: Vec<ResourceId>,
        sticky: bool,
    },
}

impl ResourceEligibility {
    pub fn validate(&self, demands: &[ResourceDemand]) -> Result<(), EngineV2Error> {
        match self {
            Self::StaticDemands => Ok(()),
            Self::Exact(resource) => {
                if demands.first().map(|demand| demand.resource) != Some(*resource) {
                    return Err(EngineV2Error::ModelValidation(
                        "exact resource eligibility disagrees with its principal demand"
                            .to_string(),
                    ));
                }
                Ok(())
            }
            Self::SameBase {
                base, candidates, ..
            } => {
                if demands.is_empty() || base.is_empty() || candidates.is_empty() {
                    return Err(EngineV2Error::ModelValidation(
                        "same-base eligibility requires one demand, a base, and candidates"
                            .to_string(),
                    ));
                }
                if candidates.windows(2).any(|pair| pair[0] >= pair[1]) {
                    return Err(EngineV2Error::ModelValidation(
                        "same-base candidates must be strictly ordered".to_string(),
                    ));
                }
                if !candidates.contains(&demands[0].resource) {
                    return Err(EngineV2Error::ModelValidation(
                        "same-base candidates omit the source demand resource".to_string(),
                    ));
                }
                Ok(())
            }
        }
    }

    pub(crate) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        match self {
            Self::StaticDemands => sink.write_u8(0)?,
            Self::Exact(resource) => {
                sink.write_u8(1)?;
                sink.write_u32(resource.0)?;
            }
            Self::SameBase {
                base,
                candidates,
                sticky,
            } => {
                sink.write_u8(2)?;
                encode_string(sink, base)?;
                sink.write_len(candidates.len(), "same-base candidate count")?;
                for candidate in candidates {
                    sink.write_u32(candidate.0)?;
                }
                sink.write_u8(u8::from(*sticky))?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct OperationTraceDescriptor {
    pub source: String,
    pub stage_signature: String,
    pub resource_label: String,
    pub resource_labels: BTreeMap<ResourceId, String>,
    pub task_index: u64,
    pub capacity_units: u128,
    pub capacity_scale: u128,
    pub queue_area_ticks: Option<i128>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct OperationScheduling {
    pub demands: Vec<ResourceDemand>,
    pub eligibility: ResourceEligibility,
    pub duration: DurationTick,
    pub resource: ResourceClass,
    pub class: CandidateClass,
    pub task_device_workload: DurationTick,
    pub next_node_workload: DurationTick,
    pub feeds_qa: bool,
    pub feeds_dqc: bool,
    pub qec_drain_overage: u64,
    pub public_trace: Option<Box<OperationTraceDescriptor>>,
}

impl Default for OperationScheduling {
    fn default() -> Self {
        Self {
            demands: Vec::new(),
            eligibility: ResourceEligibility::StaticDemands,
            duration: DurationTick::ZERO,
            resource: ResourceClass::Other,
            class: CandidateClass::Regular,
            task_device_workload: DurationTick::ZERO,
            next_node_workload: DurationTick::ZERO,
            feeds_qa: false,
            feeds_dqc: false,
            qec_drain_overage: 0,
            public_trace: None,
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct OperationTemplate {
    pub name: String,
    pub work: WorkAmount,
    pub scheduling: OperationScheduling,
    pub iteration_partition: Option<OperationIterationPartition>,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct OperationIterationPartition {
    pub count: u64,
    pub work: bool,
    pub duration: bool,
    pub task_device_workload: bool,
    pub next_node_workload: bool,
}

impl OperationIterationPartition {
    pub fn dqc(count: u64) -> Result<Self, EngineV2Error> {
        Self::new(count, true, true, true, false)
    }

    pub fn dqc_with_next_node(count: u64) -> Result<Self, EngineV2Error> {
        Self::new(count, true, true, true, true)
    }

    pub fn next_node(count: u64) -> Result<Self, EngineV2Error> {
        Self::new(count, false, false, false, true)
    }

    fn new(
        count: u64,
        work: bool,
        duration: bool,
        task_device_workload: bool,
        next_node_workload: bool,
    ) -> Result<Self, EngineV2Error> {
        let partition = Self {
            count,
            work,
            duration,
            task_device_workload,
            next_node_workload,
        };
        partition.validate()?;
        Ok(partition)
    }

    fn validate(&self) -> Result<(), EngineV2Error> {
        if self.count == 0
            || !(self.work || self.duration || self.task_device_workload || self.next_node_workload)
        {
            return Err(EngineV2Error::ModelValidation(
                "operation iteration partition requires a finite count and at least one field"
                    .to_string(),
            ));
        }
        Ok(())
    }

    pub(super) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_u64(self.count)?;
        sink.write_u8(u8::from(self.work))?;
        sink.write_u8(u8::from(self.duration))?;
        sink.write_u8(u8::from(self.task_device_workload))?;
        sink.write_u8(u8::from(self.next_node_workload))
    }
}

impl OperationTemplate {
    #[cfg(test)]
    pub(in crate::engine_v2) fn set_legacy_scalar_projection_control_for_test(enabled: bool) {
        LEGACY_SCALAR_PROJECTION_CONTROL.with(|control| control.set(enabled));
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn legacy_scalar_projection_control_enabled_for_test() -> bool {
        LEGACY_SCALAR_PROJECTION_CONTROL.with(std::cell::Cell::get)
    }

    pub fn new(name: impl Into<String>, work: WorkAmount) -> Self {
        Self {
            name: name.into(),
            work,
            scheduling: OperationScheduling::default(),
            iteration_partition: None,
        }
    }

    pub fn with_scheduling(mut self, scheduling: OperationScheduling) -> Self {
        self.scheduling = scheduling;
        self
    }

    pub fn with_iteration_partition(
        mut self,
        partition: OperationIterationPartition,
    ) -> Result<Self, EngineV2Error> {
        partition.validate()?;
        self.iteration_partition = Some(partition);
        Ok(self)
    }

    fn project_effective_scalars_at(
        &self,
        iteration: u64,
    ) -> Result<(WorkAmount, DurationTick, DurationTick, DurationTick), EngineV2Error> {
        let mut work = self.work;
        let mut duration = self.scheduling.duration;
        let mut task_device_workload = self.scheduling.task_device_workload;
        let mut next_node_workload = self.scheduling.next_node_workload;
        let Some(partition) = self.iteration_partition else {
            return Ok((work, duration, task_device_workload, next_node_workload));
        };
        if iteration >= partition.count {
            return Err(EngineV2Error::ModelValidation(format!(
                "operation iteration {iteration} exceeds partition count {}",
                partition.count
            )));
        }
        if partition.work {
            work = exact_work_part(self.work, partition.count, iteration)?;
        }
        if partition.duration {
            duration = exact_duration_part(self.scheduling.duration, partition.count, iteration)?;
        }
        if partition.task_device_workload {
            task_device_workload = exact_duration_part(
                self.scheduling.task_device_workload,
                partition.count,
                iteration,
            )?;
        }
        if partition.next_node_workload {
            next_node_workload = exact_duration_part(
                self.scheduling.next_node_workload,
                partition.count,
                iteration,
            )?;
        }
        Ok((work, duration, task_device_workload, next_node_workload))
    }

    pub(crate) fn effective_scalars_at(
        &self,
        iteration: u64,
    ) -> Result<(WorkAmount, DurationTick, DurationTick, DurationTick), EngineV2Error> {
        #[cfg(test)]
        if Self::legacy_scalar_projection_control_enabled_for_test() {
            let effective = self.effective_at(iteration)?;
            return Ok((
                effective.work,
                effective.scheduling.duration,
                effective.scheduling.task_device_workload,
                effective.scheduling.next_node_workload,
            ));
        }
        self.project_effective_scalars_at(iteration)
    }

    pub fn effective_at(&self, iteration: u64) -> Result<Self, EngineV2Error> {
        let (work, duration, task_device_workload, next_node_workload) =
            self.project_effective_scalars_at(iteration)?;
        let mut effective = self.clone();
        effective.work = work;
        effective.scheduling.duration = duration;
        effective.scheduling.task_device_workload = task_device_workload;
        effective.scheduling.next_node_workload = next_node_workload;
        effective.iteration_partition = None;
        Ok(effective)
    }

    pub(crate) fn effective_behavior_signature(
        &self,
        iteration: u64,
        context: &ConstructionContext<'_>,
    ) -> Result<Arc<[u8]>, EngineV2Error> {
        let effective = self.effective_at(iteration)?;
        context.build_signature("operation effective behavior signature", |sink| {
            sink.write_bytes(b"OPB1")?;
            sink.write_u128(effective.work.raw())?;
            effective.scheduling.encode_signature(sink)
        })
    }

    pub(super) fn validate(&self) -> Result<(), EngineV2Error> {
        if let Some(partition) = self.iteration_partition {
            partition.validate()?;
        }
        Ok(())
    }
}

fn exact_work_part(
    total: WorkAmount,
    count: u64,
    iteration: u64,
) -> Result<WorkAmount, EngineV2Error> {
    let count = u128::from(count);
    let quotient = total.raw() / count;
    let remainder = total.raw() % count;
    Ok(WorkAmount::new(
        quotient + u128::from(u128::from(iteration) < remainder),
    ))
}

fn exact_duration_part(
    total: DurationTick,
    count: u64,
    iteration: u64,
) -> Result<DurationTick, EngineV2Error> {
    let count = i128::from(count);
    let quotient = total.raw() / count;
    let remainder = total.raw() % count;
    DurationTick::new(quotient + i128::from(i128::from(iteration) < remainder))
}
