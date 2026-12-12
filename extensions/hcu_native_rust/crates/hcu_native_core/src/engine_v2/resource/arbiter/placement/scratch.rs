use super::super::{
    resource_operation_invariant, Allocation, AllocationMappingEdit, EngineV2Error, ResourceEffect,
    ResourceId,
};
use smallvec::SmallVec;

pub(super) const INLINE_ATOMIC_DEMANDS: usize = 8;
pub(super) type CompactCanonicalDemandOrder = SmallVec<[usize; INLINE_ATOMIC_DEMANDS]>;
pub(super) type InlineDemandResources = SmallVec<[ResourceId; INLINE_ATOMIC_DEMANDS]>;
pub(super) type PlannedAdmissionParts = (
    Vec<Allocation>,
    Vec<ResourceEffect>,
    Vec<AllocationMappingEdit>,
);

pub(super) enum CanonicalDemandOrder {
    Compact(CompactCanonicalDemandOrder),
    #[cfg(test)]
    Legacy(Vec<usize>),
}

impl AsRef<[usize]> for CanonicalDemandOrder {
    fn as_ref(&self) -> &[usize] {
        match self {
            Self::Compact(order) => order,
            #[cfg(test)]
            Self::Legacy(order) => order,
        }
    }
}

pub(super) struct PlannedAdmissionOutput {
    allocation: Allocation,
    effect: ResourceEffect,
    mapping: AllocationMappingEdit,
}

pub(super) enum PlannedAdmissionOutputs {
    Ordered {
        allocations: Vec<Allocation>,
        effects: Vec<ResourceEffect>,
        mappings: Vec<AllocationMappingEdit>,
    },
    Indexed(Vec<Option<PlannedAdmissionOutput>>),
    #[cfg(test)]
    Legacy {
        allocations: Vec<Option<Allocation>>,
        effects: Vec<Option<ResourceEffect>>,
        mappings: Vec<Option<AllocationMappingEdit>>,
    },
}

impl PlannedAdmissionOutputs {
    pub(super) fn new(demand_count: usize, canonical: &[usize]) -> Self {
        #[cfg(test)]
        if compact_admission_planner_control_enabled() {
            return Self::Legacy {
                allocations: (0..demand_count).map(|_| None).collect(),
                effects: (0..demand_count).map(|_| None).collect(),
                mappings: (0..demand_count).map(|_| None).collect(),
            };
        }
        if canonical.iter().copied().eq(0..demand_count) {
            Self::Ordered {
                allocations: Vec::with_capacity(demand_count),
                effects: Vec::with_capacity(demand_count),
                mappings: Vec::with_capacity(demand_count),
            }
        } else {
            Self::Indexed((0..demand_count).map(|_| None).collect())
        }
    }

    pub(super) fn insert(
        &mut self,
        index: usize,
        allocation: Allocation,
        effect: ResourceEffect,
        mapping: AllocationMappingEdit,
    ) {
        match self {
            Self::Ordered {
                allocations,
                effects,
                mappings,
            } => {
                allocations.push(allocation);
                effects.push(effect);
                mappings.push(mapping);
            }
            Self::Indexed(outputs) => {
                outputs[index] = Some(PlannedAdmissionOutput {
                    allocation,
                    effect,
                    mapping,
                });
            }
            #[cfg(test)]
            Self::Legacy {
                allocations,
                effects,
                mappings,
            } => {
                allocations[index] = Some(allocation);
                effects[index] = Some(effect);
                mappings[index] = Some(mapping);
            }
        }
    }

    pub(super) fn finish(
        self,
        demand_count: usize,
    ) -> Result<PlannedAdmissionParts, EngineV2Error> {
        match self {
            Self::Ordered {
                allocations,
                effects,
                mappings,
            } => {
                if allocations.len() != demand_count
                    || effects.len() != demand_count
                    || mappings.len() != demand_count
                {
                    return Err(resource_operation_invariant(
                        "canonical admission omitted an allocation",
                    ));
                }
                Ok((allocations, effects, mappings))
            }
            Self::Indexed(outputs) => {
                let mut allocations = Vec::with_capacity(demand_count);
                let mut effects = Vec::with_capacity(demand_count);
                let mut mappings = Vec::with_capacity(demand_count);
                for output in outputs {
                    let output = output.ok_or_else(|| {
                        resource_operation_invariant("canonical admission omitted an allocation")
                    })?;
                    allocations.push(output.allocation);
                    effects.push(output.effect);
                    mappings.push(output.mapping);
                }
                Ok((allocations, effects, mappings))
            }
            #[cfg(test)]
            Self::Legacy {
                allocations,
                effects,
                mappings,
            } => {
                let allocations = allocations
                    .into_iter()
                    .collect::<Option<Vec<_>>>()
                    .ok_or_else(|| {
                        resource_operation_invariant("canonical admission omitted an allocation")
                    })?;
                let effects = effects
                    .into_iter()
                    .collect::<Option<Vec<_>>>()
                    .ok_or_else(|| {
                        resource_operation_invariant(
                            "canonical admission omitted a resource effect",
                        )
                    })?;
                let mappings = mappings
                    .into_iter()
                    .collect::<Option<Vec<_>>>()
                    .ok_or_else(|| {
                        resource_operation_invariant(
                            "canonical admission omitted an allocation mapping",
                        )
                    })?;
                Ok((allocations, effects, mappings))
            }
        }
    }
}

#[cfg(test)]
pub(super) fn compact_admission_planner_control_enabled() -> bool {
    use std::sync::OnceLock;

    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("HYBRIDQC_TEST_COMPACT_ADMISSION_PLANNER_CONTROL")
            .is_some_and(|value| value == "1")
    })
}
