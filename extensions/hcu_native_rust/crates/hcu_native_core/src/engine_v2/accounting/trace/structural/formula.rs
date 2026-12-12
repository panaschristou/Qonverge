use super::{
    trace_invariant, AllocationId, EngineV2Error, LaneId, ResourceId, RouteLinkId,
    StructuralTraceAllocationFormula, StructuralTraceLaneFormula,
};

impl StructuralTraceLaneFormula {
    pub(crate) fn new(
        allocation_prefix: u64,
        allocation_count: u64,
        allocation: Option<StructuralTraceAllocationFormula>,
    ) -> Result<Self, EngineV2Error> {
        if allocation.is_some()
            != (allocation_count > 0
                || allocation
                    .as_ref()
                    .is_some_and(|allocation| allocation.retained_allocation.is_some()))
        {
            return Err(trace_invariant(
                "structural trace lane allocation formula is inconsistent",
            ));
        }
        Ok(Self {
            allocation_prefix,
            allocation_count,
            allocation,
        })
    }
}

impl StructuralTraceAllocationFormula {
    pub(crate) fn new(
        resource: ResourceId,
        resource_label: String,
        lane: Option<LaneId>,
        route_path: Vec<RouteLinkId>,
        capacity_units: u128,
        capacity_scale: u128,
    ) -> Result<Self, EngineV2Error> {
        if resource_label.is_empty() || capacity_scale == 0 {
            return Err(trace_invariant(
                "structural trace allocation requires a resource label and capacity scale",
            ));
        }
        Ok(Self {
            retained_allocation: None,
            resource,
            resource_label,
            lane,
            route_path: route_path.into(),
            capacity_units,
            capacity_scale,
        })
    }

    pub(crate) fn retained(
        allocation: AllocationId,
        resource: ResourceId,
        resource_label: String,
        lane: Option<LaneId>,
        route_path: Vec<RouteLinkId>,
        capacity_units: u128,
        capacity_scale: u128,
    ) -> Result<Self, EngineV2Error> {
        let mut formula = Self::new(
            resource,
            resource_label,
            lane,
            route_path,
            capacity_units,
            capacity_scale,
        )?;
        formula.retained_allocation = Some(allocation);
        Ok(formula)
    }
}
