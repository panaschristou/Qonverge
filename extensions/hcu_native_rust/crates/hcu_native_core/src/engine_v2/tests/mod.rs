use super::foundation::limits::{ConstructionContext, MaterializationLimits};
use super::ir::structural::{self as structural_formula, StructuralFamilyKey};
use super::scheduler::state;
use super::workload::structural::{
    completion_locus, family as structural_family, recurrence as structural_recurrence,
    resource_behavior,
};
use super::*;

#[path = "foundation/ordered.rs"]
mod ordered_foundation_tests;

#[path = "workload/structural/resource_behavior.rs"]
mod resource_behavior_tests;
#[path = "workload/structural/family.rs"]
pub(crate) mod structural_family_tests;
#[path = "workload/structural/promotion.rs"]
mod structural_promotion_tests;
#[path = "workload/structural/source.rs"]
pub(crate) mod structural_source_tests;

#[path = "scheduler/kernel/cases/mod.rs"]
mod kernel_cases;
#[path = "ir/lowering/cases/mod.rs"]
mod lowering_cases;
#[path = "qec/cases/mod.rs"]
mod qec_cases;

#[path = "support/engine/mod.rs"]
mod fixtures;

pub(in crate::engine_v2) fn every_same_tick_phase_for_runtime_test() -> SchedulerState {
    fixtures::every_same_tick_phase()
}

pub(in crate::engine_v2) fn qec_runtime_observation_fixture(
) -> (crate::api::NativeConfig, Vec<crate::api::NativeJobSpec>) {
    qec_cases::runtime_observation_fixture()
}
