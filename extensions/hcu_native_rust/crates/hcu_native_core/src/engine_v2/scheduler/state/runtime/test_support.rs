use super::{PreflightedStateDelta, SchedulerState};
use std::sync::OnceLock;

#[cfg(test)]
thread_local! {
    static LEGACY_OWNERSHIP_PRESENCE_CONTROL: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(in crate::engine_v2) fn set_legacy_ownership_presence_control_for_test(enabled: bool) {
    LEGACY_OWNERSHIP_PRESENCE_CONTROL.with(|control| control.set(enabled));
}

#[cfg(test)]
pub(super) fn legacy_ownership_presence_control_enabled() -> bool {
    LEGACY_OWNERSHIP_PRESENCE_CONTROL.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(super) fn production_commit_ablation_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("HYBRIDQC_TEST_PRODUCTION_DELTA_COMMIT").is_some_and(|value| value == "1")
    })
}

#[cfg(test)]
pub(super) struct CheckedTapePlan {
    pub(super) state_delta: PreflightedStateDelta,
    pub(super) dense_plan: crate::engine_v2::scheduler::executor::DenseDeltaPlan,
}

#[cfg(test)]
pub(in crate::engine_v2) struct PreflightedKernelDeltaForTest(pub(super) PreflightedStateDelta);

impl SchedulerState {
    #[cfg(test)]
    pub(in crate::engine_v2) fn reset_map_commit_allocation_profile_for_test() {
        super::super::edit_projection::reset_map_commit_allocation_profile();
    }

    #[cfg(test)]
    pub(in crate::engine_v2) fn map_commit_allocation_profile_for_test() -> Vec<(
        &'static str,
        super::super::edit_projection::MapCommitAllocationProfile,
    )> {
        super::super::edit_projection::map_commit_allocation_profile()
    }
}

#[cfg(test)]
pub(super) type PreflightedKernelCommitProfile = ([u128; 4], [u64; 4], [u64; 4]);
