#[cfg(test)]
use super::liveness;

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct AdmissionIntentCacheFootprint {
    pub(super) attempts: u64,
    pub(super) hits: u64,
    pub(super) stores: u64,
    pub(super) restores: u64,
    pub(super) stale_entries: u64,
    pub(super) missing_runtime: u64,
    pub(super) missing_ready: u64,
    pub(super) non_operation: u64,
    pub(super) transfer: u64,
    pub(super) acquire: u64,
    pub(super) release: u64,
    pub(super) other_template: u64,
    pub(super) dynamic_eligibility: u64,
    pub(super) non_service: u64,
    pub(super) batch: u64,
    pub(super) empty_demands: u64,
    pub(super) guarded: u64,
    pub(super) binding_mismatch: u64,
    pub(super) behavior_hits: u64,
    pub(super) behavior_stores: u64,
    pub(super) behavior_stale: u64,
}

#[cfg(test)]
impl AdmissionIntentCacheFootprint {
    const fn telemetry(self) -> [u64; 21] {
        [
            self.attempts,
            self.hits,
            self.stores,
            self.restores,
            self.stale_entries,
            self.missing_runtime,
            self.missing_ready,
            self.non_operation,
            self.transfer,
            self.acquire,
            self.release,
            self.other_template,
            self.dynamic_eligibility,
            self.non_service,
            self.batch,
            self.empty_demands,
            self.guarded,
            self.binding_mismatch,
            self.behavior_hits,
            self.behavior_stores,
            self.behavior_stale,
        ]
    }
}

#[cfg(test)]
thread_local! {
    static CANDIDATE_PROJECTION_TRACKING: std::cell::Cell<bool> =
        const { std::cell::Cell::new(true) };
    pub(super) static CANDIDATE_PROJECTION_COUNT: std::cell::Cell<u64> = const {
        std::cell::Cell::new(0)
    };
    pub(super) static ADMISSION_INTENT_PREPARATION_COUNT: std::cell::Cell<u64> = const {
        std::cell::Cell::new(0)
    };
    static ADMISSION_INTENT_CACHE_FOOTPRINT: std::cell::Cell<AdmissionIntentCacheFootprint> =
        const { std::cell::Cell::new(AdmissionIntentCacheFootprint {
            attempts: 0,
            hits: 0,
            stores: 0,
            restores: 0,
            stale_entries: 0,
            missing_runtime: 0,
            missing_ready: 0,
            non_operation: 0,
            transfer: 0,
            acquire: 0,
            release: 0,
            other_template: 0,
            dynamic_eligibility: 0,
            non_service: 0,
            batch: 0,
            empty_demands: 0,
            guarded: 0,
            binding_mismatch: 0,
            behavior_hits: 0,
            behavior_stores: 0,
            behavior_stale: 0,
        }) };
    static LEGACY_ADMISSION_CANDIDATE_REPROJECTION_CONTROL: std::cell::Cell<bool> = const {
        std::cell::Cell::new(false)
    };
    static LEGACY_ADMISSION_INTENT_CACHE_CONTROL: std::cell::Cell<bool> = const {
        std::cell::Cell::new(false)
    };
    static LEGACY_ADMISSION_BEHAVIOR_CACHE_CONTROL: std::cell::Cell<bool> = const {
        std::cell::Cell::new(false)
    };
}

#[cfg(test)]
pub(in crate::engine_v2) fn set_candidate_projection_tracking_for_test(enabled: bool) {
    CANDIDATE_PROJECTION_TRACKING.set(enabled);
}

#[cfg(test)]
pub(super) fn candidate_projection_tracking_enabled_for_test() -> bool {
    CANDIDATE_PROJECTION_TRACKING.get()
}

#[cfg(test)]
pub(in crate::engine_v2) fn reset_candidate_projection_count_for_test() {
    CANDIDATE_PROJECTION_COUNT.set(0);
}

#[cfg(test)]
pub(in crate::engine_v2) fn candidate_projection_count_for_test() -> u64 {
    CANDIDATE_PROJECTION_COUNT.get()
}

#[cfg(test)]
pub(in crate::engine_v2) fn reset_admission_intent_preparation_count_for_test() {
    ADMISSION_INTENT_PREPARATION_COUNT.set(0);
    ADMISSION_INTENT_CACHE_FOOTPRINT.set(AdmissionIntentCacheFootprint::default());
}

#[cfg(test)]
pub(in crate::engine_v2) fn admission_intent_preparation_count_for_test() -> u64 {
    ADMISSION_INTENT_PREPARATION_COUNT.get()
}

#[cfg(test)]
pub(super) fn admission_intent_cache_footprint_for_test() -> AdmissionIntentCacheFootprint {
    ADMISSION_INTENT_CACHE_FOOTPRINT.get()
}

#[cfg(test)]
pub(in crate::engine_v2) fn admission_intent_cache_telemetry_for_test() -> [u64; 21] {
    admission_intent_cache_footprint_for_test().telemetry()
}

#[cfg(test)]
pub(super) fn record_admission_intent_cache_footprint(
    update: impl FnOnce(&mut AdmissionIntentCacheFootprint),
) {
    ADMISSION_INTENT_CACHE_FOOTPRINT.with(|cell| {
        let mut footprint = cell.get();
        update(&mut footprint);
        cell.set(footprint);
    });
}

#[cfg(test)]
pub(super) fn legacy_admission_candidate_reprojection_control_enabled() -> bool {
    LEGACY_ADMISSION_CANDIDATE_REPROJECTION_CONTROL.get()
}

#[cfg(test)]
pub(super) fn legacy_admission_intent_cache_control_enabled() -> bool {
    LEGACY_ADMISSION_INTENT_CACHE_CONTROL.get()
}

#[cfg(test)]
pub(super) fn legacy_admission_behavior_cache_control_enabled() -> bool {
    LEGACY_ADMISSION_BEHAVIOR_CACHE_CONTROL.get()
}

#[cfg(test)]
pub(in crate::engine_v2) fn set_legacy_admission_candidate_reprojection_control_for_test(
    enabled: bool,
) {
    LEGACY_ADMISSION_CANDIDATE_REPROJECTION_CONTROL.set(enabled);
}

#[cfg(test)]
pub(in crate::engine_v2) fn set_legacy_admission_intent_cache_control_for_test(enabled: bool) {
    LEGACY_ADMISSION_INTENT_CACHE_CONTROL.set(enabled);
}

#[cfg(test)]
pub(in crate::engine_v2) fn set_legacy_admission_behavior_cache_control_for_test(enabled: bool) {
    LEGACY_ADMISSION_BEHAVIOR_CACHE_CONTROL.set(enabled);
}

#[cfg(test)]
pub(in crate::engine_v2::scheduler::kernel) fn set_compact_admission_liveness_control_for_test(
    enabled: bool,
) {
    liveness::set_compact_admission_liveness_control(enabled);
}
