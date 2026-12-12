mod admission;
mod completion;
mod delta;
mod materialization;
mod projected;
mod resource_advance;
mod resources;
mod structural;

#[cfg(test)]
fn planner_issued_shadow_validation_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        !std::env::var_os("HYBRIDQC_TEST_PLANNER_ISSUED_NO_SHADOW")
            .is_some_and(|value| value == "1")
    })
}

#[cfg(test)]
pub(in crate::engine_v2) fn warm_planner_issued_shadow_validation_for_test() {
    let _ = planner_issued_shadow_validation_enabled();
}
