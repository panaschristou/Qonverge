const SUPPORTED_PUBLIC_PATHS: &[&str] = &[
    "hcu_native_core::api::*",
    "hcu_native_core::engine_v2::*",
    "hcu_native_core::ingress::*",
    "hcu_native_core::ingress::raw_jobs::*",
];

#[test]
fn supported_public_path_manifest_is_explicit_and_unique() {
    let paths = SUPPORTED_PUBLIC_PATHS
        .iter()
        .copied()
        .collect::<std::collections::BTreeSet<_>>();

    assert_eq!(paths.len(), SUPPORTED_PUBLIC_PATHS.len());
    assert_eq!(
        paths,
        std::collections::BTreeSet::from([
            "hcu_native_core::api::*",
            "hcu_native_core::engine_v2::*",
            "hcu_native_core::ingress::*",
            "hcu_native_core::ingress::raw_jobs::*",
        ]),
    );
}

#[test]
fn canonical_entry_points_type_check() {
    let _: fn(
        hcu_native_core::api::NativeConfig,
        Vec<hcu_native_core::api::NativeJobSpec>,
    ) -> Result<
        hcu_native_core::api::NativeSummary,
        hcu_native_core::engine_v2::EngineV2Error,
    > = hcu_native_core::engine_v2::simulate_once;

    let _: fn(&str, &str) -> Result<String, hcu_native_core::ingress::IngressError> =
        hcu_native_core::ingress::simulate_once_from_json;

    let _: fn(
        &hcu_native_core::api::NativeConfig,
        Vec<hcu_native_core::api::RawJobSpec>,
    ) -> Result<Vec<hcu_native_core::api::NativeJobSpec>, String> =
        hcu_native_core::ingress::raw_jobs::lower_raw_jobs;
}

#[test]
fn canonical_v2_public_types_remain_available() {
    let _: Option<hcu_native_core::engine_v2::SchedulerState> = None;
    let _: Option<hcu_native_core::engine_v2::TransitionDelta> = None;
    let _: Option<hcu_native_core::engine_v2::EventFrontier> = None;
    let _: Option<hcu_native_core::engine_v2::ResourceCatalog> = None;
    let _: Option<hcu_native_core::engine_v2::QecStore> = None;
    let _: Option<hcu_native_core::engine_v2::AccountingLedger> = None;
    let _: Option<hcu_native_core::engine_v2::Diagnostics> = None;
}
