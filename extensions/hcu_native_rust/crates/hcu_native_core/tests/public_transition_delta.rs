use hcu_native_core::engine_v2::{BoundaryReason, TransitionDelta};

#[test]
fn public_transition_delta_remains_constructible_with_default_tail() {
    let delta = TransitionDelta {
        boundary: BoundaryReason::Materialization,
        ..TransitionDelta::default()
    };

    assert_eq!(delta.boundary, BoundaryReason::Materialization);
}
