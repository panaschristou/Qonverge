use crate::engine_v2::{DurationTick, EngineV2Error, Kernel, PolicyKind, QecProfile, WindowPolicy};

use super::fixtures;

#[test]
fn finite_syndrome_backpressure_drains_after_decoder_falls_behind() {
    let mut profile = fixtures::profile(17);
    profile.window = WindowPolicy::new(1, 1, 0).unwrap();
    profile.parallel_windows = 1;
    profile.timing.decode_first = DurationTick::new(5_000).unwrap();
    profile.timing.decode_steady = DurationTick::new(5_000).unwrap();
    assert_qec_drains(profile, 1);
}

#[test]
fn syndrome_buffer_must_hold_one_complete_decode_window() {
    let mut profile = fixtures::profile(17);
    profile.window = WindowPolicy::new(17, 12, 3).unwrap();

    let error = profile.validate().unwrap_err();

    assert!(matches!(
        error,
        EngineV2Error::ModelValidation(message)
            if message.contains("syndrome buffer") && message.contains("decode window")
    ));
}

fn assert_qec_drains(profile: QecProfile, decoder_lanes: u16) {
    let (mut state, _process) = fixtures::kernel_state_with_profile(profile, decoder_lanes);
    state.policy.kind = PolicyKind::Hoba;

    for _ in 0..4_096 {
        let Some(boundary) = Kernel::peek_next_boundary(&state) else {
            break;
        };
        Kernel::apply_boundary_forced_scalar_for_test(&mut state, boundary).unwrap();
    }

    let live = state
        .instances
        .0
        .values()
        .filter(|instance| !instance.status.is_terminal())
        .map(|instance| {
            (
                instance.id,
                instance.template,
                instance.identity.iteration,
                instance.status,
                state
                    .qec
                    .phase_ready(&state.program, &instance.identity)
                    .unwrap(),
            )
        })
        .collect::<Vec<_>>();
    let terminal = state.events.is_empty()
        && state.ready.0.is_empty()
        && state.running.0.is_empty()
        && state.resources.allocation_count() == 0
        && state
            .instances
            .0
            .values()
            .all(|instance| instance.status.is_terminal())
        && state.cursors.0.values().all(|cursor| cursor.is_complete());
    assert!(
        terminal,
        "finite-buffer QEC stalled: live={live:?}, ready={}, running={}, allocations={}",
        state.ready.0.len(),
        state.running.0.len(),
        state.resources.allocation_count(),
    );
}
