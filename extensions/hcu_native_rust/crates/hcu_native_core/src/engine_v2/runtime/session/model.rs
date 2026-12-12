//! Live-session result and bounded continuation models.

use crate::api::NativeSessionStep;
use crate::engine_v2::foundation::time::Tick;
use crate::engine_v2::scheduler::delta::TransitionDelta;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SessionStep {
    logical_boundaries: u64,
    boundary_ordinal: u64,
    now: Tick,
    terminal: bool,
}

impl SessionStep {
    pub(super) const fn new(
        logical_boundaries: u64,
        boundary_ordinal: u64,
        now: Tick,
        terminal: bool,
    ) -> Self {
        Self {
            logical_boundaries,
            boundary_ordinal,
            now,
            terminal,
        }
    }

    pub const fn logical_boundaries(self) -> u64 {
        self.logical_boundaries
    }

    pub const fn boundary_ordinal(self) -> u64 {
        self.boundary_ordinal
    }

    pub const fn tick(self) -> Tick {
        self.now
    }

    pub const fn terminal(self) -> bool {
        self.terminal
    }
}

impl From<SessionStep> for NativeSessionStep {
    fn from(step: SessionStep) -> Self {
        Self {
            schema: "hybridqc.session_step.v1".to_string(),
            logical_boundaries: step.logical_boundaries,
            boundary_ordinal: step.boundary_ordinal,
            tick: step.now.raw().to_string(),
            tick_seconds: step.now.to_seconds(),
            terminal: step.terminal,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PartialBoundaryContinuation {
    pub(super) at: Tick,
    pub(super) canonical_resident_objects: u64,
    pub(super) remaining: Vec<TransitionDelta>,
}
