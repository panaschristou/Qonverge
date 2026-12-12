//! Event-driven sessions and deterministic observation replay.

mod archive;
mod executor;
mod native_diagnostics;
mod observation;
mod progress;
mod session;

pub use crate::engine_v2::scheduler::Diagnostics;
pub use archive::{
    ObservationArchive, ObservationArchiveOptions, ObservationMetrics, ObservationRange,
    SegmentIndexEntry,
};
pub(in crate::engine_v2) use executor::execute;
pub use observation::{ObservationPosition, ObservationTarget, SessionStop};
pub use session::{SessionStep, SimulationSession};

#[cfg(test)]
#[path = "../tests/runtime/session.rs"]
mod session_tests;

#[cfg(test)]
#[path = "../tests/runtime/observation.rs"]
mod observation_tests;

#[cfg(test)]
#[path = "../tests/runtime/archive.rs"]
mod archive_tests;
