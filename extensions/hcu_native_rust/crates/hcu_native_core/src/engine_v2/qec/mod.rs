//! Stateful QEC process, window, retry, routing, and fault transducers.
//!
//! # Owns
//!
//! QEC profiles and timings, process and decode-window state, lane progress,
//! buffer-token ownership, retry and routing rules, fault actions, and keyed
//! detection draws.
//!
//! # Depends on
//!
//! `foundation` primitives and resource contracts used to describe controller,
//! decoder, buffer, and link demand.
//!
//! # Does not own
//!
//! Global event ordering, resource arbitration, program materialization,
//! scheduler policy, accounting projection, or resource admission.
//!
//! # Extension points
//!
//! Define protocol state in `process` or `window`, immutable configuration in
//! `profile` or `params`, faults in `fault`, and per-round execution
//! in the process state. Every transition produces reversible edits and
//! preserves the random key used by each round.

mod fault;
mod grounding;
mod interval;
mod ownership;
pub(crate) mod params;
mod process;
mod profile;
mod retry;
mod routing;
mod window;

pub use fault::{
    FaultAction, QecDecodeRequest, QecDetectionDrawKindV1, QecDetectionDrawV1, QecDetectionState,
    QecFaultPolicy, QecRoundDetection, QecRoundRandomKeyV1, QEC_DETECTION_RANDOM_STREAM_V1,
};
pub use ownership::{QecBufferToken, QecBufferTokenEdit, QecBufferTokenKey, QecBufferTokenRole};
pub(in crate::engine_v2) use process::PreparedQecProcessEdit;
pub(crate) use process::QecProgramAuthority;
pub use process::{
    DecoderWarmState, QecPhase, QecProcessEdit, QecProcessState, QecProcessTemplate, QecStore,
    QecTransitionKind,
};
pub use profile::{QecBinding, QecBufferBinding, QecCodeGeometry, QecProfile, QecTiming};
pub use retry::{RetryLockPolicy, RetryPolicy, RetryScope};
pub use window::{
    DecodeWindow, DecodeWindowStatus, QecAppliedRound, QecWindowKey, QecWindowState,
    QecWindowStreamId, WindowAdmission, WindowBoundaryPolicy, WindowPolicy,
};
