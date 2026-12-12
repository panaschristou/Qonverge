//! Exact QEC process state machine and edit authority.
//!
//! State evolution, immutable template bindings, edit validation, and store commits are separate
//! owners. A [`QecProcessEdit`] is recomputed from immutable program authority before commit, so
//! retries, detection evidence, decoder lanes, and window progress remain failure atomic.

use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::Arc;

use super::super::foundation::{
    DurationTick, EngineV2Error, JobId, LaneId, LogicalOpId, TemplateId, TokenId,
};
use super::profile::QecProfile;
use super::{
    FaultAction, QecBufferToken, QecBufferTokenKey, QecDecodeRequest, QecDetectionState,
    QecRoundDetection, QecWindowKey, QecWindowState, QecWindowStreamId, RetryScope,
};

mod edit;
mod helpers;
mod lanes;
mod state;
mod store;

use helpers::{
    checked_increment, detection_state_error, noncanonical_identity_error, phase_order_error,
    usize_from_u64,
};

#[cfg(not(test))]
#[derive(Clone, Debug, Eq, PartialEq)]
struct SharedQecHistory<T>(Arc<T>);

#[cfg(test)]
#[derive(Debug)]
enum SharedQecHistory<T> {
    Shared(Arc<T>),
    Owned(T),
}

#[cfg(test)]
impl<T: Clone> Clone for SharedQecHistory<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Shared(value) => Self::Shared(Arc::clone(value)),
            Self::Owned(value) => Self::Owned(value.clone()),
        }
    }
}

#[cfg(test)]
impl<T: PartialEq> PartialEq for SharedQecHistory<T> {
    fn eq(&self, other: &Self) -> bool {
        self.deref() == other.deref()
    }
}

#[cfg(test)]
impl<T: Eq> Eq for SharedQecHistory<T> {}

impl<T> Deref for SharedQecHistory<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        #[cfg(not(test))]
        {
            &self.0
        }
        #[cfg(test)]
        {
            match self {
                Self::Shared(value) => value,
                Self::Owned(value) => value,
            }
        }
    }
}

impl<T: Clone> SharedQecHistory<T> {
    fn new(value: T) -> Self {
        #[cfg(not(test))]
        {
            Self(Arc::new(value))
        }
        #[cfg(test)]
        {
            if owned_qec_history_control_enabled() {
                Self::Owned(value)
            } else {
                Self::Shared(Arc::new(value))
            }
        }
    }

    fn make_mut(&mut self) -> &mut T {
        #[cfg(not(test))]
        {
            Arc::make_mut(&mut self.0)
        }
        #[cfg(test)]
        {
            match self {
                Self::Shared(value) => Arc::make_mut(value),
                Self::Owned(value) => value,
            }
        }
    }
}

impl<T> SharedQecHistory<T> {
    fn is_same_version(&self, other: &Self) -> bool {
        #[cfg(not(test))]
        {
            Arc::ptr_eq(&self.0, &other.0)
        }
        #[cfg(test)]
        {
            match (self, other) {
                (Self::Shared(left), Self::Shared(right)) => Arc::ptr_eq(left, right),
                (Self::Owned(_), Self::Owned(_))
                | (Self::Shared(_), Self::Owned(_))
                | (Self::Owned(_), Self::Shared(_)) => false,
            }
        }
    }
}

#[cfg(test)]
fn owned_qec_history_control_enabled() -> bool {
    use std::sync::OnceLock;

    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("HYBRIDQC_TEST_QEC_OWNED_HISTORY_CONTROL")
            .is_some_and(|value| value == "1")
    })
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum QecPhase {
    Readout,
    SyndromeTransfer,
    Decode,
    FeedbackTransfer,
    Apply,
    Commit,
}

impl QecPhase {
    pub const fn public_stage(self) -> &'static str {
        match self {
            Self::Readout => "QEC_READOUT",
            Self::SyndromeTransfer => "QEC_SYNDROME_TX",
            Self::Decode => "QEC_DECODE",
            Self::FeedbackTransfer => "QEC_FEEDBACK_TX",
            Self::Apply => "QEC_CTRL_APPLY",
            Self::Commit => "QEC_COMMIT",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum QecTransitionKind {
    Admission,
    Completion,
    Retry,
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum DecoderWarmState {
    #[default]
    Cold,
    Warm,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QecProcessState {
    pub process: TemplateId,
    pub produced: u64,
    pub transferred: u64,
    pub admitted: u64,
    pub decoded: u64,
    pub feedback_transferred: u64,
    pub applied: u64,
    pub committed: u64,
    pub attempt: u32,
    pub warm_state: DecoderWarmState,
    pub detection: QecDetectionState,
    round_detections: SharedQecHistory<BTreeMap<u64, QecRoundDetection>>,
    window: SharedQecHistory<QecWindowState>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QecProcessTemplate {
    pub job: JobId,
    pub rounds: u64,
    pub profile: QecProfile,
    pub dqc_round: TemplateId,
    pub readout: TemplateId,
    pub syndrome_transfer: TemplateId,
    pub decode: TemplateId,
    pub feedback_transfer: TemplateId,
    pub apply: TemplateId,
    pub commit: TemplateId,
    pub producer_round: TemplateId,
    pub producer_stream: TemplateId,
    pub decoder_window: TemplateId,
    pub decoder_stream: TemplateId,
    pub apply_round: TemplateId,
    pub apply_stream: TemplateId,
    pub join: TemplateId,
    pub segment: TemplateId,
    pub root: TemplateId,
}

/// Immutable QEC process authority required by the runtime state machine.
///
/// The concrete executable program lives in the IR domain. Keeping this view
/// QEC-owned prevents runtime transition logic from depending on IR storage.
pub(crate) trait QecProgramAuthority {
    fn qec_process_authority(&self, root: TemplateId) -> Option<&QecProcessTemplate>;

    fn qec_phase_authority(&self, template: TemplateId) -> Option<(TemplateId, QecPhase)>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QecProcessEdit {
    pub job: JobId,
    pub process: TemplateId,
    pub identity: LogicalOpId,
    pub phase: QecPhase,
    pub transition: QecTransitionKind,
    pub retry_attempt: Option<u32>,
    pub decoder_lane: Option<LaneId>,
    pub round_detection: Option<QecRoundDetection>,
    pub decode_request: Option<QecDecodeRequest>,
    pub before: Option<QecProcessState>,
    pub after: Option<QecProcessState>,
}

/// Opaque B2/B5/B11 authority issued by the canonical QEC transition planner.
///
/// The owned edit cannot be mutated through a public `TransitionDelta` before
/// commit. Its program revision and shared endpoint version let sealed
/// admission and completion executors reject stale authority in constant time
/// while the generic public-edit validator remains the fail-closed fallback.
#[derive(Debug)]
pub(in crate::engine_v2) struct PreparedQecProcessEdit {
    edit: QecProcessEdit,
    program_revision: u64,
}

impl PreparedQecProcessEdit {
    pub(in crate::engine_v2) const fn from_canonical_plan(
        edit: QecProcessEdit,
        program_revision: u64,
    ) -> Self {
        Self {
            edit,
            program_revision,
        }
    }

    pub(in crate::engine_v2) const fn edit(&self) -> &QecProcessEdit {
        &self.edit
    }

    pub(in crate::engine_v2) fn into_edit(self) -> QecProcessEdit {
        self.edit
    }

    pub(in crate::engine_v2) const fn program_revision(&self) -> u64 {
        self.program_revision
    }
}

impl QecProcessState {
    fn is_same_planned_version(&self, other: &Self) -> bool {
        self.process == other.process
            && self.produced == other.produced
            && self.transferred == other.transferred
            && self.admitted == other.admitted
            && self.decoded == other.decoded
            && self.feedback_transferred == other.feedback_transferred
            && self.applied == other.applied
            && self.committed == other.committed
            && self.attempt == other.attempt
            && self.warm_state == other.warm_state
            && self.detection == other.detection
            && self
                .round_detections
                .is_same_version(&other.round_detections)
            && self.window.is_same_version(&other.window)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct QecStore {
    pub(super) states: BTreeMap<JobId, QecProcessState>,
    pub(super) buffer_tokens: BTreeMap<QecBufferTokenKey, QecBufferToken>,
}
