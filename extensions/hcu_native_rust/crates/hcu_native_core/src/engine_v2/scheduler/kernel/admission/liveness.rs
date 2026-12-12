use std::collections::BTreeSet;

use smallvec::SmallVec;

use super::{admission_order_invariant, AdmissionCandidate, EngineV2Error, InstanceId};

pub(super) const INLINE_ADMISSION_LIVENESS: usize = 8;

pub(super) enum AdmissionLiveness {
    Inline(SmallVec<[InstanceId; INLINE_ADMISSION_LIVENESS]>),
    Tree(BTreeSet<InstanceId>),
}

impl AdmissionLiveness {
    pub(super) fn new(candidates: &[AdmissionCandidate]) -> Result<Self, EngineV2Error> {
        #[cfg(test)]
        if compact_admission_liveness_control_enabled() {
            return Self::tree(candidates);
        }
        if candidates.len() > INLINE_ADMISSION_LIVENESS {
            return Self::tree(candidates);
        }
        let mut live = SmallVec::new();
        for candidate in candidates {
            let instance = candidate.candidate.instance;
            if live.contains(&instance) {
                return Err(admission_order_invariant(
                    "ready population contains duplicate candidate identities",
                ));
            }
            live.push(instance);
        }
        Ok(Self::Inline(live))
    }

    fn tree(candidates: &[AdmissionCandidate]) -> Result<Self, EngineV2Error> {
        let live = candidates
            .iter()
            .map(|candidate| candidate.candidate.instance)
            .collect::<BTreeSet<_>>();
        if live.len() != candidates.len() {
            return Err(admission_order_invariant(
                "ready population contains duplicate candidate identities",
            ));
        }
        Ok(Self::Tree(live))
    }

    pub(super) fn contains(&self, instance: &InstanceId) -> bool {
        match self {
            Self::Inline(live) => live.contains(instance),
            Self::Tree(live) => live.contains(instance),
        }
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Inline(live) => live.len(),
            Self::Tree(live) => live.len(),
        }
    }

    pub(super) fn remove(&mut self, instance: &InstanceId) -> bool {
        match self {
            Self::Inline(live) => {
                let Some(index) = live.iter().position(|candidate| candidate == instance) else {
                    return false;
                };
                live.remove(index);
                true
            }
            Self::Tree(live) => live.remove(instance),
        }
    }
}

#[cfg(test)]
thread_local! {
    static COMPACT_ADMISSION_LIVENESS_CONTROL: std::cell::Cell<bool> =
        std::cell::Cell::new(
            std::env::var_os("HYBRIDQC_TEST_COMPACT_ADMISSION_LIVENESS_CONTROL")
                .is_some_and(|value| value == "1"),
        );
}

#[cfg(test)]
fn compact_admission_liveness_control_enabled() -> bool {
    COMPACT_ADMISSION_LIVENESS_CONTROL.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(super) fn set_compact_admission_liveness_control(enabled: bool) {
    COMPACT_ADMISSION_LIVENESS_CONTROL.with(|control| control.set(enabled));
}
