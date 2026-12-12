use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::super::foundation::{
    limits::CanonicalSignatureSink, EngineV2Error, JobId, LaneId, TemplateId, TokenId,
};
#[cfg(test)]
use crate::engine_v2::foundation::performance_instrumentation::record_performance_footprint;

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum WindowBoundaryPolicy {
    #[default]
    IncludePartialFinal,
    RequireFullFinal,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct QecWindowStreamId {
    pub job: JobId,
    pub process: TemplateId,
    pub attempt: u32,
}

impl QecWindowStreamId {
    pub const fn new(job: JobId, process: TemplateId, attempt: u32) -> Self {
        Self {
            job,
            process,
            attempt,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct QecWindowKey {
    pub stream: QecWindowStreamId,
    pub generation: u64,
}

impl QecWindowKey {
    pub const fn new(stream: QecWindowStreamId, generation: u64) -> Self {
        Self { stream, generation }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct WindowPolicy {
    pub size: u64,
    pub stride: u64,
    pub commit_delay_rounds: u64,
    pub boundary: WindowBoundaryPolicy,
}

impl WindowPolicy {
    pub fn new(size: u64, stride: u64, commit_delay_rounds: u64) -> Result<Self, EngineV2Error> {
        let policy = Self {
            size,
            stride,
            commit_delay_rounds,
            boundary: WindowBoundaryPolicy::IncludePartialFinal,
        };
        policy.validate_shape()?;
        Ok(policy)
    }

    pub const fn with_boundary(mut self, boundary: WindowBoundaryPolicy) -> Self {
        self.boundary = boundary;
        self
    }

    pub fn validate_for(&self, total_rounds: u64) -> Result<(), EngineV2Error> {
        self.validate_shape()?;
        if total_rounds == 0 {
            return Err(window_model_error(
                "QEC window stream must contain at least one round",
            ));
        }
        let count = self.window_count_unchecked(total_rounds)?;
        if self.boundary == WindowBoundaryPolicy::RequireFullFinal {
            let final_generation = count - 1;
            let first = self.window_start(final_generation)?;
            let nominal_end = first
                .checked_add(self.size)
                .ok_or(EngineV2Error::IdentityOverflow("QEC window end"))?;
            if nominal_end > total_rounds {
                return Err(window_model_error(
                    "QEC strict-final window policy leaves a partial tail",
                ));
            }
        }
        Ok(())
    }

    pub fn window_count(&self, total_rounds: u64) -> Result<u64, EngineV2Error> {
        self.validate_for(total_rounds)?;
        self.window_count_unchecked(total_rounds)
    }

    pub fn decode_window(
        &self,
        stream: QecWindowStreamId,
        generation: u64,
        total_rounds: u64,
    ) -> Result<Option<DecodeWindow>, EngineV2Error> {
        self.validate_for(total_rounds)?;
        if generation >= self.window_count_unchecked(total_rounds)? {
            return Ok(None);
        }
        let (input_first_round, input_end_round_exclusive) =
            self.input_bounds_unchecked(generation, total_rounds)?;
        let (output_first_round, output_end_round_exclusive) =
            self.output_bounds_unchecked(generation, total_rounds)?;
        Ok(Some(DecodeWindow {
            key: QecWindowKey::new(stream, generation),
            input_first_round,
            input_end_round_exclusive,
            output_first_round,
            output_end_round_exclusive,
            syndrome_tokens: Vec::new(),
            feedback_token: None,
            status: DecodeWindowStatus::Collecting,
        }))
    }

    pub fn windows_for_round(
        &self,
        round: u64,
        total_rounds: u64,
    ) -> Result<Vec<u64>, EngineV2Error> {
        self.validate_for(total_rounds)?;
        if round >= total_rounds {
            return Err(window_model_error(
                "QEC round lies outside its window stream",
            ));
        }
        let count = self.window_count_unchecked(total_rounds)?;
        let last = (round / self.stride).min(count - 1);
        let first = if round < self.size {
            0
        } else {
            ceil_div(
                round
                    .checked_add(1)
                    .and_then(|value| value.checked_sub(self.size))
                    .ok_or(EngineV2Error::IdentityOverflow("QEC window membership"))?,
                self.stride,
            )?
        };
        Ok((first..=last).collect())
    }

    pub fn round_frontier(
        &self,
        completed_windows: u64,
        total_rounds: u64,
    ) -> Result<u64, EngineV2Error> {
        let count = self.window_count(total_rounds)?;
        if completed_windows > count {
            return Err(window_invariant_error(
                "QEC window completion frontier exceeds its window count",
            ));
        }
        completed_windows
            .checked_mul(self.stride)
            .map(|frontier| frontier.min(total_rounds))
            .ok_or(EngineV2Error::IdentityOverflow("QEC round frontier"))
    }

    pub fn commit_frontier(
        &self,
        applied_rounds: u64,
        total_rounds: u64,
        final_drain: bool,
    ) -> u64 {
        if final_drain && applied_rounds == total_rounds {
            total_rounds
        } else {
            applied_rounds
                .saturating_sub(self.commit_delay_rounds)
                .min(total_rounds)
        }
    }

    fn validate_shape(&self) -> Result<(), EngineV2Error> {
        if self.size == 0 || self.stride == 0 || self.stride > self.size {
            return Err(window_model_error(
                "QEC windows require positive size and stride <= size",
            ));
        }
        Ok(())
    }

    fn window_count_unchecked(&self, total_rounds: u64) -> Result<u64, EngineV2Error> {
        ceil_div(total_rounds, self.stride)
    }

    fn window_start(&self, generation: u64) -> Result<u64, EngineV2Error> {
        generation
            .checked_mul(self.stride)
            .ok_or(EngineV2Error::IdentityOverflow("QEC window start"))
    }

    fn input_bounds_unchecked(
        &self,
        generation: u64,
        total_rounds: u64,
    ) -> Result<(u64, u64), EngineV2Error> {
        let first = self.window_start(generation)?;
        let end = first
            .checked_add(self.size)
            .ok_or(EngineV2Error::IdentityOverflow("QEC window end"))?
            .min(total_rounds);
        Ok((first, end))
    }

    fn output_bounds_unchecked(
        &self,
        generation: u64,
        total_rounds: u64,
    ) -> Result<(u64, u64), EngineV2Error> {
        let first = self.window_start(generation)?;
        let end = first
            .checked_add(self.stride)
            .ok_or(EngineV2Error::IdentityOverflow("QEC window output end"))?
            .min(total_rounds);
        Ok((first, end))
    }

    pub(crate) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_u64(self.size)?;
        sink.write_u64(self.stride)?;
        sink.write_u64(self.commit_delay_rounds)?;
        sink.write_u8(match self.boundary {
            WindowBoundaryPolicy::IncludePartialFinal => 0,
            WindowBoundaryPolicy::RequireFullFinal => 1,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum DecodeWindowStatus {
    #[default]
    Collecting,
    Ready,
    Decoding {
        lane: LaneId,
    },
    Decoded,
    FeedbackBuffered,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct DecodeWindow {
    pub key: QecWindowKey,
    pub input_first_round: u64,
    pub input_end_round_exclusive: u64,
    pub output_first_round: u64,
    pub output_end_round_exclusive: u64,
    pub syndrome_tokens: Vec<TokenId>,
    pub feedback_token: Option<TokenId>,
    pub status: DecodeWindowStatus,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WindowAdmission {
    pub key: QecWindowKey,
    pub lane: LaneId,
    pub decoder_was_warm: bool,
    pub required_syndromes: Vec<TokenId>,
    pub released_syndromes: Vec<TokenId>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct QecAppliedRound {
    pub round: u64,
    pub released_feedback: Option<TokenId>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SyndromeToken {
    token: TokenId,
    remaining_windows: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct WindowCompletionFrontier {
    contiguous: u64,
    out_of_order: BTreeSet<u64>,
}

impl WindowCompletionFrontier {
    fn mark(&mut self, generation: u64, window_count: u64) -> Result<(), EngineV2Error> {
        if generation >= window_count
            || generation < self.contiguous
            || !self.out_of_order.insert(generation)
        {
            return Err(window_invariant_error(
                "QEC window transition repeats or exceeds its canonical frontier",
            ));
        }
        while self.out_of_order.remove(&self.contiguous) {
            self.contiguous = checked_increment(self.contiguous, "QEC window frontier")?;
        }
        Ok(())
    }

    fn contains(&self, generation: u64) -> bool {
        generation < self.contiguous || self.out_of_order.contains(&generation)
    }

    fn encode_signature(&self, sink: &mut dyn CanonicalSignatureSink) -> Result<(), EngineV2Error> {
        sink.write_u64(self.contiguous)?;
        sink.write_len(self.out_of_order.len(), "QEC out-of-order frontier")?;
        for generation in &self.out_of_order {
            sink.write_u64(*generation)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QecWindowState {
    stream: QecWindowStreamId,
    policy: WindowPolicy,
    total_rounds: u64,
    window_count: u64,
    transferred: u64,
    admitted: u64,
    decoded: u64,
    feedback_transferred: u64,
    applied: u64,
    committed: u64,
    next_window_to_open: u64,
    syndrome_tokens: BTreeMap<u64, SyndromeToken>,
    active_token_ids: BTreeSet<TokenId>,
    ready_windows: VecDeque<QecWindowKey>,
    windows: BTreeMap<QecWindowKey, DecodeWindow>,
    warm_lanes: BTreeSet<LaneId>,
    admitted_windows: WindowCompletionFrontier,
    decoded_windows: WindowCompletionFrontier,
    feedback_windows: WindowCompletionFrontier,
}

impl QecWindowState {
    pub fn new(
        stream: QecWindowStreamId,
        total_rounds: u64,
        policy: WindowPolicy,
    ) -> Result<Self, EngineV2Error> {
        policy.validate_for(total_rounds)?;
        let state = Self {
            stream,
            window_count: policy.window_count(total_rounds)?,
            policy,
            total_rounds,
            transferred: 0,
            admitted: 0,
            decoded: 0,
            feedback_transferred: 0,
            applied: 0,
            committed: 0,
            next_window_to_open: 0,
            syndrome_tokens: BTreeMap::new(),
            active_token_ids: BTreeSet::new(),
            ready_windows: VecDeque::new(),
            windows: BTreeMap::new(),
            warm_lanes: BTreeSet::new(),
            admitted_windows: WindowCompletionFrontier::default(),
            decoded_windows: WindowCompletionFrontier::default(),
            feedback_windows: WindowCompletionFrontier::default(),
        };
        state.validate()?;
        Ok(state)
    }

    pub const fn stream(&self) -> QecWindowStreamId {
        self.stream
    }

    pub const fn policy(&self) -> &WindowPolicy {
        &self.policy
    }

    pub const fn total_rounds(&self) -> u64 {
        self.total_rounds
    }

    pub const fn transferred(&self) -> u64 {
        self.transferred
    }

    pub const fn admitted(&self) -> u64 {
        self.admitted
    }

    pub const fn decoded(&self) -> u64 {
        self.decoded
    }

    pub const fn feedback_transferred(&self) -> u64 {
        self.feedback_transferred
    }

    pub const fn applied(&self) -> u64 {
        self.applied
    }

    pub const fn committed(&self) -> u64 {
        self.committed
    }

    pub(crate) fn contains_active_token(&self, token: TokenId) -> bool {
        self.active_token_ids.contains(&token)
    }

    pub const fn window_count(&self) -> u64 {
        self.window_count
    }

    pub(super) const fn next_window_to_open(&self) -> u64 {
        self.next_window_to_open
    }

    pub(crate) fn was_window_admitted(&self, generation: u64) -> bool {
        generation < self.window_count && self.admitted_windows.contains(generation)
    }

    pub(crate) fn detection_retention_frontier(&self) -> u64 {
        if self.applied == self.total_rounds {
            self.total_rounds
        } else {
            self.applied - (self.applied % self.policy.stride)
        }
    }

    pub fn is_window_ready(&self, generation: u64) -> bool {
        let key = QecWindowKey::new(self.stream, generation);
        self.windows.get(&key).map(|window| window.status) == Some(DecodeWindowStatus::Ready)
            && self.ready_windows.contains(&key)
    }

    pub fn is_window_decoded(&self, generation: u64) -> bool {
        let key = QecWindowKey::new(self.stream, generation);
        self.windows.get(&key).map(|window| window.status) == Some(DecodeWindowStatus::Decoded)
    }

    pub fn decoding_lane(&self, generation: u64) -> Option<LaneId> {
        let key = QecWindowKey::new(self.stream, generation);
        let DecodeWindowStatus::Decoding { lane } = self.windows.get(&key)?.status else {
            return None;
        };
        Some(lane)
    }

    pub fn decoder_lane_is_warm(&self, lane: LaneId) -> bool {
        self.warm_lanes.contains(&lane)
    }

    pub(crate) fn first_available_decoder_lane(
        &self,
        lane_count: u32,
    ) -> Result<LaneId, EngineV2Error> {
        let active = self
            .windows
            .values()
            .filter_map(|window| match window.status {
                DecodeWindowStatus::Decoding { lane } => Some(lane),
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        for ordinal in 0..lane_count {
            let lane = LaneId(u16::try_from(ordinal).map_err(|_| {
                window_invariant_error("QEC virtual decoder lane exceeds LaneId capacity")
            })?);
            if !active.contains(&lane) {
                return Ok(lane);
            }
        }
        Err(window_invariant_error(
            "QEC decode has no available virtual decoder lane",
        ))
    }

    pub fn can_apply_round(&self, round: u64) -> bool {
        round == self.applied && self.applied < self.feedback_transferred
    }

    pub fn can_commit_round(&self, round: u64) -> bool {
        let eligible =
            self.policy
                .commit_frontier(self.applied, self.total_rounds, self.is_fully_drained());
        round == self.committed && self.committed < eligible
    }

    pub fn active_decoder_count(&self) -> usize {
        self.windows
            .values()
            .filter(|window| matches!(window.status, DecodeWindowStatus::Decoding { .. }))
            .count()
    }

    pub fn active_window_count(&self) -> usize {
        self.windows.len()
    }

    pub fn decoding_window(&self) -> Option<(QecWindowKey, LaneId)> {
        let mut matches = self.windows.values().filter_map(|window| {
            let DecodeWindowStatus::Decoding { lane } = window.status else {
                return None;
            };
            Some((window.key, lane))
        });
        let only = matches.next()?;
        matches.next().is_none().then_some(only)
    }

    pub fn next_decoded_window(&self) -> Option<QecWindowKey> {
        self.windows
            .values()
            .find(|window| window.status == DecodeWindowStatus::Decoded)
            .map(|window| window.key)
    }

    pub fn syndrome_token_count(&self) -> usize {
        self.syndrome_tokens.len()
    }

    pub fn feedback_token_count(&self) -> usize {
        self.windows
            .values()
            .filter(|window| window.feedback_token.is_some())
            .count()
    }

    pub fn transfer_round(&mut self, token: TokenId) -> Result<Vec<QecWindowKey>, EngineV2Error> {
        self.mutate_atomically(|state| state.transfer_round_validated(token))
    }

    pub(super) fn transfer_round_validated(
        &mut self,
        token: TokenId,
    ) -> Result<Vec<QecWindowKey>, EngineV2Error> {
        if self.transferred >= self.total_rounds {
            return Err(window_invariant_error(
                "QEC syndrome transfer exceeds the configured round count",
            ));
        }
        if self.active_token_ids.contains(&token) {
            return Err(window_invariant_error(
                "QEC syndrome transfer repeats an active token id",
            ));
        }
        let round = self.transferred;
        let remaining_windows = u64::try_from(
            self.policy
                .windows_for_round(round, self.total_rounds)?
                .len(),
        )
        .map_err(|_| EngineV2Error::IdentityOverflow("QEC token consumers"))?;
        if remaining_windows == 0 {
            return Err(window_invariant_error(
                "QEC syndrome token belongs to no decode window",
            ));
        }
        self.syndrome_tokens.insert(
            round,
            SyndromeToken {
                token,
                remaining_windows,
            },
        );
        self.active_token_ids.insert(token);
        self.transferred = checked_increment(self.transferred, "QEC transferred round")?;
        self.open_ready_windows()
    }

    pub fn admit_next_window(
        &mut self,
        lane: LaneId,
    ) -> Result<Option<WindowAdmission>, EngineV2Error> {
        let Some(generation) = self.ready_windows.front().map(|key| key.generation) else {
            return Ok(None);
        };
        self.admit_window(generation, lane)
    }

    pub fn admit_window(
        &mut self,
        generation: u64,
        lane: LaneId,
    ) -> Result<Option<WindowAdmission>, EngineV2Error> {
        self.mutate_atomically(|state| state.admit_window_validated(generation, lane))
    }

    pub(super) fn admit_window_validated(
        &mut self,
        generation: u64,
        lane: LaneId,
    ) -> Result<Option<WindowAdmission>, EngineV2Error> {
        let key = QecWindowKey::new(self.stream, generation);
        let Some(ready_position) = self
            .ready_windows
            .iter()
            .position(|candidate| *candidate == key)
        else {
            return Ok(None);
        };
        if self.windows.values().any(|window| {
                matches!(window.status, DecodeWindowStatus::Decoding { lane: active } if active == lane)
        }) {
            return Err(window_invariant_error(
                "QEC admission reused a decoder lane still owned by an active window",
            ));
        }
        let window = self
            .windows
            .get(&key)
            .cloned()
            .ok_or_else(|| window_invariant_error("QEC ready queue lost its window"))?;
        if window.status != DecodeWindowStatus::Ready {
            return Err(window_invariant_error(
                "QEC ready queue references a non-ready window",
            ));
        }

        let mut released_syndromes = Vec::new();
        for round in window.input_first_round..window.input_end_round_exclusive {
            let provenance = self.syndrome_tokens.get_mut(&round).ok_or_else(|| {
                window_invariant_error("QEC decode admission lost a syndrome token")
            })?;
            provenance.remaining_windows = provenance
                .remaining_windows
                .checked_sub(1)
                .ok_or_else(|| window_invariant_error("QEC syndrome token was over-consumed"))?;
            if provenance.remaining_windows == 0 {
                released_syndromes.push(provenance.token);
            }
        }
        for token in &released_syndromes {
            let round = self
                .syndrome_tokens
                .iter()
                .find_map(|(round, provenance)| (provenance.token == *token).then_some(*round))
                .ok_or_else(|| window_invariant_error("QEC released an unknown token"))?;
            self.syndrome_tokens.remove(&round);
            self.active_token_ids.remove(token);
        }

        self.windows
            .get_mut(&key)
            .expect("window was checked")
            .status = DecodeWindowStatus::Decoding { lane };
        self.ready_windows.remove(ready_position);
        self.admitted_windows
            .mark(key.generation, self.window_count)?;
        self.admitted = self
            .policy
            .round_frontier(self.admitted_windows.contiguous, self.total_rounds)?;
        let decoder_was_warm = !self.warm_lanes.insert(lane);
        Ok(Some(WindowAdmission {
            key,
            lane,
            decoder_was_warm,
            required_syndromes: window.syndrome_tokens,
            released_syndromes,
        }))
    }

    pub fn complete_decode(
        &mut self,
        key: QecWindowKey,
        lane: LaneId,
    ) -> Result<(), EngineV2Error> {
        self.mutate_atomically(|state| state.complete_decode_validated(key, lane))
    }

    pub(super) fn complete_decode_validated(
        &mut self,
        key: QecWindowKey,
        lane: LaneId,
    ) -> Result<(), EngineV2Error> {
        let window = self
            .windows
            .get(&key)
            .ok_or_else(|| window_invariant_error("QEC decode names an unknown window"))?;
        if window.status != (DecodeWindowStatus::Decoding { lane }) {
            return Err(window_invariant_error(
                "QEC decode completion disagrees with its global lane binding",
            ));
        }
        self.decoded_windows
            .mark(key.generation, self.window_count)?;
        self.windows
            .get_mut(&key)
            .expect("window was checked")
            .status = DecodeWindowStatus::Decoded;
        self.decoded = self
            .policy
            .round_frontier(self.decoded_windows.contiguous, self.total_rounds)?;
        Ok(())
    }

    pub fn complete_feedback(
        &mut self,
        key: QecWindowKey,
        token: TokenId,
    ) -> Result<(), EngineV2Error> {
        self.mutate_atomically(|state| state.complete_feedback_validated(key, token))
    }

    pub(super) fn complete_feedback_validated(
        &mut self,
        key: QecWindowKey,
        token: TokenId,
    ) -> Result<(), EngineV2Error> {
        let window = self
            .windows
            .get(&key)
            .ok_or_else(|| window_invariant_error("QEC feedback names an unknown window"))?;
        if window.status != DecodeWindowStatus::Decoded || window.feedback_token.is_some() {
            return Err(window_invariant_error(
                "QEC feedback completed before or more than once for its decode window",
            ));
        }
        if self.active_token_ids.contains(&token) {
            return Err(window_invariant_error(
                "QEC feedback transfer repeats an active token id",
            ));
        }
        self.feedback_windows
            .mark(key.generation, self.window_count)?;
        let window = self.windows.get_mut(&key).expect("window was checked");
        window.status = DecodeWindowStatus::FeedbackBuffered;
        window.feedback_token = Some(token);
        self.active_token_ids.insert(token);
        self.feedback_transferred = self
            .policy
            .round_frontier(self.feedback_windows.contiguous, self.total_rounds)?;
        Ok(())
    }

    pub fn apply_next_round(&mut self) -> Result<Option<QecAppliedRound>, EngineV2Error> {
        self.apply_round(self.applied)
    }

    pub fn apply_round(&mut self, round: u64) -> Result<Option<QecAppliedRound>, EngineV2Error> {
        self.mutate_atomically(|state| state.apply_round_validated(round))
    }

    pub(super) fn apply_round_validated(
        &mut self,
        round: u64,
    ) -> Result<Option<QecAppliedRound>, EngineV2Error> {
        if round != self.applied {
            return Err(window_invariant_error(
                "QEC apply names a non-frontier round",
            ));
        }
        if self.applied >= self.feedback_transferred {
            return Ok(None);
        }
        let generation = self.applied / self.policy.stride;
        let key = QecWindowKey::new(self.stream, generation);
        let window =
            self.windows.get(&key).cloned().ok_or_else(|| {
                window_invariant_error("QEC apply frontier has no feedback window")
            })?;
        if window.status != DecodeWindowStatus::FeedbackBuffered
            || self.applied < window.output_first_round
            || self.applied >= window.output_end_round_exclusive
        {
            return Err(window_invariant_error(
                "QEC apply frontier disagrees with feedback ownership",
            ));
        }
        let round = self.applied;
        self.applied = checked_increment(self.applied, "QEC applied round")?;
        let released_feedback = if self.applied == window.output_end_round_exclusive {
            let token = window
                .feedback_token
                .ok_or_else(|| window_invariant_error("QEC feedback window has no token"))?;
            self.windows.remove(&key);
            self.active_token_ids.remove(&token);
            Some(token)
        } else {
            None
        };
        Ok(Some(QecAppliedRound {
            round,
            released_feedback,
        }))
    }

    pub fn commit_next_round(&mut self) -> Result<bool, EngineV2Error> {
        self.commit_round(self.committed)
    }

    pub fn commit_round(&mut self, round: u64) -> Result<bool, EngineV2Error> {
        self.mutate_atomically(|state| state.commit_round_validated(round))
    }

    pub(super) fn commit_round_validated(&mut self, round: u64) -> Result<bool, EngineV2Error> {
        if round != self.committed {
            return Err(window_invariant_error(
                "QEC commit names a non-frontier round",
            ));
        }
        let eligible =
            self.policy
                .commit_frontier(self.applied, self.total_rounds, self.is_fully_drained());
        if self.committed >= eligible {
            return Ok(false);
        }
        self.committed = checked_increment(self.committed, "QEC committed round")?;
        Ok(true)
    }

    pub fn is_terminal(&self) -> bool {
        self.committed == self.total_rounds && self.is_fully_drained()
    }

    pub fn validate(&self) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        record_performance_footprint(|footprint| {
            footprint.qec_window_validations += 1;
        });
        self.policy.validate_for(self.total_rounds)?;
        if self.window_count != self.policy.window_count(self.total_rounds)?
            || self.committed > self.applied
            || self.applied > self.feedback_transferred
            || self.feedback_transferred > self.decoded
            || self.decoded > self.admitted
            || self.admitted > self.transferred
            || self.transferred > self.total_rounds
            || self.next_window_to_open > self.window_count
        {
            return Err(window_invariant_error(
                "QEC window state violates its exact phase frontier",
            ));
        }
        if self.admitted_windows.contiguous > self.window_count
            || self.decoded_windows.contiguous > self.window_count
            || self.feedback_windows.contiguous > self.window_count
            || self.decoded_windows.contiguous > self.admitted_windows.contiguous
            || self.feedback_windows.contiguous > self.decoded_windows.contiguous
        {
            return Err(window_invariant_error(
                "QEC window completion frontiers are not canonical",
            ));
        }

        let mut expected_tokens = BTreeSet::new();
        for (round, provenance) in &self.syndrome_tokens {
            if *round >= self.transferred
                || provenance.remaining_windows == 0
                || !expected_tokens.insert(provenance.token)
            {
                return Err(window_invariant_error(
                    "QEC syndrome token provenance is not canonical",
                ));
            }
        }
        let mut active_lanes = BTreeSet::new();
        for (key, window) in &self.windows {
            let expected = self
                .policy
                .decode_window(self.stream, key.generation, self.total_rounds)?
                .ok_or_else(|| window_invariant_error("QEC state contains an excess window"))?;
            if key.stream != self.stream
                || window.key != *key
                || window.input_first_round != expected.input_first_round
                || window.input_end_round_exclusive != expected.input_end_round_exclusive
                || window.output_first_round != expected.output_first_round
                || window.output_end_round_exclusive != expected.output_end_round_exclusive
                || window.syndrome_tokens.len()
                    != usize::try_from(window.input_end_round_exclusive - window.input_first_round)
                        .map_err(|_| EngineV2Error::IdentityOverflow("QEC window token count"))?
            {
                return Err(window_invariant_error(
                    "QEC active window disagrees with immutable geometry",
                ));
            }
            if let DecodeWindowStatus::Decoding { lane } = window.status {
                if !active_lanes.insert(lane) {
                    return Err(window_invariant_error(
                        "QEC active windows duplicate a global lane binding",
                    ));
                }
            }
            match (window.status, window.feedback_token) {
                (DecodeWindowStatus::FeedbackBuffered, Some(token)) => {
                    if !expected_tokens.insert(token) {
                        return Err(window_invariant_error(
                            "QEC active feedback token is not unique",
                        ));
                    }
                }
                (DecodeWindowStatus::FeedbackBuffered, None) => {
                    return Err(window_invariant_error(
                        "QEC buffered feedback has no token provenance",
                    ));
                }
                (_, Some(_)) => {
                    return Err(window_invariant_error(
                        "QEC non-feedback window owns a feedback token",
                    ));
                }
                (_, None) => {}
            }
        }
        if expected_tokens != self.active_token_ids {
            return Err(window_invariant_error(
                "QEC active token index disagrees with logical provenance",
            ));
        }

        let ready = self.ready_windows.iter().copied().collect::<BTreeSet<_>>();
        if ready.len() != self.ready_windows.len()
            || self.ready_windows.iter().any(|key| {
                self.windows.get(key).map(|window| window.status) != Some(DecodeWindowStatus::Ready)
            })
        {
            return Err(window_invariant_error(
                "QEC ready queue contains duplicate or non-ready windows",
            ));
        }
        Ok(())
    }

    pub(crate) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_bytes(b"QWS1")?;
        sink.write_i64(self.stream.job.0)?;
        sink.write_u32(self.stream.process.0)?;
        sink.write_u32(self.stream.attempt)?;
        self.policy.encode_signature(sink)?;
        for value in [
            self.total_rounds,
            self.window_count,
            self.transferred,
            self.admitted,
            self.decoded,
            self.feedback_transferred,
            self.applied,
            self.committed,
            self.next_window_to_open,
        ] {
            sink.write_u64(value)?;
        }
        self.admitted_windows.encode_signature(sink)?;
        self.decoded_windows.encode_signature(sink)?;
        self.feedback_windows.encode_signature(sink)?;
        sink.write_len(self.syndrome_tokens.len(), "QEC syndrome token count")?;
        for (round, provenance) in &self.syndrome_tokens {
            sink.write_u64(*round)?;
            sink.write_u64(provenance.token.0)?;
            sink.write_u64(provenance.remaining_windows)?;
        }
        sink.write_len(self.windows.len(), "QEC active window count")?;
        for (key, window) in &self.windows {
            sink.write_u64(key.generation)?;
            sink.write_u8(match window.status {
                DecodeWindowStatus::Collecting => 0,
                DecodeWindowStatus::Ready => 1,
                DecodeWindowStatus::Decoding { .. } => 2,
                DecodeWindowStatus::Decoded => 3,
                DecodeWindowStatus::FeedbackBuffered => 4,
            })?;
            if let DecodeWindowStatus::Decoding { lane } = window.status {
                sink.write_u8(1)?;
                sink.write_u16(lane.0)?;
            } else {
                sink.write_u8(0)?;
            }
            sink.write_len(window.syndrome_tokens.len(), "QEC window syndrome count")?;
            for token in &window.syndrome_tokens {
                sink.write_u64(token.0)?;
            }
            match window.feedback_token {
                Some(token) => {
                    sink.write_u8(1)?;
                    sink.write_u64(token.0)?;
                }
                None => sink.write_u8(0)?,
            }
        }
        sink.write_len(self.ready_windows.len(), "QEC ready window count")?;
        for key in &self.ready_windows {
            sink.write_u64(key.generation)?;
        }
        sink.write_len(self.warm_lanes.len(), "QEC warm lane count")?;
        for lane in &self.warm_lanes {
            sink.write_u16(lane.0)?;
        }
        Ok(())
    }

    fn open_ready_windows(&mut self) -> Result<Vec<QecWindowKey>, EngineV2Error> {
        let mut opened = Vec::new();
        while self.next_window_to_open < self.window_count {
            let generation = self.next_window_to_open;
            let mut window = self
                .policy
                .decode_window(self.stream, generation, self.total_rounds)?
                .ok_or_else(|| window_invariant_error("QEC window frontier has no window"))?;
            if window.input_end_round_exclusive > self.transferred {
                break;
            }
            window.syndrome_tokens = (window.input_first_round..window.input_end_round_exclusive)
                .map(|round| {
                    self.syndrome_tokens
                        .get(&round)
                        .map(|provenance| provenance.token)
                        .ok_or_else(|| {
                            window_invariant_error("QEC window closed without every syndrome token")
                        })
                })
                .collect::<Result<Vec<_>, _>>()?;
            window.status = DecodeWindowStatus::Ready;
            let key = window.key;
            self.windows.insert(key, window);
            self.ready_windows.push_back(key);
            opened.push(key);
            self.next_window_to_open =
                checked_increment(self.next_window_to_open, "QEC next decode window")?;
        }
        Ok(opened)
    }

    fn is_fully_drained(&self) -> bool {
        self.transferred == self.total_rounds
            && self.next_window_to_open == self.window_count
            && self.admitted_windows.contiguous == self.window_count
            && self.decoded_windows.contiguous == self.window_count
            && self.feedback_windows.contiguous == self.window_count
            && self.applied == self.total_rounds
            && self.syndrome_tokens.is_empty()
            && self.ready_windows.is_empty()
            && self.windows.is_empty()
            && self.active_token_ids.is_empty()
            && self.active_decoder_count() == 0
    }

    fn mutate_atomically<T>(
        &mut self,
        operation: impl FnOnce(&mut Self) -> Result<T, EngineV2Error>,
    ) -> Result<T, EngineV2Error> {
        self.validate()?;
        #[cfg(test)]
        record_performance_footprint(|footprint| {
            footprint.qec_window_atomic_clones += 1;
        });
        let mut projected = self.clone();
        let result = operation(&mut projected)?;
        projected.validate()?;
        *self = projected;
        Ok(result)
    }
}

fn ceil_div(numerator: u64, denominator: u64) -> Result<u64, EngineV2Error> {
    if denominator == 0 {
        return Err(window_model_error("QEC window stride must be positive"));
    }
    numerator
        .checked_add(denominator - 1)
        .and_then(|value| value.checked_div(denominator))
        .ok_or(EngineV2Error::IdentityOverflow("QEC window count"))
}

fn checked_increment(value: u64, name: &'static str) -> Result<u64, EngineV2Error> {
    value
        .checked_add(1)
        .ok_or(EngineV2Error::IdentityOverflow(name))
}

fn checked_add(value: u64, advance: u64, name: &'static str) -> Result<u64, EngineV2Error> {
    value
        .checked_add(advance)
        .ok_or(EngineV2Error::IdentityOverflow(name))
}

fn window_model_error(message: &str) -> EngineV2Error {
    EngineV2Error::ModelValidation(message.to_string())
}

fn window_invariant_error(message: &str) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "qec-window",
        message: message.to_string(),
    }
}
