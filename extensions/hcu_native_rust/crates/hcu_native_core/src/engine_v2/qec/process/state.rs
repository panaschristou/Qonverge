use super::{
    checked_increment, detection_state_error, noncanonical_identity_error, phase_order_error,
    usize_from_u64, BTreeMap, DecoderWarmState, EngineV2Error, LaneId, LogicalOpId,
    QecDecodeRequest, QecDetectionState, QecPhase, QecProcessState, QecProcessTemplate,
    QecProgramAuthority, QecRoundDetection, QecTransitionKind, QecWindowKey, QecWindowState,
    QecWindowStreamId, RetryScope, SharedQecHistory, TokenId,
};

impl QecProcessState {
    fn new(process: &QecProcessTemplate, attempt: u32) -> Result<Self, EngineV2Error> {
        Ok(Self {
            process: process.root,
            produced: 0,
            transferred: 0,
            admitted: 0,
            decoded: 0,
            feedback_transferred: 0,
            applied: 0,
            committed: 0,
            attempt,
            warm_state: DecoderWarmState::Cold,
            detection: QecDetectionState::default(),
            round_detections: SharedQecHistory::new(BTreeMap::new()),
            window: SharedQecHistory::new(QecWindowState::new(
                QecWindowStreamId::new(process.job, process.root, attempt),
                process.rounds,
                process.profile.window.clone(),
            )?),
        })
    }

    pub fn window(&self) -> &QecWindowState {
        &self.window
    }

    fn window_mut(&mut self) -> &mut QecWindowState {
        self.window.make_mut()
    }

    fn round_detections_mut(&mut self) -> &mut BTreeMap<u64, QecRoundDetection> {
        self.round_detections.make_mut()
    }

    pub fn round_detection(&self, round: u64) -> Option<&QecRoundDetection> {
        self.round_detections.get(&round)
    }

    pub fn round_detection_count(&self) -> usize {
        self.round_detections.len()
    }

    pub fn decode_request(&self, key: QecWindowKey) -> Option<QecDecodeRequest> {
        if key.stream != self.window.stream() || !self.window.was_window_admitted(key.generation) {
            return None;
        }
        if self.detection.detected_losses != 0 {
            let window = self
                .window
                .policy()
                .decode_window(
                    self.window.stream(),
                    key.generation,
                    self.window.total_rounds(),
                )
                .ok()
                .flatten()?;
            if window.input_first_round < self.window.detection_retention_frontier() {
                return None;
            }
        }
        self.build_decode_request(key.generation, false).ok()
    }

    #[cfg(test)]
    pub(crate) const fn decode_request_storage_len_for_test(&self) -> usize {
        0
    }

    pub(super) fn validate(&self, process: &QecProcessTemplate) -> Result<(), EngineV2Error> {
        let rounds = process.rounds;
        self.window.validate()?;
        if self.window.total_rounds() != rounds
            || self.window.stream().process != self.process
            || self.window.stream().attempt != self.attempt
            || self.window.transferred() != self.transferred
            || self.window.admitted() != self.admitted
            || self.window.decoded() != self.decoded
            || self.window.feedback_transferred() != self.feedback_transferred
            || self.window.applied() != self.applied
            || self.window.committed() != self.committed
            || self.committed > self.applied
            || self.applied > self.feedback_transferred
            || self.feedback_transferred > self.decoded
            || self.decoded > self.admitted
            || self.admitted > self.transferred
            || self.transferred > self.produced
            || self.produced > rounds
        {
            return Err(phase_order_error());
        }
        self.validate_detection(process)?;
        Ok(())
    }

    fn validate_detection(&self, process: &QecProcessTemplate) -> Result<(), EngineV2Error> {
        let detection_enabled = process.profile.fault_policy.detection_enabled();
        let retained_first = self.window.detection_retention_frontier();
        let retained_rounds = self
            .produced
            .checked_sub(retained_first)
            .ok_or_else(phase_order_error)?;
        if detection_enabled && self.round_detections.len() != usize_from_u64(retained_rounds)? {
            return Err(detection_state_error(
                "QEC detection journal is not the canonical live round suffix",
            ));
        }
        if !detection_enabled
            && (!self.round_detections.is_empty() || self.detection != QecDetectionState::default())
        {
            return Err(detection_state_error(
                "zero-probability QEC profile has detection state",
            ));
        }
        if self.detection.logical_errors > self.produced
            || self.detection.detected_losses > self.produced
            || self.detection.erasure_hints > self.detection.detected_losses
        {
            return Err(detection_state_error(
                "QEC detection counters exceed their canonical bounds",
            ));
        }
        if detection_enabled && retained_rounds != 0 {
            let first = self.round_detections.keys().next().copied();
            let last = self.round_detections.keys().next_back().copied();
            if first != Some(retained_first) || last != Some(self.produced - 1) {
                return Err(detection_state_error(
                    "QEC detection journal is not a contiguous live round suffix",
                ));
            }
        }
        Ok(())
    }

    fn build_decode_request(
        &self,
        generation: u64,
        require_detection_evidence: bool,
    ) -> Result<QecDecodeRequest, EngineV2Error> {
        let window = self
            .window
            .policy()
            .decode_window(self.window.stream(), generation, self.window.total_rounds())?
            .ok_or_else(phase_order_error)?;
        let mut detected_loss_rounds = Vec::new();
        let mut erasure_rounds = Vec::new();
        for round in window.input_first_round..window.input_end_round_exclusive {
            match self.round_detections.get(&round) {
                Some(outcome) => {
                    if outcome.detected_loss {
                        detected_loss_rounds.push(round);
                    }
                    if outcome.erasure_hint {
                        erasure_rounds.push(round);
                    }
                }
                None if require_detection_evidence => {
                    return Err(detection_state_error(
                        "QEC decode admission is missing round detection evidence",
                    ));
                }
                None => {}
            }
        }
        Ok(QecDecodeRequest {
            key: window.key,
            input_first_round: window.input_first_round,
            input_end_round_exclusive: window.input_end_round_exclusive,
            detected_losses: u64::try_from(detected_loss_rounds.len())
                .map_err(|_| EngineV2Error::IdentityOverflow("QEC detected-loss hints"))?,
            erasure_hints: u64::try_from(erasure_rounds.len())
                .map_err(|_| EngineV2Error::IdentityOverflow("QEC erasure hints"))?,
            detected_loss_rounds,
            erasure_rounds,
        })
    }

    pub(super) fn is_terminal(&self, rounds: u64) -> bool {
        self.produced == rounds && self.window.is_terminal()
    }

    fn prune_detection_history(&mut self) {
        let retained_first = self.window.detection_retention_frontier();
        self.round_detections_mut()
            .retain(|round, _| *round >= retained_first);
    }

    fn before_failed_readout(
        &self,
        identity: &LogicalOpId,
        process: &QecProcessTemplate,
    ) -> Result<Self, EngineV2Error> {
        self.validate(process)?;
        let expected_produced = identity
            .iteration
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("QEC produced round"))?;
        if self.produced != expected_produced
            || self.transferred > identity.iteration
            || self.admitted > identity.iteration
            || self.decoded > identity.iteration
            || self.feedback_transferred > identity.iteration
            || self.applied > identity.iteration
            || self.committed > identity.iteration
        {
            return Err(phase_order_error());
        }
        let mut before = self.clone();
        before.produced = identity.iteration;
        if process.profile.fault_policy.detection_enabled() {
            let outcome = before
                .round_detections_mut()
                .remove(&identity.iteration)
                .ok_or_else(phase_order_error)?;
            if outcome.identity != *identity {
                return Err(noncanonical_identity_error());
            }
            before.detection.logical_errors = before
                .detection
                .logical_errors
                .checked_sub(u64::from(outcome.logical_error))
                .ok_or_else(phase_order_error)?;
            before.detection.detected_losses = before
                .detection
                .detected_losses
                .checked_sub(u64::from(outcome.detected_loss))
                .ok_or_else(phase_order_error)?;
            before.detection.erasure_hints = before
                .detection
                .erasure_hints
                .checked_sub(u64::from(outcome.erasure_hint))
                .ok_or_else(phase_order_error)?;
        }
        before.validate(process)?;
        Ok(before)
    }

    fn after_transition(
        &self,
        identity: &LogicalOpId,
        phase: QecPhase,
        transition: QecTransitionKind,
        decoder_lane: Option<LaneId>,
        process: &QecProcessTemplate,
        round_detection: Option<&QecRoundDetection>,
    ) -> Result<(Self, Option<QecDecodeRequest>), EngineV2Error> {
        self.validate(process)?;
        let mut after = self.clone();
        let decode_request = after.apply_transition_in_place(
            identity,
            phase,
            transition,
            decoder_lane,
            process,
            round_detection,
            true,
        )?;
        after.validate(process)?;
        Ok((after, decode_request))
    }

    fn apply_transition_in_place(
        &mut self,
        identity: &LogicalOpId,
        phase: QecPhase,
        transition: QecTransitionKind,
        decoder_lane: Option<LaneId>,
        process: &QecProcessTemplate,
        round_detection: Option<&QecRoundDetection>,
        materialize_decode_request: bool,
    ) -> Result<Option<QecDecodeRequest>, EngineV2Error> {
        // The private projection is discarded on error and the complete process is
        // validated below, so nested window transactions would duplicate both work.
        let mut decode_request = None;
        match (transition, phase) {
            (QecTransitionKind::Admission, QecPhase::Decode) => {
                let lane = decoder_lane.ok_or_else(phase_order_error)?;
                if self
                    .window_mut()
                    .admit_window_validated(identity.iteration, lane)?
                    .is_none()
                {
                    return Err(phase_order_error());
                }
                self.admitted = self.window.admitted();
                self.warm_state = DecoderWarmState::Warm;
                if materialize_decode_request {
                    decode_request = Some(self.build_decode_request(
                        identity.iteration,
                        process.profile.fault_policy.detection_enabled(),
                    )?);
                }
            }
            (QecTransitionKind::Completion, QecPhase::Readout)
                if identity.iteration == self.produced && self.produced < process.rounds =>
            {
                match round_detection {
                    Some(outcome) => {
                        outcome.validate(&process.profile.fault_policy, identity)?;
                        if self
                            .round_detections_mut()
                            .insert(identity.iteration, outcome.clone())
                            .is_some()
                        {
                            return Err(detection_state_error(
                                "QEC round detection was journaled more than once",
                            ));
                        }
                        self.detection = self.detection.after(outcome)?;
                    }
                    None if process.profile.fault_policy.detection_enabled() => {
                        return Err(detection_state_error(
                            "QEC readout completion requires seeded detection evidence",
                        ));
                    }
                    None => {}
                }
                self.produced = checked_increment(self.produced)?;
            }
            (QecTransitionKind::Completion, QecPhase::SyndromeTransfer)
                if identity.iteration == self.transferred && self.transferred < self.produced =>
            {
                self.window_mut()
                    .transfer_round_validated(TokenId(identity.instance))?;
                self.transferred = self.window.transferred();
            }
            (QecTransitionKind::Completion, QecPhase::Decode) => {
                let key = QecWindowKey::new(self.window.stream(), identity.iteration);
                let lane = self
                    .window
                    .decoding_lane(identity.iteration)
                    .ok_or_else(phase_order_error)?;
                self.window_mut().complete_decode_validated(key, lane)?;
                self.decoded = self.window.decoded();
            }
            (QecTransitionKind::Completion, QecPhase::FeedbackTransfer) => {
                let key = QecWindowKey::new(self.window.stream(), identity.iteration);
                self.window_mut()
                    .complete_feedback_validated(key, TokenId(identity.instance))?;
                self.feedback_transferred = self.window.feedback_transferred();
            }
            (QecTransitionKind::Completion, QecPhase::Apply) => {
                if self
                    .window_mut()
                    .apply_round_validated(identity.iteration)?
                    .is_none()
                {
                    return Err(phase_order_error());
                }
                self.applied = self.window.applied();
                if process.profile.fault_policy.detection_enabled() {
                    self.prune_detection_history();
                }
            }
            (QecTransitionKind::Completion, QecPhase::Commit) => {
                if !self
                    .window_mut()
                    .commit_round_validated(identity.iteration)?
                {
                    return Err(phase_order_error());
                }
                self.committed = self.window.committed();
            }
            _ => return Err(phase_order_error()),
        }
        if phase != QecPhase::Readout && round_detection.is_some() {
            return Err(detection_state_error(
                "QEC detection evidence is attached to a non-readout transition",
            ));
        }
        Ok(decode_request)
    }
}

pub(super) fn append_process_state_signature(bytes: &mut Vec<u8>, state: &QecProcessState) {
    bytes.extend_from_slice(&state.process.0.to_le_bytes());
    for counter in [
        state.produced,
        state.transferred,
        state.admitted,
        state.decoded,
        state.feedback_transferred,
        state.applied,
        state.committed,
    ] {
        bytes.extend_from_slice(&counter.to_le_bytes());
    }
    bytes.extend_from_slice(&state.attempt.to_le_bytes());
    bytes.push(match state.warm_state {
        DecoderWarmState::Cold => 0,
        DecoderWarmState::Warm => 1,
    });
    state
        .window
        .encode_signature(bytes)
        .expect("Vec-backed QEC window signatures are infallible");
    bytes.extend_from_slice(b"QDS1");
    state
        .detection
        .encode_signature(bytes)
        .expect("Vec-backed QEC detection signatures are infallible");
    bytes.extend_from_slice(&(state.round_detections.len() as u64).to_le_bytes());
    for (round, outcome) in state.round_detections.iter() {
        bytes.extend_from_slice(&round.to_le_bytes());
        outcome
            .encode_signature(bytes)
            .expect("Vec-backed QEC round signatures are infallible");
    }
}

pub(super) struct QecTransitionOutcome {
    pub(super) after: QecProcessState,
    pub(super) round_detection: Option<QecRoundDetection>,
    pub(super) decode_request: Option<QecDecodeRequest>,
}

pub(super) struct QecTransitionRequest<'a> {
    pub(super) identity: &'a LogicalOpId,
    pub(super) phase: QecPhase,
    pub(super) transition: QecTransitionKind,
    pub(super) retry_attempt: Option<u32>,
    pub(super) decoder_lane: Option<LaneId>,
    pub(super) before: Option<&'a QecProcessState>,
    pub(super) seed_authority: Option<u64>,
}

pub(super) fn transition_outcome(
    program: &dyn QecProgramAuthority,
    process: &QecProcessTemplate,
    request: QecTransitionRequest<'_>,
) -> Result<QecTransitionOutcome, EngineV2Error> {
    let QecTransitionRequest {
        identity,
        phase,
        transition,
        retry_attempt,
        decoder_lane,
        before,
        seed_authority,
    } = request;
    if identity.job != process.job || process.phase_for_template(identity.template) != Some(phase) {
        return Err(noncanonical_identity_error());
    }
    if transition == QecTransitionKind::Retry {
        if decoder_lane.is_some() || seed_authority.is_some() {
            return Err(noncanonical_identity_error());
        }
        let state = before.ok_or_else(phase_order_error)?;
        state.validate(process)?;
        if state.process != process.root
            || state.attempt != identity.attempt
            || identity.job != process.job
        {
            return Err(noncanonical_identity_error());
        }
        let policy = process
            .profile
            .fault_policy
            .retry_policy()
            .ok_or_else(phase_order_error)?;
        let expected = policy
            .next_attempt(identity.attempt.max(state.attempt))?
            .ok_or_else(phase_order_error)?;
        if retry_attempt != Some(expected) {
            return Err(noncanonical_identity_error());
        }
        let after = match policy.scope() {
            RetryScope::CurrentOperation => state.before_failed_readout(identity, process)?,
            RetryScope::FullSegment | RetryScope::FullJob => {
                QecProcessState::new(process, expected)?
            }
        };
        return Ok(QecTransitionOutcome {
            after,
            round_detection: None,
            decode_request: None,
        });
    }
    if retry_attempt.is_some()
        || decoder_lane.is_some()
            != (transition == QecTransitionKind::Admission && phase == QecPhase::Decode)
    {
        return Err(noncanonical_identity_error());
    }
    let state = match before {
        Some(state) if state.process == process.root => {
            let local_operation_retry =
                transition == QecTransitionKind::Completion && identity.attempt > state.attempt;
            if state.attempt != identity.attempt && !local_operation_retry {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "qec",
                    message: "QEC logical identity has the wrong attempt".to_string(),
                });
            }
            state.clone()
        }
        Some(state) => {
            let previous = program
                .qec_process_authority(state.process)
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "qec",
                    message: "active QEC state has no immutable process authority".to_string(),
                })?;
            if !state.is_terminal(previous.rounds)
                || transition != QecTransitionKind::Completion
                || phase != QecPhase::Readout
            {
                return Err(phase_order_error());
            }
            QecProcessState::new(process, identity.attempt)?
        }
        None => {
            if transition != QecTransitionKind::Completion || phase != QecPhase::Readout {
                return Err(phase_order_error());
            }
            QecProcessState::new(process, identity.attempt)?
        }
    };
    let round_detection = if transition == QecTransitionKind::Completion
        && phase == QecPhase::Readout
        && process.profile.fault_policy.detection_enabled()
    {
        let seed_authority = seed_authority.ok_or_else(|| {
            detection_state_error("QEC readout detection requires random seed authority")
        })?;
        Some(QecRoundDetection::evaluate(
            &process.profile.fault_policy,
            identity,
            seed_authority,
        ))
    } else {
        None
    };
    let (after, decode_request) = state.after_transition(
        identity,
        phase,
        transition,
        decoder_lane,
        process,
        round_detection.as_ref(),
    )?;
    Ok(QecTransitionOutcome {
        after,
        round_detection,
        decode_request,
    })
}
