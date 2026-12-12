use super::state::{append_process_state_signature, transition_outcome, QecTransitionRequest};
use super::{
    noncanonical_identity_error, phase_order_error, BTreeMap, DurationTick, EngineV2Error,
    FaultAction, JobId, LaneId, LogicalOpId, PreparedQecProcessEdit, QecPhase, QecProcessEdit,
    QecProcessState, QecProgramAuthority, QecStore, QecTransitionKind, TemplateId,
};

struct QecTransitionPlan<'a> {
    process: TemplateId,
    phase: QecPhase,
    transition: QecTransitionKind,
    identity: &'a LogicalOpId,
    decoder_lane: Option<LaneId>,
    seed_authority: Option<u64>,
}

impl QecStore {
    pub fn state(&self, job: JobId) -> Option<&QecProcessState> {
        self.states.get(&job)
    }

    pub(crate) fn process_states(&self) -> impl Iterator<Item = (JobId, &QecProcessState)> + '_ {
        self.states.iter().map(|(job, state)| (*job, state))
    }

    pub(crate) fn phase_ready_with_authority(
        &self,
        program: &dyn QecProgramAuthority,
        identity: &LogicalOpId,
    ) -> Result<bool, EngineV2Error> {
        let Some((process_id, phase)) = program.qec_phase_authority(identity.template) else {
            return Ok(true);
        };
        let process = program.qec_process_authority(process_id).ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "qec",
                message: "QEC phase has no immutable process authority".to_string(),
            }
        })?;
        if identity.job != process.job
            || process.phase_for_template(identity.template) != Some(phase)
        {
            return Err(noncanonical_identity_error());
        }
        let state = match self.states.get(&identity.job) {
            Some(state) if state.process == process.root && state.attempt <= identity.attempt => {
                state
            }
            Some(state) if state.process == process.root => return Ok(false),
            Some(state) => {
                let previous = program
                    .qec_process_authority(state.process)
                    .ok_or_else(|| EngineV2Error::KernelInvariant {
                        phase: "qec",
                        message: "active QEC state has no immutable process authority".to_string(),
                    })?;
                return Ok(state.is_terminal(previous.rounds)
                    && phase == QecPhase::Readout
                    && identity.iteration == 0);
            }
            None => {
                return Ok(phase == QecPhase::Readout && identity.iteration == 0);
            }
        };
        state.validate(process)?;
        Ok(match phase {
            QecPhase::Readout => {
                identity.iteration == state.produced && state.produced < process.rounds
            }
            QecPhase::SyndromeTransfer => {
                identity.iteration == state.transferred && state.transferred < state.produced
            }
            QecPhase::Decode => state.window.is_window_ready(identity.iteration),
            QecPhase::FeedbackTransfer => state.window.is_window_decoded(identity.iteration),
            QecPhase::Apply => state.window.can_apply_round(identity.iteration),
            QecPhase::Commit => state.window.can_commit_round(identity.iteration),
        })
    }

    pub(crate) fn decode_duration_for_lane(
        &self,
        program: &dyn QecProgramAuthority,
        identity: &LogicalOpId,
        lane: LaneId,
    ) -> Result<Option<DurationTick>, EngineV2Error> {
        let Some((process_id, phase)) = program.qec_phase_authority(identity.template) else {
            return Ok(None);
        };
        if phase != QecPhase::Decode {
            return Ok(None);
        }
        let process = program.qec_process_authority(process_id).ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "qec",
                message: "QEC decode has no immutable process authority".to_string(),
            }
        })?;
        if identity.job != process.job || process.decode != identity.template {
            return Err(noncanonical_identity_error());
        }
        let state = self
            .states
            .get(&identity.job)
            .ok_or_else(phase_order_error)?;
        state.validate(process)?;
        if state.process != process.root
            || state.attempt != identity.attempt
            || !state.window.is_window_ready(identity.iteration)
        {
            return Err(phase_order_error());
        }
        Ok(Some(if state.window.decoder_lane_is_warm(lane) {
            process.profile.timing.decode_steady
        } else {
            process.profile.timing.decode_first
        }))
    }

    pub(crate) fn plan_phase_admission_with_authority(
        &self,
        program: &dyn QecProgramAuthority,
        identity: &LogicalOpId,
        decoder_lane: Option<LaneId>,
    ) -> Result<Option<QecProcessEdit>, EngineV2Error> {
        let Some((process, phase)) = program.qec_phase_authority(identity.template) else {
            return Ok(None);
        };
        if phase != QecPhase::Decode {
            return Ok(None);
        }
        self.plan_transition(
            program,
            QecTransitionPlan {
                process,
                phase,
                transition: QecTransitionKind::Admission,
                identity,
                decoder_lane,
                seed_authority: None,
            },
        )
        .map(Some)
    }

    pub(crate) fn plan_phase_completion_with_authority(
        &self,
        program: &dyn QecProgramAuthority,
        identity: &LogicalOpId,
    ) -> Result<Option<QecProcessEdit>, EngineV2Error> {
        let Some((process, phase)) = program.qec_phase_authority(identity.template) else {
            return Ok(None);
        };
        self.plan_transition(
            program,
            QecTransitionPlan {
                process,
                phase,
                transition: QecTransitionKind::Completion,
                identity,
                decoder_lane: None,
                seed_authority: None,
            },
        )
        .map(Some)
    }

    pub(crate) fn plan_phase_completion_with_seed_authority(
        &self,
        program: &dyn QecProgramAuthority,
        identity: &LogicalOpId,
        seed_authority: u64,
    ) -> Result<Option<QecProcessEdit>, EngineV2Error> {
        let Some((process, phase)) = program.qec_phase_authority(identity.template) else {
            return Ok(None);
        };
        self.plan_transition(
            program,
            QecTransitionPlan {
                process,
                phase,
                transition: QecTransitionKind::Completion,
                identity,
                decoder_lane: None,
                seed_authority: Some(seed_authority),
            },
        )
        .map(Some)
    }

    pub(crate) fn plan_retry_after(
        &self,
        program: &dyn QecProgramAuthority,
        completion: &QecProcessEdit,
    ) -> Result<QecProcessEdit, EngineV2Error> {
        completion.validate(program)?;
        if completion.transition != QecTransitionKind::Completion {
            return Err(phase_order_error());
        }
        let FaultAction::Retry { .. } = completion
            .resolved_fault_action()
            .ok_or_else(phase_order_error)?
        else {
            return Err(phase_order_error());
        };
        let process = program
            .qec_process_authority(completion.process)
            .ok_or_else(phase_order_error)?;
        let policy = process
            .profile
            .fault_policy
            .retry_policy()
            .ok_or_else(phase_order_error)?;
        let current = completion.after.as_ref().ok_or_else(phase_order_error)?;
        let retry_attempt = policy
            .next_attempt(completion.identity.attempt.max(current.attempt))?
            .ok_or_else(phase_order_error)?;
        let outcome = transition_outcome(
            program,
            process,
            QecTransitionRequest {
                identity: &completion.identity,
                phase: completion.phase,
                transition: QecTransitionKind::Retry,
                retry_attempt: Some(retry_attempt),
                decoder_lane: None,
                before: Some(current),
                seed_authority: None,
            },
        )?;
        Ok(QecProcessEdit {
            job: completion.job,
            process: completion.process,
            identity: completion.identity.clone(),
            phase: completion.phase,
            transition: QecTransitionKind::Retry,
            retry_attempt: Some(retry_attempt),
            decoder_lane: None,
            round_detection: None,
            decode_request: None,
            before: Some(current.clone()),
            after: Some(outcome.after),
        })
    }

    fn plan_transition(
        &self,
        program: &dyn QecProgramAuthority,
        request: QecTransitionPlan<'_>,
    ) -> Result<QecProcessEdit, EngineV2Error> {
        let QecTransitionPlan {
            process: process_id,
            phase,
            transition,
            identity,
            decoder_lane,
            seed_authority,
        } = request;
        let process = program.qec_process_authority(process_id).ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "qec",
                message: "QEC phase has no immutable process authority".to_string(),
            }
        })?;
        let before = self.states.get(&identity.job).cloned();
        let outcome = transition_outcome(
            program,
            process,
            QecTransitionRequest {
                identity,
                phase,
                transition,
                retry_attempt: None,
                decoder_lane,
                before: before.as_ref(),
                seed_authority,
            },
        )?;
        Ok(QecProcessEdit {
            job: identity.job,
            process: process_id,
            identity: identity.clone(),
            phase,
            transition,
            retry_attempt: None,
            decoder_lane,
            round_detection: outcome.round_detection,
            decode_request: outcome.decode_request,
            before,
            after: Some(outcome.after),
        })
    }

    pub(crate) fn validate(&self, program: &dyn QecProgramAuthority) -> Result<(), EngineV2Error> {
        for (job, state) in &self.states {
            let process = program
                .qec_process_authority(state.process)
                .ok_or_else(|| EngineV2Error::KernelInvariant {
                    phase: "qec",
                    message: "QEC state references an unknown process".to_string(),
                })?;
            if process.job != *job {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "qec",
                    message: "QEC state is stored under the wrong job".to_string(),
                });
            }
            state.validate(process)?;
        }
        self.validate_buffer_tokens(program)
    }

    pub(crate) fn preflight_edits(
        &self,
        program: &dyn QecProgramAuthority,
        edits: &[QecProcessEdit],
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        if edits.is_empty() {
            return Ok(());
        }
        if edits.len() == 1 {
            let edit = &edits[0];
            edit.validate(program)?;
            let expected = if applying {
                edit.before.as_ref()
            } else {
                edit.after.as_ref()
            };
            if self.states.get(&edit.job) != expected {
                return Err(stale_qec_edit_chain());
            }
            return Ok(());
        }
        let mut projected = BTreeMap::<JobId, Option<&QecProcessState>>::new();
        if applying {
            for edit in edits {
                edit.validate(program)?;
                let resident = match projected.get(&edit.job) {
                    Some(state) => *state,
                    None => self.states.get(&edit.job),
                };
                if resident != edit.before.as_ref() {
                    return Err(stale_qec_edit_chain());
                }
                projected.insert(edit.job, edit.after.as_ref());
            }
        } else {
            for edit in edits.iter().rev() {
                edit.validate(program)?;
                let resident = match projected.get(&edit.job) {
                    Some(state) => *state,
                    None => self.states.get(&edit.job),
                };
                if resident != edit.after.as_ref() {
                    return Err(stale_qec_edit_chain());
                }
                projected.insert(edit.job, edit.before.as_ref());
            }
        }
        Ok(())
    }

    pub(in crate::engine_v2) fn preflight_prepared_edit(
        &self,
        program: &dyn QecProgramAuthority,
        program_revision: u64,
        prepared: &PreparedQecProcessEdit,
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        let edit = prepared.edit();
        if prepared.program_revision() != program_revision {
            return self.preflight_edits(program, std::slice::from_ref(edit), applying);
        }
        let expected = if applying {
            edit.before.as_ref()
        } else {
            edit.after.as_ref()
        };
        let resident = self.states.get(&edit.job);
        let exact_version = match (resident, expected) {
            (None, None) => true,
            (Some(resident), Some(expected)) => resident.is_same_planned_version(expected),
            (None, Some(_)) | (Some(_), None) => false,
        };
        if exact_version {
            return Ok(());
        }
        self.preflight_edits(program, std::slice::from_ref(edit), applying)
    }

    pub(crate) fn commit_preflighted(&mut self, edits: &[QecProcessEdit], applying: bool) {
        if applying {
            for edit in edits {
                match &edit.after {
                    Some(state) => {
                        self.states.insert(edit.job, state.clone());
                    }
                    None => {
                        self.states.remove(&edit.job);
                    }
                }
            }
        } else {
            for edit in edits.iter().rev() {
                match &edit.before {
                    Some(state) => {
                        self.states.insert(edit.job, state.clone());
                    }
                    None => {
                        self.states.remove(&edit.job);
                    }
                }
            }
        }
    }

    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(b"QST4");
        bytes.extend_from_slice(&(self.states.len() as u64).to_le_bytes());
        for (job, state) in &self.states {
            bytes.extend_from_slice(&job.0.to_le_bytes());
            append_process_state_signature(bytes, state);
        }
        self.append_buffer_token_signature(bytes);
    }
}

fn stale_qec_edit_chain() -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "qec",
        message: "QEC delta edit chain has a stale endpoint".to_string(),
    }
}
