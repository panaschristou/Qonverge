use super::state::{transition_outcome, QecTransitionRequest};
use super::{
    noncanonical_identity_error, EngineV2Error, FaultAction, QecProcessEdit, QecProgramAuthority,
    QecRoundDetection,
};

impl QecProcessEdit {
    pub fn resolved_fault_action(&self) -> Option<&FaultAction> {
        self.round_detection
            .as_ref()
            .and_then(QecRoundDetection::resolved_action)
    }

    pub(super) fn validate(&self, program: &dyn QecProgramAuthority) -> Result<(), EngineV2Error> {
        let (process_id, phase) = program
            .qec_phase_authority(self.identity.template)
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "qec",
                message: "QEC edit references an unowned phase template".to_string(),
            })?;
        if self.job != self.identity.job || self.process != process_id || self.phase != phase {
            return Err(noncanonical_identity_error());
        }
        let process = program.qec_process_authority(process_id).ok_or_else(|| {
            EngineV2Error::KernelInvariant {
                phase: "qec",
                message: "QEC edit has no immutable process authority".to_string(),
            }
        })?;
        if process.job != self.job {
            return Err(noncanonical_identity_error());
        }
        let expected = transition_outcome(
            program,
            process,
            QecTransitionRequest {
                identity: &self.identity,
                phase: self.phase,
                transition: self.transition,
                retry_attempt: self.retry_attempt,
                decoder_lane: self.decoder_lane,
                before: self.before.as_ref(),
                seed_authority: self
                    .round_detection
                    .as_ref()
                    .map(|detection| detection.seed_authority),
            },
        )?;
        if self.after.as_ref() != Some(&expected.after)
            || self.round_detection != expected.round_detection
            || self.decode_request != expected.decode_request
        {
            return Err(EngineV2Error::KernelInvariant {
                phase: "qec",
                message: "QEC edit does not contain the exact phase transition".to_string(),
            });
        }
        Ok(())
    }
}
