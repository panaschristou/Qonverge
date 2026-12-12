use super::{EngineV2Error, LaneId, LogicalOpId, QecPhase, QecProgramAuthority, QecStore};

impl QecStore {
    pub(crate) fn available_decoder_lane(
        &self,
        program: &dyn QecProgramAuthority,
        identity: &LogicalOpId,
    ) -> Result<LaneId, EngineV2Error> {
        let (process_id, phase) =
            program
                .qec_phase_authority(identity.template)
                .ok_or_else(|| {
                    decoder_lane_error("QEC decoder lane requested for a non-QEC operation")
                })?;
        if phase != QecPhase::Decode {
            return Err(decoder_lane_error(
                "QEC decoder lane requested for a non-decode phase",
            ));
        }
        let process = program
            .qec_process_authority(process_id)
            .ok_or_else(|| decoder_lane_error("QEC decode has no immutable process authority"))?;
        let state = self
            .states
            .get(&identity.job)
            .ok_or_else(|| decoder_lane_error("QEC decode has no active process state"))?;
        if state.process != process.root || state.attempt != identity.attempt {
            return Err(decoder_lane_error(
                "QEC decode lane request does not match active process state",
            ));
        }
        state
            .window
            .first_available_decoder_lane(process.profile.parallel_windows)
    }
}

fn decoder_lane_error(message: &str) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "qec-lane",
        message: message.to_string(),
    }
}
