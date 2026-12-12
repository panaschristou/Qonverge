use super::EngineV2Error;

pub(super) fn checked_increment(value: u64) -> Result<u64, EngineV2Error> {
    value
        .checked_add(1)
        .ok_or(EngineV2Error::IdentityOverflow("QEC phase counter"))
}

pub(super) fn usize_from_u64(value: u64) -> Result<usize, EngineV2Error> {
    usize::try_from(value).map_err(|_| EngineV2Error::IdentityOverflow("QEC journal length"))
}

pub(super) fn detection_state_error(message: &str) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "qec-detection",
        message: message.to_string(),
    }
}

pub(super) fn noncanonical_identity_error() -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "qec",
        message: "QEC edit has a noncanonical process identity".to_string(),
    }
}

pub(super) fn phase_order_error() -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "qec",
        message: "QEC phase order violates the canonical process state".to_string(),
    }
}
