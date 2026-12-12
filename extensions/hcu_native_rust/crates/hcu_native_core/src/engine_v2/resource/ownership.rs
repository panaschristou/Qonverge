use crate::engine_v2::foundation::{
    limits::CanonicalSignatureSink, CohortId, EngineV2Error, ResourceId,
};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum OwnershipTemplate {
    DqcExclusive {
        device: ResourceId,
        qubits: u32,
    },
    DqcCohort {
        device: ResourceId,
        cohort: CohortId,
        qubits: u32,
    },
    DqcMultiprogrammed {
        device: ResourceId,
        qubits: u32,
    },
    DqcPartition {
        device: ResourceId,
        qubits: u32,
    },
}

impl OwnershipTemplate {
    pub const fn device(&self) -> ResourceId {
        match self {
            Self::DqcExclusive { device, .. }
            | Self::DqcCohort { device, .. }
            | Self::DqcMultiprogrammed { device, .. }
            | Self::DqcPartition { device, .. } => *device,
        }
    }

    pub const fn qubits(&self) -> u32 {
        match self {
            Self::DqcExclusive { qubits, .. }
            | Self::DqcCohort { qubits, .. }
            | Self::DqcMultiprogrammed { qubits, .. }
            | Self::DqcPartition { qubits, .. } => *qubits,
        }
    }

    pub const fn with_device(&self, device: ResourceId) -> Self {
        match self {
            Self::DqcExclusive { qubits, .. } => Self::DqcExclusive {
                device,
                qubits: *qubits,
            },
            Self::DqcCohort { cohort, qubits, .. } => Self::DqcCohort {
                device,
                cohort: *cohort,
                qubits: *qubits,
            },
            Self::DqcMultiprogrammed { qubits, .. } => Self::DqcMultiprogrammed {
                device,
                qubits: *qubits,
            },
            Self::DqcPartition { qubits, .. } => Self::DqcPartition {
                device,
                qubits: *qubits,
            },
        }
    }

    pub fn same_contract_ignoring_device(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::DqcExclusive { qubits: left, .. }, Self::DqcExclusive { qubits: right, .. })
            | (
                Self::DqcMultiprogrammed { qubits: left, .. },
                Self::DqcMultiprogrammed { qubits: right, .. },
            )
            | (Self::DqcPartition { qubits: left, .. }, Self::DqcPartition { qubits: right, .. }) => {
                left == right
            }
            (
                Self::DqcCohort {
                    cohort: left_cohort,
                    qubits: left,
                    ..
                },
                Self::DqcCohort {
                    cohort: right_cohort,
                    qubits: right,
                    ..
                },
            ) => left == right && left_cohort.0 == right_cohort.0,
            _ => false,
        }
    }

    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        self.encode_signature(bytes)
            .expect("Vec-backed ownership signatures are infallible");
    }

    pub(crate) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        let (tag, device, qubits, cohort) = match self {
            Self::DqcExclusive { device, qubits } => (0, *device, *qubits, None),
            Self::DqcCohort {
                device,
                cohort,
                qubits,
            } => (1, *device, *qubits, Some(*cohort)),
            Self::DqcMultiprogrammed { device, qubits } => (2, *device, *qubits, None),
            Self::DqcPartition { device, qubits } => (3, *device, *qubits, None),
        };
        sink.write_u8(tag)?;
        sink.write_u32(device.0)?;
        sink.write_u32(qubits)?;
        match cohort {
            Some(value) => {
                sink.write_u8(1)?;
                sink.write_u64(value.0)
            }
            None => sink.write_u8(0),
        }
    }
}
