use super::super::{
    CanonicalSignatureSink, ControlCoordinate, DecisionIdentity, DeterministicRng, DurationTick,
    EngineV2Error, ExecutionPath, InstanceId, LogicalOpId, Probability, RandomKey, ResourceId,
    Tick,
};
use super::{QecWindowKey, RetryLockPolicy, RetryPolicy, RetryScope};

pub const QEC_DETECTION_RANDOM_STREAM_V1: u64 = 0x5145_4344_5631_0001;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum FaultAction {
    Retry {
        scope: RetryScope,
        delay: DurationTick,
    },
    FailJob,
    DrainResource {
        resource: ResourceId,
        recovery_at: Option<Tick>,
    },
    Reroute {
        transfer: InstanceId,
    },
}

impl FaultAction {
    pub fn validate(&self) -> Result<(), EngineV2Error> {
        Ok(())
    }

    pub(crate) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        match self {
            Self::Retry { scope, delay } => {
                sink.write_u8(0)?;
                sink.write_u8(match scope {
                    RetryScope::CurrentOperation => 0,
                    RetryScope::FullSegment => 1,
                    RetryScope::FullJob => 2,
                })?;
                sink.write_i128(delay.raw())
            }
            Self::FailJob => sink.write_u8(1),
            Self::DrainResource {
                resource,
                recovery_at,
            } => {
                sink.write_u8(2)?;
                sink.write_u32(resource.0)?;
                match recovery_at {
                    Some(at) => {
                        sink.write_u8(1)?;
                        sink.write_i128(at.raw())
                    }
                    None => sink.write_u8(0),
                }
            }
            Self::Reroute { transfer } => {
                sink.write_u8(3)?;
                sink.write_u64(transfer.0)
            }
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct QecFaultPolicy {
    logical_error_per_round: Probability,
    loss_detection_rate: Probability,
    erasure_conversion_gain: Probability,
    action: FaultAction,
    retry_policy: Option<RetryPolicy>,
}

impl QecFaultPolicy {
    pub fn new(
        logical_error_per_round: Probability,
        loss_detection_rate: Probability,
        erasure_conversion_gain: Probability,
        action: FaultAction,
    ) -> Result<Self, EngineV2Error> {
        let retry_policy = match &action {
            FaultAction::Retry { scope, delay } => Some(RetryPolicy::new(
                *scope,
                3,
                *delay,
                RetryLockPolicy::Release,
            )?),
            _ => None,
        };
        let policy = Self {
            logical_error_per_round,
            loss_detection_rate,
            erasure_conversion_gain,
            action,
            retry_policy,
        };
        policy.validate()?;
        Ok(policy)
    }

    pub const fn logical_error_per_round(&self) -> Probability {
        self.logical_error_per_round
    }

    pub const fn loss_detection_rate(&self) -> Probability {
        self.loss_detection_rate
    }

    pub const fn erasure_conversion_gain(&self) -> Probability {
        self.erasure_conversion_gain
    }

    pub const fn action(&self) -> &FaultAction {
        &self.action
    }

    pub const fn retry_policy(&self) -> Option<&RetryPolicy> {
        self.retry_policy.as_ref()
    }

    pub fn with_retry_policy(mut self, retry_policy: RetryPolicy) -> Result<Self, EngineV2Error> {
        self.retry_policy = Some(retry_policy);
        self.validate()?;
        Ok(self)
    }

    pub fn detection_enabled(&self) -> bool {
        self.logical_error_per_round.units() != 0
            || self.loss_detection_rate.units() != 0
            || self.erasure_conversion_gain.units() != 0
    }

    pub fn validate(&self) -> Result<(), EngineV2Error> {
        self.action.validate()?;
        match (&self.action, &self.retry_policy) {
            (FaultAction::Retry { scope, delay }, Some(policy))
                if policy.scope() == *scope && policy.delay() == *delay =>
            {
                policy.validate()
            }
            (FaultAction::Retry { .. }, Some(_)) => Err(EngineV2Error::ModelValidation(
                "QEC retry action and retry policy disagree".to_string(),
            )),
            (FaultAction::Retry { .. }, None) => Err(EngineV2Error::ModelValidation(
                "QEC retry action has no retry policy".to_string(),
            )),
            (_, None) => Ok(()),
            (_, Some(_)) => Err(EngineV2Error::ModelValidation(
                "non-retry QEC fault action carries a retry policy".to_string(),
            )),
        }
    }

    pub(crate) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_bytes(b"QFP2")?;
        sink.write_u64(self.logical_error_per_round.units())?;
        sink.write_u64(self.loss_detection_rate.units())?;
        sink.write_u64(self.erasure_conversion_gain.units())?;
        self.action.encode_signature(sink)?;
        match &self.retry_policy {
            Some(policy) => {
                sink.write_u8(1)?;
                policy.encode_signature(sink)
            }
            None => sink.write_u8(0),
        }
    }
}

impl Default for QecFaultPolicy {
    fn default() -> Self {
        Self {
            logical_error_per_round: Probability::from_units(0)
                .expect("zero is a valid probability"),
            loss_detection_rate: Probability::from_units(0).expect("zero is a valid probability"),
            erasure_conversion_gain: Probability::from_units(0)
                .expect("zero is a valid probability"),
            action: FaultAction::FailJob,
            retry_policy: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum QecDetectionDrawKindV1 {
    LogicalError,
    LossDetection,
    ErasureConversion,
}

impl QecDetectionDrawKindV1 {
    const fn draw(self) -> u64 {
        match self {
            Self::LogicalError => 0,
            Self::LossDetection => 1,
            Self::ErasureConversion => 2,
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct QecRoundRandomKeyV1 {
    pub identity: LogicalOpId,
    pub kind: QecDetectionDrawKindV1,
}

impl QecRoundRandomKeyV1 {
    pub fn new(identity: LogicalOpId, kind: QecDetectionDrawKindV1) -> Self {
        Self { identity, kind }
    }

    pub fn random_key(&self) -> RandomKey {
        let mut coordinates = self
            .identity
            .scope
            .coordinates()
            .iter()
            .map(|coordinate| ControlCoordinate::Spawn {
                template: coordinate.spawn,
                generation: coordinate.generation,
            })
            .collect::<Vec<_>>();
        coordinates.extend([
            ControlCoordinate::Sequence {
                template: self.identity.template,
                index: self.identity.iteration,
            },
            ControlCoordinate::Conditional {
                template: self.identity.template,
                choice: self.identity.branch,
            },
            ControlCoordinate::Retry {
                template: self.identity.template,
                attempt: self.identity.attempt,
            },
            ControlCoordinate::Spawn {
                template: self.identity.template,
                generation: self.identity.instance,
            },
        ]);
        RandomKey::new(
            DecisionIdentity {
                job: self.identity.job,
                site: self.identity.template,
                path: ExecutionPath::new(self.identity.template, coordinates),
            },
            QEC_DETECTION_RANDOM_STREAM_V1,
            self.kind.draw(),
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QecDetectionDrawV1 {
    pub key: QecRoundRandomKeyV1,
    pub result: u64,
    pub hit: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QecRoundDetection {
    pub identity: LogicalOpId,
    pub seed_authority: u64,
    pub logical_error: bool,
    pub detected_loss: bool,
    pub erasure_hint: bool,
    pub draws: [QecDetectionDrawV1; 3],
    resolved_action: Option<FaultAction>,
}

impl QecRoundDetection {
    pub(crate) fn evaluate(
        policy: &QecFaultPolicy,
        identity: &LogicalOpId,
        seed_authority: u64,
    ) -> Self {
        let rng = DeterministicRng::new(seed_authority);
        let kinds = [
            QecDetectionDrawKindV1::LogicalError,
            QecDetectionDrawKindV1::LossDetection,
            QecDetectionDrawKindV1::ErasureConversion,
        ];
        let probabilities = [
            policy.logical_error_per_round,
            policy.loss_detection_rate,
            policy.erasure_conversion_gain,
        ];
        let draws = std::array::from_fn(|index| {
            let key = QecRoundRandomKeyV1::new(identity.clone(), kinds[index]);
            let result = rng.sample_u64(key.random_key());
            QecDetectionDrawV1 {
                key,
                result,
                hit: probability_hit(result, probabilities[index]),
            }
        });
        let logical_error = draws[0].hit;
        let detected_loss = draws[1].hit;
        let erasure_hint = detected_loss && draws[2].hit;
        Self {
            identity: identity.clone(),
            seed_authority,
            logical_error,
            detected_loss,
            erasure_hint,
            draws,
            resolved_action: logical_error.then(|| policy.action.clone()),
        }
    }

    pub const fn draws(&self) -> &[QecDetectionDrawV1; 3] {
        &self.draws
    }

    pub const fn resolved_action(&self) -> Option<&FaultAction> {
        self.resolved_action.as_ref()
    }

    pub(crate) fn validate(
        &self,
        policy: &QecFaultPolicy,
        identity: &LogicalOpId,
    ) -> Result<(), EngineV2Error> {
        let expected = Self::evaluate(policy, identity, self.seed_authority);
        if self != &expected {
            return Err(EngineV2Error::KernelInvariant {
                phase: "qec-detection",
                message: "QEC detection evidence is not the exact keyed outcome".to_string(),
            });
        }
        Ok(())
    }

    pub(crate) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_bytes(b"QRD1")?;
        sink.write_u64(self.seed_authority)?;
        for draw in &self.draws {
            let random_key = draw.key.random_key();
            sink.write_len_prefixed(
                &random_key.decision.canonical_bytes(),
                "QEC random decision identity",
            )?;
            sink.write_u64(random_key.stream)?;
            sink.write_u64(random_key.draw)?;
            sink.write_u64(draw.result)?;
            sink.write_u8(u8::from(draw.hit))?;
        }
        sink.write_u8(u8::from(self.logical_error))?;
        sink.write_u8(u8::from(self.detected_loss))?;
        sink.write_u8(u8::from(self.erasure_hint))?;
        match &self.resolved_action {
            Some(action) => {
                sink.write_u8(1)?;
                action.encode_signature(sink)
            }
            None => sink.write_u8(0),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub struct QecDetectionState {
    pub logical_errors: u64,
    pub detected_losses: u64,
    pub erasure_hints: u64,
}

impl QecDetectionState {
    pub(crate) fn after(self, outcome: &QecRoundDetection) -> Result<Self, EngineV2Error> {
        Ok(Self {
            logical_errors: checked_counter_add(self.logical_errors, outcome.logical_error)?,
            detected_losses: checked_counter_add(self.detected_losses, outcome.detected_loss)?,
            erasure_hints: checked_counter_add(self.erasure_hints, outcome.erasure_hint)?,
        })
    }

    pub(crate) fn encode_signature(
        self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_u64(self.logical_errors)?;
        sink.write_u64(self.detected_losses)?;
        sink.write_u64(self.erasure_hints)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QecDecodeRequest {
    pub key: QecWindowKey,
    pub input_first_round: u64,
    pub input_end_round_exclusive: u64,
    pub detected_loss_rounds: Vec<u64>,
    pub erasure_rounds: Vec<u64>,
    pub detected_losses: u64,
    pub erasure_hints: u64,
}

fn probability_hit(result: u64, probability: Probability) -> bool {
    let bucket = ((u128::from(result) * u128::from(Probability::DENOMINATOR)) >> 64) as u64;
    bucket < probability.units()
}

fn checked_counter_add(value: u64, increment: bool) -> Result<u64, EngineV2Error> {
    value
        .checked_add(u64::from(increment))
        .ok_or(EngineV2Error::IdentityOverflow("QEC detection counter"))
}
