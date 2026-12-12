use super::{
    encode_template_ids, BTreeSet, CanonicalSignatureSink, EngineV2Error, OperationTemplate,
    OwnershipTemplate, TemplateId, TransferTemplate,
};

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct SequenceTemplate {
    pub children: Vec<TemplateId>,
}

impl SequenceTemplate {
    pub fn new(children: Vec<TemplateId>) -> Self {
        Self { children }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ForkTemplate {
    pub children: Vec<TemplateId>,
    pub join: TemplateId,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct JoinTemplate {
    pub expected_children: u32,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum LoopBound {
    Count(u64),
    Runtime,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct LoopTemplate {
    pub body: TemplateId,
    pub bound: LoopBound,
}

impl LoopTemplate {
    pub const fn new(body: TemplateId, iterations: u64) -> Self {
        Self {
            body,
            bound: LoopBound::Count(iterations),
        }
    }

    pub const fn runtime(body: TemplateId) -> Self {
        Self {
            body,
            bound: LoopBound::Runtime,
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ConditionalTemplate {
    pub branches: Vec<TemplateId>,
    pub resolver: Option<BranchResolver>,
}

impl ConditionalTemplate {
    pub fn new(branches: Vec<TemplateId>) -> Self {
        Self {
            branches,
            resolver: None,
        }
    }

    pub fn with_resolver(
        branches: Vec<TemplateId>,
        resolver: BranchResolver,
    ) -> Result<Self, EngineV2Error> {
        resolver.validate(branches.len())?;
        Ok(Self {
            branches,
            resolver: Some(resolver),
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Probability(pub(super) u64);

impl Probability {
    pub const DENOMINATOR: u64 = 1_000_000_000_000;

    pub fn from_units(units: u64) -> Result<Self, EngineV2Error> {
        if units > Self::DENOMINATOR {
            return Err(EngineV2Error::ModelValidation(
                "probability units exceed the fixed denominator".to_string(),
            ));
        }
        Ok(Self(units))
    }

    pub fn from_ratio(numerator: u64, denominator: u64) -> Result<Self, EngineV2Error> {
        if denominator == 0 {
            return Err(EngineV2Error::ModelValidation(
                "probability ratio is not exactly representable".to_string(),
            ));
        }
        if numerator > denominator {
            return Err(EngineV2Error::ModelValidation(
                "probability ratio exceeds one".to_string(),
            ));
        }
        let scaled = u128::from(numerator) * u128::from(Self::DENOMINATOR);
        let denominator = u128::from(denominator);
        if scaled % denominator != 0 {
            return Err(EngineV2Error::ModelValidation(
                "probability ratio is not exactly representable".to_string(),
            ));
        }
        let units = u64::try_from(scaled / denominator).map_err(|_| {
            EngineV2Error::ModelValidation("probability ratio exceeds supported range".to_string())
        })?;
        Self::from_units(units)
    }

    pub const fn units(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DecisionSiteId(pub u64);

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct QualityLoadSheddingDecision {
    pub extra_reads: u64,
    pub size_gate_exceeded: bool,
    pub relative_amplification_gate_exceeded: bool,
    pub time_advantage_factor_bits: u64,
    pub generated_tasks: Vec<TemplateId>,
    pub first_pending_pre_dqc_probe: Option<TemplateId>,
    pub send_dqc: TemplateId,
    pub dqc_controller: TemplateId,
    pub dqc_service: TemplateId,
}

impl QualityLoadSheddingDecision {
    pub(super) fn validate(&self) -> Result<(), EngineV2Error> {
        let factor = f64::from_bits(self.time_advantage_factor_bits);
        if !factor.is_finite() || factor <= 0.0 {
            return Err(EngineV2Error::ModelValidation(
                "quality load-shedding time-advantage factor must be finite and positive"
                    .to_string(),
            ));
        }
        if (self.extra_reads == 0) != self.generated_tasks.is_empty()
            || (!self.generated_tasks.is_empty() && self.generated_tasks.len() != 4)
        {
            return Err(EngineV2Error::ModelValidation(
                "quality load shedding requires zero or four generated tasks".to_string(),
            ));
        }

        let mut references = BTreeSet::new();
        for template in self.generated_tasks.iter().copied().chain([
            self.send_dqc,
            self.dqc_controller,
            self.dqc_service,
        ]) {
            if !references.insert(template) {
                return Err(EngineV2Error::ModelValidation(
                    "quality load-shedding template references must be distinct".to_string(),
                ));
            }
        }
        if let Some(probe) = self.first_pending_pre_dqc_probe {
            if !references.insert(probe) {
                return Err(EngineV2Error::ModelValidation(
                    "quality load-shedding template references must be distinct".to_string(),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_u64(self.extra_reads)?;
        sink.write_u8(u8::from(self.size_gate_exceeded))?;
        sink.write_u8(u8::from(self.relative_amplification_gate_exceeded))?;
        sink.write_u64(self.time_advantage_factor_bits)?;
        encode_template_ids(sink, &self.generated_tasks)?;
        match self.first_pending_pre_dqc_probe {
            Some(template) => {
                sink.write_u8(1)?;
                sink.write_u32(template.0)?;
            }
            None => sink.write_u8(0)?,
        }
        sink.write_u32(self.send_dqc.0)?;
        sink.write_u32(self.dqc_controller.0)?;
        sink.write_u32(self.dqc_service.0)
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum AdaptivePredicate {
    QualityThreshold {
        threshold: Probability,
        inclusive: bool,
    },
    QualityLoadShedding(QualityLoadSheddingDecision),
}

impl AdaptivePredicate {
    pub(super) fn validate(&self) -> Result<(), EngineV2Error> {
        match self {
            Self::QualityThreshold { .. } => Ok(()),
            Self::QualityLoadShedding(decision) => decision.validate(),
        }
    }

    pub(super) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        match self {
            Self::QualityThreshold {
                threshold,
                inclusive,
            } => {
                sink.write_u8(0)?;
                sink.write_u64(threshold.units())?;
                sink.write_u8(u8::from(*inclusive))?;
            }
            Self::QualityLoadShedding(decision) => {
                sink.write_u8(1)?;
                decision.encode_signature(sink)?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum BranchResolver {
    Deterministic {
        branch: u32,
    },
    KeyedRandom {
        site: DecisionSiteId,
        probabilities: Vec<Probability>,
    },
    Adaptive {
        site: DecisionSiteId,
        predicate: AdaptivePredicate,
    },
}

impl BranchResolver {
    pub(super) fn validate(&self, branch_count: usize) -> Result<(), EngineV2Error> {
        match self {
            Self::Deterministic { branch } => {
                let branch = usize::try_from(*branch).map_err(|_| {
                    EngineV2Error::ModelValidation(
                        "deterministic branch index is out of range".to_string(),
                    )
                })?;
                if branch >= branch_count {
                    return Err(EngineV2Error::ModelValidation(
                        "deterministic branch index is out of range".to_string(),
                    ));
                }
            }
            Self::KeyedRandom { probabilities, .. } => {
                if probabilities.is_empty() || probabilities.len() != branch_count {
                    return Err(EngineV2Error::ModelValidation(
                        "keyed-random resolver requires one probability per branch".to_string(),
                    ));
                }
                let total = probabilities.iter().try_fold(0_u64, |total, probability| {
                    total.checked_add(probability.units()).ok_or_else(|| {
                        EngineV2Error::ModelValidation(
                            "keyed-random probability partition overflow".to_string(),
                        )
                    })
                })?;
                if total != Probability::DENOMINATOR {
                    return Err(EngineV2Error::ModelValidation(
                        "keyed-random probabilities must exactly partition the denominator"
                            .to_string(),
                    ));
                }
            }
            Self::Adaptive { predicate, .. } => {
                if branch_count != 2 {
                    return Err(EngineV2Error::ModelValidation(
                        "adaptive resolver requires exactly two branches".to_string(),
                    ));
                }
                predicate.validate()?;
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn append_signature(&self, bytes: &mut Vec<u8>) {
        self.encode_signature(bytes)
            .expect("Vec-backed branch-resolver signatures are infallible");
    }

    pub(super) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        match self {
            Self::Deterministic { branch } => {
                sink.write_u8(0)?;
                sink.write_u32(*branch)?;
            }
            Self::KeyedRandom {
                site,
                probabilities,
            } => {
                sink.write_u8(1)?;
                sink.write_u64(site.0)?;
                sink.write_len(probabilities.len(), "branch probability count")?;
                for probability in probabilities {
                    sink.write_u64(probability.units())?;
                }
            }
            Self::Adaptive { site, predicate } => {
                sink.write_u8(2)?;
                sink.write_u64(site.0)?;
                predicate.encode_signature(sink)?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct RetryTemplate {
    pub body: TemplateId,
    pub max_attempts: u32,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct SpawnTemplate {
    pub child: TemplateId,
    pub count: Option<u64>,
    pub spec: Option<SpawnSpec>,
}

impl SpawnTemplate {
    pub fn with_spec(child: TemplateId, spec: SpawnSpec) -> Result<Self, EngineV2Error> {
        let template = Self {
            child,
            count: None,
            spec: Some(spec),
        };
        template.validate()?;
        Ok(template)
    }

    pub(super) fn validate(&self) -> Result<(), EngineV2Error> {
        match &self.spec {
            Some(_) if self.count.is_some() => Err(EngineV2Error::ModelValidation(
                "spec-bearing spawn must not declare a static count".to_string(),
            )),
            Some(spec) => spec.validate(),
            None => Ok(()),
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum SpawnSpec {
    CuttingFragments { count: u64, max_in_flight: u32 },
}

impl SpawnSpec {
    pub(super) fn validate(&self) -> Result<(), EngineV2Error> {
        match self {
            Self::CuttingFragments {
                count,
                max_in_flight,
            } if *count == 0 || *max_in_flight == 0 || u64::from(*max_in_flight) > *count => {
                Err(EngineV2Error::ModelValidation(
                    "cutting fragments require finite count and bounded in-flight concurrency"
                        .to_string(),
                ))
            }
            Self::CuttingFragments { .. } => Ok(()),
        }
    }

    pub(super) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        match self {
            Self::CuttingFragments {
                count,
                max_in_flight,
            } => {
                sink.write_u8(0)?;
                sink.write_u64(*count)?;
                sink.write_u32(*max_in_flight)?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct BarrierTemplate {
    pub participants: u32,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct WindowTemplate {
    pub body: TemplateId,
    pub count: u64,
    pub max_in_flight: u32,
}

impl WindowTemplate {
    pub fn new(body: TemplateId, count: u64, max_in_flight: u32) -> Result<Self, EngineV2Error> {
        let template = Self {
            body,
            count,
            max_in_flight,
        };
        template.validate()?;
        Ok(template)
    }

    pub(super) fn validate(&self) -> Result<(), EngineV2Error> {
        if self.count == 0 || self.max_in_flight == 0 || u64::from(self.max_in_flight) > self.count
        {
            return Err(EngineV2Error::ModelValidation(
                "windows require finite count and bounded in-flight concurrency".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct AcquireTemplate {
    pub ownership: OwnershipTemplate,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ReleaseTemplate {
    pub ownership: OwnershipTemplate,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct DqcOwnershipLifecycle {
    pub acquire: TemplateId,
    pub services: Vec<TemplateId>,
    pub release: TemplateId,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum NodeTemplate {
    Operation(OperationTemplate),
    Sequence(SequenceTemplate),
    Fork(ForkTemplate),
    Join(JoinTemplate),
    Loop(LoopTemplate),
    Conditional(ConditionalTemplate),
    Retry(RetryTemplate),
    Spawn(SpawnTemplate),
    Barrier(BarrierTemplate),
    Window(WindowTemplate),
    Transfer(TransferTemplate),
    Acquire(AcquireTemplate),
    Release(ReleaseTemplate),
}

impl NodeTemplate {
    pub(super) fn validate_local(&self) -> Result<(), EngineV2Error> {
        match self {
            Self::Operation(template) => template.validate()?,
            Self::Conditional(template) => {
                if let Some(resolver) = &template.resolver {
                    resolver.validate(template.branches.len())?;
                }
            }
            Self::Spawn(template) => template.validate()?,
            Self::Window(template) => template.validate()?,
            Self::Transfer(template) if template.stage.is_empty() => {
                return Err(EngineV2Error::ModelValidation(
                    "transfer stage must not be empty".to_string(),
                ));
            }
            _ => {}
        }
        Ok(())
    }

    pub fn referenced_templates(&self) -> Vec<TemplateId> {
        match self {
            Self::Operation(_)
            | Self::Barrier(_)
            | Self::Transfer(_)
            | Self::Acquire(_)
            | Self::Release(_) => Vec::new(),
            Self::Sequence(template) => template.children.clone(),
            Self::Fork(template) => {
                let mut references = template.children.clone();
                references.push(template.join);
                references
            }
            Self::Join(_) => Vec::new(),
            Self::Loop(template) => vec![template.body],
            Self::Conditional(template) => template.branches.clone(),
            Self::Retry(template) => vec![template.body],
            Self::Spawn(template) => vec![template.child],
            Self::Window(template) => vec![template.body],
        }
    }
}
