mod behavior;
mod binding;
mod descriptor;
mod fallback;
mod key;
#[cfg(test)]
#[path = "../../tests/workload/structural/formula.rs"]
mod tests;

pub(crate) use behavior::StructuralBehaviorPartition;
#[cfg(test)]
use binding::with_endpoint_eligibility;
pub(crate) use binding::{BindingEligibilityFormula, ResourceBindingFormula};
pub(crate) use descriptor::StructuralFamilyDescriptor;
pub use fallback::StructuralFallbackReason;
pub(crate) use key::StructuralFamilyKey;

use std::sync::Arc;

use crate::engine_v2::foundation::limits::{CanonicalSignatureSink, ConstructionContext};
use crate::engine_v2::foundation::{
    ConstructionLimitKind, ControlCoordinate, EngineV2Error, ExecutionPath, ExecutionScope,
    InstanceId, InstanceRange, JobId, LogicalOpId, SequenceId, SequenceRange, SpawnCoordinate,
    TemplateId,
};

use super::{NodeTemplate, OperationIterationPartition, OperationTemplate, Program};

const STRUCTURAL_SCHEMA_VERSION: u16 = 1;
const PROGRAM_AUTHORITY_SCHEMA: &[u8; 4] = b"SPA2";
const DOMAIN_SCHEMA: &[u8; 4] = b"SDM1";
const PATH_FORMULA_SCHEMA: &[u8; 4] = b"SPF1";
const BINDING_FORMULA_SCHEMA: &[u8; 4] = b"RBF1";
const LEAF_FORMULA_SCHEMA: &[u8; 4] = b"SLF2";
const FAMILY_DESCRIPTOR_SCHEMA: &[u8; 4] = b"SFD2";

fn encode_schema(
    sink: &mut dyn CanonicalSignatureSink,
    schema: &[u8; 4],
) -> Result<(), EngineV2Error> {
    sink.write_bytes(schema)?;
    sink.write_u16(STRUCTURAL_SCHEMA_VERSION)
}

fn check_count(count: usize, limit: u32, authority: &'static str) -> Result<(), EngineV2Error> {
    let requested = u64::try_from(count).map_err(|_| EngineV2Error::IdentityOverflow(authority))?;
    if requested > u64::from(limit) {
        return Err(EngineV2Error::ConstructionLimit {
            authority,
            kind: ConstructionLimitKind::Count,
            requested,
            limit: u64::from(limit),
        });
    }
    Ok(())
}

fn check_depth(count: usize, limit: u32, authority: &'static str) -> Result<(), EngineV2Error> {
    let requested = u64::try_from(count).map_err(|_| EngineV2Error::IdentityOverflow(authority))?;
    if requested > u64::from(limit) {
        return Err(EngineV2Error::ConstructionLimit {
            authority,
            kind: ConstructionLimitKind::Depth,
            requested,
            limit: u64::from(limit),
        });
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralProgramAuthority {
    job: JobId,
    root: TemplateId,
    program_revision: u64,
    program_signature: Arc<[u8]>,
    normalized_signature: Arc<[u8]>,
}

impl StructuralProgramAuthority {
    pub(crate) fn new(
        program: &Program,
        job: JobId,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        program.validate()?;
        let root = program.root(job)?;
        let program_signature = program.bounded_normalized_signature(context)?;
        let program_revision = program.revision();
        let normalized_signature =
            context.build_signature("structural program authority signature", |sink| {
                Self::encode_fields(
                    job,
                    root,
                    program_revision,
                    program_signature.as_ref(),
                    sink,
                )
            })?;
        Ok(Self {
            job,
            root,
            program_revision,
            program_signature,
            normalized_signature,
        })
    }

    pub(crate) const fn job(&self) -> JobId {
        self.job
    }

    pub(crate) const fn root(&self) -> TemplateId {
        self.root
    }

    pub(crate) const fn program_revision(&self) -> u64 {
        self.program_revision
    }

    pub(crate) fn normalized_signature(&self) -> &[u8] {
        self.normalized_signature.as_ref()
    }

    pub(crate) fn normalized_signature_arc(&self) -> Arc<[u8]> {
        Arc::clone(&self.normalized_signature)
    }

    pub(crate) fn validate(&self, context: &ConstructionContext<'_>) -> Result<(), EngineV2Error> {
        if self.program_signature.is_empty() {
            return Err(EngineV2Error::ModelValidation(
                "structural program authority has an empty program signature".to_string(),
            ));
        }
        context.verify_signature(
            self.normalized_signature.as_ref(),
            "structural program authority signature",
            |sink| {
                Self::encode_fields(
                    self.job,
                    self.root,
                    self.program_revision,
                    self.program_signature.as_ref(),
                    sink,
                )
            },
        )
    }

    pub(crate) fn validate_against(
        &self,
        program: &Program,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        if program.revision() != self.program_revision {
            return Err(EngineV2Error::ModelValidation(
                "structural program authority has a stale program revision".to_string(),
            ));
        }
        program.validate()?;
        if program.root(self.job)? != self.root {
            return Err(EngineV2Error::ModelValidation(
                "structural program authority has a stale program root".to_string(),
            ));
        }
        program.verify_normalized_signature(self.program_signature.as_ref(), context)?;
        self.validate(context)
    }

    fn encode_fields(
        job: JobId,
        root: TemplateId,
        program_revision: u64,
        program_signature: &[u8],
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        encode_schema(sink, PROGRAM_AUTHORITY_SCHEMA)?;
        sink.write_i64(job.0)?;
        sink.write_u32(root.0)?;
        sink.write_u64(program_revision)?;
        sink.write_len_prefixed(program_signature, "program authority content length")
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct StructuralDomain {
    start: u64,
    len: u64,
    normalized_signature: Arc<[u8]>,
}

impl StructuralDomain {
    pub(crate) fn new(
        start: u64,
        len: u64,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        if len == 0 {
            return Err(EngineV2Error::ModelValidation(
                "structural domain must not be empty".to_string(),
            ));
        }
        start
            .checked_add(len)
            .ok_or(EngineV2Error::IdentityOverflow("structural domain"))?;
        let normalized_signature = context
            .build_signature("structural domain signature", |sink| {
                Self::encode_fields(start, len, sink)
            })?;
        Ok(Self {
            start,
            len,
            normalized_signature,
        })
    }

    pub(crate) const fn start(&self) -> u64 {
        self.start
    }

    pub(crate) const fn len(&self) -> u64 {
        self.len
    }

    pub(crate) fn end_exclusive(&self) -> u64 {
        self.start
            .checked_add(self.len)
            .expect("structural-domain construction validated its endpoint")
    }

    pub(crate) fn contains(&self, ordinal: u64) -> bool {
        ordinal >= self.start && ordinal < self.end_exclusive()
    }

    pub(crate) fn relative_offset(&self, ordinal: u64) -> Result<u64, EngineV2Error> {
        if !self.contains(ordinal) {
            return Err(EngineV2Error::ModelValidation(
                "structural ordinal is outside its domain".to_string(),
            ));
        }
        Ok(ordinal - self.start)
    }

    pub(crate) fn normalized_signature(&self) -> &[u8] {
        self.normalized_signature.as_ref()
    }

    pub(crate) fn validate(&self, context: &ConstructionContext<'_>) -> Result<(), EngineV2Error> {
        if self.len == 0 || self.start.checked_add(self.len).is_none() {
            return Err(EngineV2Error::ModelValidation(
                "structural domain is empty or overflowing".to_string(),
            ));
        }
        context.verify_signature(
            self.normalized_signature.as_ref(),
            "structural domain signature",
            |sink| Self::encode_fields(self.start, self.len, sink),
        )
    }

    fn encode_fields(
        start: u64,
        len: u64,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        encode_schema(sink, DOMAIN_SCHEMA)?;
        sink.write_u64(start)?;
        sink.write_u64(len)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum SelectorFormula {
    Constant {
        value: u64,
    },
    Affine {
        first: u64,
        stride: u64,
    },
    // Staged mixed-radix structural families retain this selector in the canonical IR.
    #[allow(dead_code)]
    RadixDigit {
        first: u64,
        divisor: u64,
        modulus: u64,
    },
}

impl SelectorFormula {
    pub(crate) const fn constant(value: u64) -> Self {
        Self::Constant { value }
    }

    pub(crate) const fn affine(first: u64, stride: u64) -> Self {
        Self::Affine { first, stride }
    }

    #[cfg(test)]
    pub(crate) const fn radix_digit(first: u64, divisor: u64, modulus: u64) -> Self {
        Self::RadixDigit {
            first,
            divisor,
            modulus,
        }
    }

    pub(crate) fn resolve(
        self,
        domain: &StructuralDomain,
        ordinal: u64,
    ) -> Result<u64, EngineV2Error> {
        let offset = domain.relative_offset(ordinal)?;
        self.resolve_relative(offset)
    }

    fn resolve_relative(self, offset: u64) -> Result<u64, EngineV2Error> {
        match self {
            Self::Constant { value } => Ok(value),
            Self::Affine { first, stride } => first
                .checked_add(
                    stride
                        .checked_mul(offset)
                        .ok_or(EngineV2Error::IdentityOverflow("affine selector"))?,
                )
                .ok_or(EngineV2Error::IdentityOverflow("affine selector")),
            Self::RadixDigit {
                first,
                divisor,
                modulus,
            } => {
                if divisor == 0 || modulus == 0 {
                    return Err(EngineV2Error::ModelValidation(
                        "radix selector requires nonzero divisor and modulus".to_string(),
                    ));
                }
                first
                    .checked_add((offset / divisor) % modulus)
                    .ok_or(EngineV2Error::IdentityOverflow("radix selector"))
            }
        }
    }

    pub(crate) fn maximum_over(self, domain: &StructuralDomain) -> Result<u64, EngineV2Error> {
        domain.validate_shape()?;
        let final_offset = domain.len - 1;
        match self {
            Self::Constant { value } => Ok(value),
            Self::Affine { .. } => self.resolve_relative(final_offset),
            Self::RadixDigit {
                first,
                divisor,
                modulus,
            } => {
                if divisor == 0 || modulus == 0 {
                    return Err(EngineV2Error::ModelValidation(
                        "radix selector requires nonzero divisor and modulus".to_string(),
                    ));
                }
                let maximum_digit = (final_offset / divisor).min(modulus - 1);
                first
                    .checked_add(maximum_digit)
                    .ok_or(EngineV2Error::IdentityOverflow("radix selector"))
            }
        }
    }

    pub(crate) fn constant_value(self) -> Option<u64> {
        match self {
            Self::Constant { value }
            | Self::Affine {
                first: value,
                stride: 0,
            } => Some(value),
            Self::Affine { .. } | Self::RadixDigit { .. } => None,
        }
    }

    fn validate_over(self, domain: &StructuralDomain) -> Result<(), EngineV2Error> {
        self.maximum_over(domain).map(|_| ())
    }

    fn encode(self, sink: &mut dyn CanonicalSignatureSink) -> Result<(), EngineV2Error> {
        match self {
            Self::Constant { value } => {
                sink.write_u8(0)?;
                sink.write_u64(value)
            }
            Self::Affine { first, stride } => {
                sink.write_u8(1)?;
                sink.write_u64(first)?;
                sink.write_u64(stride)
            }
            Self::RadixDigit {
                first,
                divisor,
                modulus,
            } => {
                sink.write_u8(2)?;
                sink.write_u64(first)?;
                sink.write_u64(divisor)?;
                sink.write_u64(modulus)
            }
        }
    }
}

impl StructuralDomain {
    fn validate_shape(&self) -> Result<(), EngineV2Error> {
        if self.len == 0 || self.start.checked_add(self.len).is_none() {
            return Err(EngineV2Error::ModelValidation(
                "structural domain is empty or overflowing".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum StructuralCoordinateFormula {
    Sequence {
        template: TemplateId,
        index: SelectorFormula,
    },
    ForkChild {
        template: TemplateId,
        index: SelectorFormula,
    },
    Loop {
        template: TemplateId,
        iteration: SelectorFormula,
    },
    Conditional {
        template: TemplateId,
        choice: SelectorFormula,
    },
    Retry {
        template: TemplateId,
        attempt: SelectorFormula,
    },
    Spawn {
        template: TemplateId,
        generation: SelectorFormula,
    },
    Window {
        template: TemplateId,
        generation: SelectorFormula,
    },
}

impl StructuralCoordinateFormula {
    pub(crate) const fn template(&self) -> TemplateId {
        match self {
            Self::Sequence { template, .. }
            | Self::ForkChild { template, .. }
            | Self::Loop { template, .. }
            | Self::Conditional { template, .. }
            | Self::Retry { template, .. }
            | Self::Spawn { template, .. }
            | Self::Window { template, .. } => *template,
        }
    }

    pub(crate) const fn selector(&self) -> SelectorFormula {
        match self {
            Self::Sequence { index, .. } | Self::ForkChild { index, .. } => *index,
            Self::Loop { iteration, .. } => *iteration,
            Self::Conditional { choice, .. } => *choice,
            Self::Retry { attempt, .. } => *attempt,
            Self::Spawn { generation, .. } | Self::Window { generation, .. } => *generation,
        }
    }

    fn validate_over(&self, domain: &StructuralDomain) -> Result<(), EngineV2Error> {
        self.selector().validate_over(domain)?;
        if matches!(
            self,
            Self::ForkChild { .. } | Self::Conditional { .. } | Self::Retry { .. }
        ) && self.selector().maximum_over(domain)? > u64::from(u32::MAX)
        {
            return Err(EngineV2Error::IdentityOverflow(
                "u32 structural coordinate selector",
            ));
        }
        Ok(())
    }

    fn resolve(
        &self,
        domain: &StructuralDomain,
        ordinal: u64,
    ) -> Result<ControlCoordinate, EngineV2Error> {
        let value = self.selector().resolve(domain, ordinal)?;
        let value_u32 = || {
            u32::try_from(value)
                .map_err(|_| EngineV2Error::IdentityOverflow("u32 structural coordinate"))
        };
        Ok(match self {
            Self::Sequence { template, .. } => ControlCoordinate::Sequence {
                template: *template,
                index: value,
            },
            Self::ForkChild { template, .. } => ControlCoordinate::ForkChild {
                template: *template,
                index: value_u32()?,
            },
            Self::Loop { template, .. } => ControlCoordinate::Loop {
                template: *template,
                iteration: value,
            },
            Self::Conditional { template, .. } => ControlCoordinate::Conditional {
                template: *template,
                choice: value_u32()?,
            },
            Self::Retry { template, .. } => ControlCoordinate::Retry {
                template: *template,
                attempt: value_u32()?,
            },
            Self::Spawn { template, .. } => ControlCoordinate::Spawn {
                template: *template,
                generation: value,
            },
            Self::Window { template, .. } => ControlCoordinate::Window {
                template: *template,
                generation: value,
            },
        })
    }

    fn encode(&self, sink: &mut dyn CanonicalSignatureSink) -> Result<(), EngineV2Error> {
        let tag = match self {
            Self::Sequence { .. } => 0,
            Self::ForkChild { .. } => 1,
            Self::Loop { .. } => 2,
            Self::Conditional { .. } => 3,
            Self::Retry { .. } => 4,
            Self::Spawn { .. } => 5,
            Self::Window { .. } => 6,
        };
        sink.write_u8(tag)?;
        sink.write_u32(self.template().0)?;
        self.selector().encode(sink)
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralPathFormula {
    root: TemplateId,
    domain: StructuralDomain,
    coordinates: Arc<[StructuralCoordinateFormula]>,
    normalized_signature: Arc<[u8]>,
}

impl StructuralPathFormula {
    pub(crate) fn new(
        root: TemplateId,
        domain: StructuralDomain,
        coordinates: Vec<StructuralCoordinateFormula>,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        check_count(
            coordinates.len(),
            context.limits().max_structural_atoms,
            "structural path coordinate count",
        )?;
        check_depth(
            coordinates.len(),
            context.limits().max_execution_path_depth,
            "structural execution-path depth",
        )?;
        domain.validate(context)?;
        for coordinate in &coordinates {
            coordinate.validate_over(&domain)?;
        }
        let normalized_signature = context
            .build_signature("structural path formula signature", |sink| {
                Self::encode_fields(root, &domain, &coordinates, sink)
            })?;
        let count = coordinates.len();
        let coordinates = context.build_arc_slice_exact(
            count,
            coordinates,
            context.limits().max_structural_atoms,
            "structural path coordinate count",
        )?;
        Ok(Self {
            root,
            domain,
            coordinates,
            normalized_signature,
        })
    }

    pub(crate) const fn root(&self) -> TemplateId {
        self.root
    }

    pub(crate) const fn domain(&self) -> &StructuralDomain {
        &self.domain
    }

    pub(crate) fn coordinates(&self) -> &[StructuralCoordinateFormula] {
        self.coordinates.as_ref()
    }

    pub(crate) fn proves_member_distinct_scopes(&self) -> Result<bool, EngineV2Error> {
        self.domain.validate_shape()?;
        if self.domain.len() == 1 {
            return Ok(true);
        }
        let mut radix_digits = Vec::new();
        for coordinate in self.coordinates.iter() {
            let StructuralCoordinateFormula::Spawn { generation, .. } = coordinate else {
                continue;
            };
            match *generation {
                SelectorFormula::Affine { stride, .. } if stride > 0 => return Ok(true),
                SelectorFormula::RadixDigit {
                    divisor, modulus, ..
                } => {
                    if divisor == 0 || modulus == 0 {
                        return Err(EngineV2Error::ModelValidation(
                            "spawn-scope radix selector requires nonzero divisor and modulus"
                                .to_string(),
                        ));
                    }
                    radix_digits.push((divisor, modulus));
                }
                _ => {}
            }
        }
        radix_digits.sort_unstable();
        let mut distinguished = 1_u64;
        for (divisor, modulus) in radix_digits {
            if divisor != distinguished {
                continue;
            }
            distinguished = distinguished.saturating_mul(modulus);
            if distinguished >= self.domain.len() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) fn ordinal_for_scope(
        &self,
        scope: &ExecutionScope,
    ) -> Result<Option<u64>, EngineV2Error> {
        self.domain.validate_shape()?;
        if self.spawn_coordinates().count() != scope.coordinates().len()
            || self
                .spawn_coordinates()
                .zip(scope.coordinates())
                .any(|((template, _), coordinate)| template != coordinate.spawn)
        {
            return Ok(None);
        }

        let mut affine_offset = None;
        for ((_, selector), coordinate) in self.spawn_coordinates().zip(scope.coordinates()) {
            let SelectorFormula::Affine { first, stride } = selector else {
                continue;
            };
            if stride == 0 {
                continue;
            }
            let Some(delta) = coordinate.generation.checked_sub(first) else {
                return Ok(None);
            };
            if delta % stride != 0 {
                return Ok(None);
            }
            let offset = delta / stride;
            if affine_offset
                .replace(offset)
                .is_some_and(|prior| prior != offset)
            {
                return Ok(None);
            }
        }

        let offset = if let Some(offset) = affine_offset {
            offset
        } else if self.domain.len() == 1 {
            0
        } else {
            let mut distinguished = 1_u64;
            let mut offset = 0_u64;
            while distinguished < self.domain.len() {
                let digit = self
                    .spawn_coordinates()
                    .zip(scope.coordinates())
                    .filter_map(|((_, selector), coordinate)| match selector {
                        SelectorFormula::RadixDigit {
                            first,
                            divisor,
                            modulus,
                        } if divisor == distinguished && modulus > 1 => {
                            Some((modulus, first, coordinate.generation))
                        }
                        _ => None,
                    })
                    .min_by_key(|(modulus, _, _)| *modulus);
                let Some((modulus, first, generation)) = digit else {
                    return Ok(None);
                };
                let Some(digit) = generation.checked_sub(first) else {
                    return Ok(None);
                };
                if digit >= modulus {
                    return Ok(None);
                }
                offset = offset
                    .checked_add(
                        digit
                            .checked_mul(distinguished)
                            .ok_or(EngineV2Error::IdentityOverflow("spawn-scope radix inverse"))?,
                    )
                    .ok_or(EngineV2Error::IdentityOverflow("spawn-scope radix inverse"))?;
                distinguished = distinguished
                    .checked_mul(modulus)
                    .ok_or(EngineV2Error::IdentityOverflow("spawn-scope radix inverse"))?;
            }
            offset
        };
        if offset >= self.domain.len() {
            return Ok(None);
        }
        for ((_, selector), coordinate) in self.spawn_coordinates().zip(scope.coordinates()) {
            if selector.resolve_relative(offset)? != coordinate.generation {
                return Ok(None);
            }
        }
        Ok(Some(self.domain.start().checked_add(offset).ok_or(
            EngineV2Error::IdentityOverflow("structural scope inverse ordinal"),
        )?))
    }

    fn spawn_coordinates(&self) -> impl Iterator<Item = (TemplateId, SelectorFormula)> + '_ {
        self.coordinates
            .iter()
            .filter_map(|coordinate| match coordinate {
                StructuralCoordinateFormula::Spawn {
                    template,
                    generation,
                } => Some((*template, *generation)),
                _ => None,
            })
    }

    pub(crate) fn normalized_signature(&self) -> &[u8] {
        self.normalized_signature.as_ref()
    }

    pub(crate) fn resolve(
        &self,
        ordinal: u64,
        context: &ConstructionContext<'_>,
    ) -> Result<ExecutionPath, EngineV2Error> {
        self.domain.relative_offset(ordinal)?;
        ExecutionPath::try_new_bounded(
            self.root,
            self.coordinates.len(),
            self.coordinates
                .iter()
                .map(|coordinate| coordinate.resolve(&self.domain, ordinal)),
            context,
        )
    }

    pub(crate) fn validate(&self, context: &ConstructionContext<'_>) -> Result<(), EngineV2Error> {
        check_count(
            self.coordinates.len(),
            context.limits().max_structural_atoms,
            "structural path coordinate count",
        )?;
        check_depth(
            self.coordinates.len(),
            context.limits().max_execution_path_depth,
            "structural execution-path depth",
        )?;
        self.domain.validate(context)?;
        for coordinate in self.coordinates.iter() {
            coordinate.validate_over(&self.domain)?;
        }
        context.verify_signature(
            self.normalized_signature.as_ref(),
            "structural path formula signature",
            |sink| Self::encode_fields(self.root, &self.domain, self.coordinates.as_ref(), sink),
        )
    }

    pub(crate) fn validate_against(
        &self,
        program: &Program,
        job: JobId,
        endpoint: TemplateId,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        self.validate(context)?;
        super::validate_structural_path_endpoint(program, job, endpoint, self)
    }

    fn encode_fields(
        root: TemplateId,
        domain: &StructuralDomain,
        coordinates: &[StructuralCoordinateFormula],
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        encode_schema(sink, PATH_FORMULA_SCHEMA)?;
        sink.write_u32(root.0)?;
        sink.write_len_prefixed(
            domain.normalized_signature(),
            "structural path domain signature length",
        )?;
        sink.write_len(coordinates.len(), "structural path coordinate count")?;
        for coordinate in coordinates {
            coordinate.encode(sink)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralLeafFormula {
    template: TemplateId,
    path: StructuralPathFormula,
    iteration: SelectorFormula,
    branch: SelectorFormula,
    attempt: SelectorFormula,
    normalized_signature: Arc<[u8]>,
}

impl StructuralLeafFormula {
    pub(crate) fn new(
        template: TemplateId,
        path: StructuralPathFormula,
        iteration: SelectorFormula,
        branch: SelectorFormula,
        attempt: SelectorFormula,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        path.validate(context)?;
        iteration.validate_over(path.domain())?;
        branch.validate_over(path.domain())?;
        attempt.validate_over(path.domain())?;
        if branch.maximum_over(path.domain())? > u64::from(u32::MAX)
            || attempt.maximum_over(path.domain())? > u64::from(u32::MAX)
        {
            return Err(EngineV2Error::IdentityOverflow(
                "structural leaf branch or attempt",
            ));
        }
        let normalized_signature = context
            .build_signature("structural leaf formula signature", |sink| {
                Self::encode_fields(template, &path, iteration, branch, attempt, sink)
            })?;
        Ok(Self {
            template,
            path,
            iteration,
            branch,
            attempt,
            normalized_signature,
        })
    }

    pub(crate) const fn template(&self) -> TemplateId {
        self.template
    }

    pub(crate) const fn path(&self) -> &StructuralPathFormula {
        &self.path
    }

    pub(crate) const fn iteration_selector(&self) -> SelectorFormula {
        self.iteration
    }

    pub(crate) fn normalized_signature(&self) -> &[u8] {
        self.normalized_signature.as_ref()
    }

    pub(crate) fn normalized_signature_arc(&self) -> Arc<[u8]> {
        Arc::clone(&self.normalized_signature)
    }

    pub(crate) fn validate(&self, context: &ConstructionContext<'_>) -> Result<(), EngineV2Error> {
        self.path.validate(context)?;
        self.iteration.validate_over(self.path.domain())?;
        self.branch.validate_over(self.path.domain())?;
        self.attempt.validate_over(self.path.domain())?;
        if self.branch.maximum_over(self.path.domain())? > u64::from(u32::MAX)
            || self.attempt.maximum_over(self.path.domain())? > u64::from(u32::MAX)
        {
            return Err(EngineV2Error::IdentityOverflow(
                "structural leaf branch or attempt",
            ));
        }
        context.verify_signature(
            self.normalized_signature.as_ref(),
            "structural leaf formula signature",
            |sink| {
                Self::encode_fields(
                    self.template,
                    &self.path,
                    self.iteration,
                    self.branch,
                    self.attempt,
                    sink,
                )
            },
        )
    }

    pub(crate) fn validate_against(
        &self,
        program: &Program,
        job: JobId,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        self.validate(context)?;
        if !program.is_executable(self.template)? {
            return Err(EngineV2Error::ModelValidation(format!(
                "structural leaf template {} is not executable",
                self.template.0
            )));
        }
        self.path
            .validate_against(program, job, self.template, context)?;
        super::validate_structural_leaf_selectors(
            program,
            self.template,
            &self.path,
            self.iteration,
            self.branch,
            self.attempt,
        )
    }

    fn resolve(
        &self,
        job: JobId,
        instance: InstanceId,
        ordinal: u64,
        context: &ConstructionContext<'_>,
    ) -> Result<(ExecutionPath, LogicalOpId), EngineV2Error> {
        let path = self.path.resolve(ordinal, context)?;
        let spawn_count = path
            .coordinates()
            .iter()
            .filter(|coordinate| matches!(coordinate, ControlCoordinate::Spawn { .. }))
            .count();
        let scope = ExecutionScope::new_bounded(
            spawn_count,
            path.coordinates()
                .iter()
                .filter_map(|coordinate| match coordinate {
                    ControlCoordinate::Spawn {
                        template,
                        generation,
                    } => Some(SpawnCoordinate {
                        spawn: *template,
                        generation: *generation,
                    }),
                    _ => None,
                }),
            context,
        )?;
        let iteration = self.iteration.resolve(self.path.domain(), ordinal)?;
        let branch = u32::try_from(self.branch.resolve(self.path.domain(), ordinal)?)
            .map_err(|_| EngineV2Error::IdentityOverflow("structural leaf branch"))?;
        let attempt = u32::try_from(self.attempt.resolve(self.path.domain(), ordinal)?)
            .map_err(|_| EngineV2Error::IdentityOverflow("structural leaf attempt"))?;
        let logical = LogicalOpId::new(job, self.template, iteration, branch, attempt, instance.0)
            .with_scope(scope);
        Ok((path, logical))
    }

    fn encode_fields(
        template: TemplateId,
        path: &StructuralPathFormula,
        iteration: SelectorFormula,
        branch: SelectorFormula,
        attempt: SelectorFormula,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        encode_schema(sink, LEAF_FORMULA_SCHEMA)?;
        sink.write_u32(template.0)?;
        sink.write_len_prefixed(path.normalized_signature(), "leaf path signature length")?;
        iteration.encode(sink)?;
        branch.encode(sink)?;
        attempt.encode(sink)
    }
}
