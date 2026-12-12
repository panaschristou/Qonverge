use std::sync::Arc;

use super::structural_formula::{
    StructuralDomain, StructuralFamilyDescriptor, StructuralPathFormula, StructuralProgramAuthority,
};
use super::{
    CanonicalSignatureSink, ConstructionContext, ConstructionLimitKind, EngineV2Error,
    ExecutionPath, Program, TemplateId,
};

const COMPLETION_SCHEMA_VERSION: u16 = 1;
const COMPLETION_BAND_SCHEMA: &[u8; 4] = b"CLB1";
const COMPLETION_TABLE_SCHEMA: &[u8; 4] = b"CLT1";

fn encode_schema(
    sink: &mut dyn CanonicalSignatureSink,
    schema: &[u8; 4],
) -> Result<(), EngineV2Error> {
    sink.write_bytes(schema)?;
    sink.write_u16(COMPLETION_SCHEMA_VERSION)
}

fn check_band_count(count: usize, context: &ConstructionContext<'_>) -> Result<(), EngineV2Error> {
    let requested = u64::try_from(count)
        .map_err(|_| EngineV2Error::IdentityOverflow("completion-locus band count"))?;
    let limit = u64::from(context.limits().max_partition_breakpoints);
    if requested > limit {
        return Err(EngineV2Error::ConstructionLimit {
            authority: "completion-locus band count",
            kind: ConstructionLimitKind::Count,
            requested,
            limit,
        });
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ContinuationShapeFormula {
    Terminal,
    #[allow(dead_code)]
    Resume {
        target: TemplateId,
        path: StructuralPathFormula,
    },
}

impl ContinuationShapeFormula {
    fn validate_over(
        &self,
        domain: &StructuralDomain,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        match self {
            Self::Terminal => Ok(()),
            Self::Resume { path, .. } => {
                path.validate(context)?;
                if path.domain() != domain {
                    return Err(EngineV2Error::ModelValidation(
                        "completion resume path and band domains disagree".to_string(),
                    ));
                }
                Ok(())
            }
        }
    }

    fn resolve(
        &self,
        domain: &StructuralDomain,
        ordinal: u64,
        context: &ConstructionContext<'_>,
    ) -> Result<ResolvedCompletionOutcome, EngineV2Error> {
        domain.relative_offset(ordinal)?;
        match self {
            Self::Terminal => Ok(ResolvedCompletionOutcome::Terminal),
            Self::Resume { target, path } => Ok(ResolvedCompletionOutcome::Resume {
                target: *target,
                path: path.resolve(ordinal, context)?,
            }),
        }
    }

    fn validate_topology_against(
        &self,
        program: &Program,
        authority: &StructuralProgramAuthority,
    ) -> Result<(), EngineV2Error> {
        let Self::Resume { target, path } = self else {
            return Ok(());
        };
        program.template(*target)?;
        if path.root() != authority.root() {
            return Err(EngineV2Error::ModelValidation(
                "completion resume path root disagrees with structural program authority"
                    .to_string(),
            ));
        }
        super::ir::validate_structural_path_endpoint_in_validated_program(
            program,
            authority.job(),
            *target,
            path,
        )
    }

    fn encode(&self, sink: &mut dyn CanonicalSignatureSink) -> Result<(), EngineV2Error> {
        match self {
            Self::Terminal => sink.write_u8(0),
            Self::Resume { target, path } => {
                sink.write_u8(1)?;
                sink.write_u32(target.0)?;
                sink.write_len_prefixed(
                    path.normalized_signature(),
                    "completion resume path signature length",
                )
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ResolvedCompletionOutcome {
    Terminal,
    Resume {
        target: TemplateId,
        path: ExecutionPath,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CompletionLocusBand {
    domain: StructuralDomain,
    continuation: ContinuationShapeFormula,
    normalized_signature: Arc<[u8]>,
}

impl CompletionLocusBand {
    pub(crate) fn new(
        domain: StructuralDomain,
        continuation: ContinuationShapeFormula,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        domain.validate(context)?;
        continuation.validate_over(&domain, context)?;
        let normalized_signature = context
            .build_signature("completion-locus band signature", |sink| {
                Self::encode_fields(&domain, &continuation, sink)
            })?;
        Ok(Self {
            domain,
            continuation,
            normalized_signature,
        })
    }

    pub(crate) const fn domain(&self) -> &StructuralDomain {
        &self.domain
    }

    pub(crate) const fn continuation(&self) -> &ContinuationShapeFormula {
        &self.continuation
    }

    pub(crate) fn signature(&self) -> &[u8] {
        self.normalized_signature.as_ref()
    }

    fn resolve(
        &self,
        ordinal: u64,
        context: &ConstructionContext<'_>,
    ) -> Result<ResolvedCompletionOutcome, EngineV2Error> {
        self.continuation.resolve(&self.domain, ordinal, context)
    }

    fn validate(&self, context: &ConstructionContext<'_>) -> Result<(), EngineV2Error> {
        self.domain.validate(context)?;
        self.continuation.validate_over(&self.domain, context)?;
        context.verify_signature(
            self.normalized_signature.as_ref(),
            "completion-locus band signature",
            |sink| Self::encode_fields(&self.domain, &self.continuation, sink),
        )
    }

    fn encode_fields(
        domain: &StructuralDomain,
        continuation: &ContinuationShapeFormula,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        encode_schema(sink, COMPLETION_BAND_SCHEMA)?;
        sink.write_len_prefixed(
            domain.normalized_signature(),
            "completion-locus band domain signature length",
        )?;
        continuation.encode(sink)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CompletionLocusTable {
    descriptor_signature: Arc<[u8]>,
    domain: StructuralDomain,
    bands: Arc<[CompletionLocusBand]>,
    normalized_signature: Arc<[u8]>,
}

pub(crate) struct ValidatedCompletionLocusTable<'a> {
    table: &'a CompletionLocusTable,
    program: &'a Program,
    program_revision: u64,
}

impl CompletionLocusTable {
    pub(crate) fn new(
        program: &Program,
        descriptor: &StructuralFamilyDescriptor,
        bands: Vec<CompletionLocusBand>,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        check_band_count(bands.len(), context)?;
        descriptor.validate_against(program, context)?;
        validate_coverage(descriptor.domain(), &bands, context)?;
        Self::validate_topology_against(program, descriptor.authority(), &bands)?;

        let descriptor_signature = context
            .build_signature("completion-locus descriptor binding", |sink| {
                sink.write_bytes(descriptor.signature())
            })?;
        let normalized_signature =
            context.build_signature("completion-locus table signature", |sink| {
                Self::encode_fields(
                    descriptor_signature.as_ref(),
                    descriptor.domain(),
                    &bands,
                    sink,
                )
            })?;
        let band_count = bands.len();
        let bands = context.build_arc_slice_exact(
            band_count,
            bands,
            context.limits().max_partition_breakpoints,
            "completion-locus band count",
        )?;
        Ok(Self {
            descriptor_signature,
            domain: descriptor.domain().clone(),
            bands,
            normalized_signature,
        })
    }

    pub(crate) const fn domain(&self) -> &StructuralDomain {
        &self.domain
    }

    pub(crate) fn bands(&self) -> &[CompletionLocusBand] {
        self.bands.as_ref()
    }

    pub(crate) fn signature(&self) -> &[u8] {
        self.normalized_signature.as_ref()
    }

    #[cfg(test)]
    pub(crate) fn corrupt_signature_for_test(&mut self) {
        let mut corrupted = self.normalized_signature.to_vec();
        if let Some(last) = corrupted.last_mut() {
            *last ^= 0x80;
        }
        self.normalized_signature = Arc::from(corrupted);
    }

    fn lookup_validated(
        &self,
        ordinal: u64,
        context: &ConstructionContext<'_>,
    ) -> Result<ResolvedCompletionOutcome, EngineV2Error> {
        self.domain.relative_offset(ordinal)?;
        let insertion = self
            .bands
            .partition_point(|band| band.domain.start() <= ordinal);
        let index = insertion
            .checked_sub(1)
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "completion-locus lookup",
                message: "validated table has no band at its first ordinal".to_string(),
            })?;
        let band = &self.bands[index];
        if !band.domain.contains(ordinal) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "completion-locus lookup",
                message: "validated table has an uncovered structural ordinal".to_string(),
            });
        }
        band.resolve(ordinal, context)
    }

    pub(crate) fn validate(&self, context: &ConstructionContext<'_>) -> Result<(), EngineV2Error> {
        check_band_count(self.bands.len(), context)?;
        if self.descriptor_signature.is_empty() {
            return Err(EngineV2Error::ModelValidation(
                "completion-locus table has an empty descriptor signature".to_string(),
            ));
        }
        validate_coverage(&self.domain, self.bands.as_ref(), context)?;
        context.verify_signature(
            self.normalized_signature.as_ref(),
            "completion-locus table signature",
            |sink| {
                Self::encode_fields(
                    self.descriptor_signature.as_ref(),
                    &self.domain,
                    self.bands.as_ref(),
                    sink,
                )
            },
        )
    }

    pub(crate) fn validate_against(
        &self,
        program: &Program,
        descriptor: &StructuralFamilyDescriptor,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        self.validate(context)?;
        descriptor.validate_against(program, context)?;
        if self.descriptor_signature.as_ref() != descriptor.signature()
            || &self.domain != descriptor.domain()
        {
            return Err(EngineV2Error::ModelValidation(
                "completion-locus table belongs to a different structural family descriptor"
                    .to_string(),
            ));
        }
        Self::validate_topology_against(program, descriptor.authority(), self.bands.as_ref())?;
        Ok(())
    }

    pub(crate) fn validated<'a>(
        &'a self,
        program: &'a Program,
        descriptor: &StructuralFamilyDescriptor,
        context: &ConstructionContext<'_>,
    ) -> Result<ValidatedCompletionLocusTable<'a>, EngineV2Error> {
        self.validate_against(program, descriptor, context)?;
        Ok(ValidatedCompletionLocusTable {
            table: self,
            program,
            program_revision: program.revision(),
        })
    }

    fn validate_topology_against(
        program: &Program,
        authority: &StructuralProgramAuthority,
        bands: &[CompletionLocusBand],
    ) -> Result<(), EngineV2Error> {
        for band in bands {
            band.continuation
                .validate_topology_against(program, authority)?;
        }
        Ok(())
    }

    fn encode_fields(
        descriptor_signature: &[u8],
        domain: &StructuralDomain,
        bands: &[CompletionLocusBand],
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        encode_schema(sink, COMPLETION_TABLE_SCHEMA)?;
        sink.write_len_prefixed(
            descriptor_signature,
            "completion-locus descriptor signature length",
        )?;
        sink.write_len_prefixed(
            domain.normalized_signature(),
            "completion-locus table domain signature length",
        )?;
        sink.write_len(bands.len(), "completion-locus band count")?;
        for band in bands {
            sink.write_len_prefixed(band.signature(), "completion-locus band signature length")?;
        }
        Ok(())
    }
}

impl ValidatedCompletionLocusTable<'_> {
    pub(crate) fn lookup(
        &self,
        ordinal: u64,
        context: &ConstructionContext<'_>,
    ) -> Result<ResolvedCompletionOutcome, EngineV2Error> {
        if self.program.revision() != self.program_revision {
            return Err(EngineV2Error::ModelValidation(
                "validated completion-locus table has a stale program revision".to_string(),
            ));
        }
        self.table.lookup_validated(ordinal, context)
    }
}

fn validate_coverage(
    descriptor_domain: &StructuralDomain,
    bands: &[CompletionLocusBand],
    context: &ConstructionContext<'_>,
) -> Result<(), EngineV2Error> {
    descriptor_domain.validate(context)?;
    if bands.is_empty() {
        return Err(EngineV2Error::ModelValidation(
            "completion-locus table must contain at least one band".to_string(),
        ));
    }

    let mut expected_start = descriptor_domain.start();
    for band in bands {
        band.validate(context)?;
        if band.domain.start() != expected_start {
            return Err(EngineV2Error::ModelValidation(
                "completion-locus bands must be sorted, adjacent, and non-overlapping".to_string(),
            ));
        }
        expected_start = band.domain.end_exclusive();
    }
    if expected_start != descriptor_domain.end_exclusive() {
        return Err(EngineV2Error::ModelValidation(
            "completion-locus bands must cover the descriptor domain exactly".to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/workload/structural/completion_locus.rs"]
mod tests;
