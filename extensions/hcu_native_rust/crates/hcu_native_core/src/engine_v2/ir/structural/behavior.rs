use std::{collections::BTreeSet, sync::Arc};

use super::{
    CanonicalSignatureSink, ConstructionContext, ConstructionLimitKind, EngineV2Error,
    NodeTemplate, OperationIterationPartition, OperationTemplate, Program, SelectorFormula,
    StructuralDomain, StructuralLeafFormula, StructuralProgramAuthority,
};

const BEHAVIOR_SCHEMA_VERSION: u16 = 1;
const BEHAVIOR_BAND_SCHEMA: &[u8; 4] = b"SBB1";
const BEHAVIOR_PARTITION_SCHEMA: &[u8; 4] = b"SBP1";

fn encode_schema(
    sink: &mut dyn CanonicalSignatureSink,
    schema: &[u8; 4],
) -> Result<(), EngineV2Error> {
    sink.write_bytes(schema)?;
    sink.write_u16(BEHAVIOR_SCHEMA_VERSION)
}

fn check_band_count(count: usize, context: &ConstructionContext<'_>) -> Result<(), EngineV2Error> {
    let requested = u64::try_from(count)
        .map_err(|_| EngineV2Error::IdentityOverflow("structural behavior band count"))?;
    let limit = u64::from(context.limits().max_partition_breakpoints);
    if requested > limit {
        return Err(EngineV2Error::ConstructionLimit {
            authority: "structural behavior band count",
            kind: ConstructionLimitKind::Count,
            requested,
            limit,
        });
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralBehaviorBand {
    domain: StructuralDomain,
    behavior_signature: Arc<[u8]>,
    normalized_signature: Arc<[u8]>,
}

impl StructuralBehaviorBand {
    fn new(
        domain: StructuralDomain,
        behavior_signature: Arc<[u8]>,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        domain.validate(context)?;
        if behavior_signature.is_empty() {
            return Err(EngineV2Error::ModelValidation(
                "structural behavior band has an empty behavior signature".to_string(),
            ));
        }
        let normalized_signature = context
            .build_signature("structural behavior band signature", |sink| {
                Self::encode_fields(&domain, behavior_signature.as_ref(), sink)
            })?;
        Ok(Self {
            domain,
            behavior_signature,
            normalized_signature,
        })
    }

    pub(crate) fn behavior_signature(&self) -> &[u8] {
        self.behavior_signature.as_ref()
    }

    pub(crate) const fn domain(&self) -> &StructuralDomain {
        &self.domain
    }

    pub(crate) fn signature(&self) -> &[u8] {
        self.normalized_signature.as_ref()
    }

    fn validate(&self, context: &ConstructionContext<'_>) -> Result<(), EngineV2Error> {
        self.domain.validate(context)?;
        if self.behavior_signature.is_empty() {
            return Err(EngineV2Error::ModelValidation(
                "structural behavior band has an empty behavior signature".to_string(),
            ));
        }
        context.verify_signature(
            self.normalized_signature.as_ref(),
            "structural behavior band signature",
            |sink| Self::encode_fields(&self.domain, self.behavior_signature.as_ref(), sink),
        )
    }

    fn encode_fields(
        domain: &StructuralDomain,
        behavior_signature: &[u8],
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        encode_schema(sink, BEHAVIOR_BAND_SCHEMA)?;
        sink.write_len_prefixed(
            domain.normalized_signature(),
            "structural behavior band domain signature length",
        )?;
        sink.write_len_prefixed(behavior_signature, "structural behavior fingerprint length")
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralBehaviorPartition {
    authority_signature: Arc<[u8]>,
    leaf_signature: Arc<[u8]>,
    domain: StructuralDomain,
    bands: Arc<[StructuralBehaviorBand]>,
    normalized_signature: Arc<[u8]>,
}

impl StructuralBehaviorPartition {
    pub(crate) fn new(
        program: &Program,
        authority: &StructuralProgramAuthority,
        leaf: &StructuralLeafFormula,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        authority.validate_against(program, context)?;
        leaf.validate_against(program, authority.job(), context)?;
        let domain = leaf.path().domain().clone();
        let bands = build_minimal_bands(program, leaf, context)?;
        check_band_count(bands.len(), context)?;
        validate_coverage(&domain, &bands, context)?;

        let authority_signature = authority.normalized_signature_arc();
        let leaf_signature = leaf.normalized_signature_arc();
        let normalized_signature =
            context.build_signature("structural behavior partition signature", |sink| {
                Self::encode_fields(
                    authority_signature.as_ref(),
                    leaf_signature.as_ref(),
                    &domain,
                    &bands,
                    sink,
                )
            })?;
        let band_count = bands.len();
        let bands = context.build_arc_slice_exact(
            band_count,
            bands,
            context.limits().max_partition_breakpoints,
            "structural behavior band count",
        )?;
        Ok(Self {
            authority_signature,
            leaf_signature,
            domain,
            bands,
            normalized_signature,
        })
    }

    pub(crate) fn bands(&self) -> &[StructuralBehaviorBand] {
        self.bands.as_ref()
    }

    pub(crate) fn signature(&self) -> &[u8] {
        self.normalized_signature.as_ref()
    }

    pub(crate) fn lookup(
        &self,
        ordinal: u64,
        context: &ConstructionContext<'_>,
    ) -> Result<&StructuralBehaviorBand, EngineV2Error> {
        self.validate(context)?;
        self.domain.relative_offset(ordinal)?;
        let insertion = self
            .bands
            .partition_point(|band| band.domain.start() <= ordinal);
        let index = insertion
            .checked_sub(1)
            .ok_or_else(|| EngineV2Error::KernelInvariant {
                phase: "structural behavior lookup",
                message: "validated partition has no first behavior band".to_string(),
            })?;
        let band = &self.bands[index];
        if !band.domain.contains(ordinal) {
            return Err(EngineV2Error::KernelInvariant {
                phase: "structural behavior lookup",
                message: "validated partition has an uncovered structural ordinal".to_string(),
            });
        }
        Ok(band)
    }

    pub(crate) fn validate_bindings(
        &self,
        authority: &StructuralProgramAuthority,
        leaf: &StructuralLeafFormula,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        self.validate(context)?;
        if self.authority_signature.as_ref() != authority.normalized_signature()
            || self.leaf_signature.as_ref() != leaf.normalized_signature()
            || &self.domain != leaf.path().domain()
        {
            return Err(EngineV2Error::ModelValidation(
                "structural behavior partition is bound to different family authority".to_string(),
            ));
        }
        Ok(())
    }

    fn validate(&self, context: &ConstructionContext<'_>) -> Result<(), EngineV2Error> {
        if self.authority_signature.is_empty() || self.leaf_signature.is_empty() {
            return Err(EngineV2Error::ModelValidation(
                "structural behavior partition has an empty authority binding".to_string(),
            ));
        }
        self.domain.validate(context)?;
        check_band_count(self.bands.len(), context)?;
        validate_coverage(&self.domain, self.bands.as_ref(), context)?;
        context.verify_signature(
            self.normalized_signature.as_ref(),
            "structural behavior partition signature",
            |sink| {
                Self::encode_fields(
                    self.authority_signature.as_ref(),
                    self.leaf_signature.as_ref(),
                    &self.domain,
                    self.bands.as_ref(),
                    sink,
                )
            },
        )
    }

    fn encode_fields(
        authority_signature: &[u8],
        leaf_signature: &[u8],
        domain: &StructuralDomain,
        bands: &[StructuralBehaviorBand],
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        encode_schema(sink, BEHAVIOR_PARTITION_SCHEMA)?;
        sink.write_len_prefixed(
            authority_signature,
            "structural behavior authority signature length",
        )?;
        sink.write_len_prefixed(leaf_signature, "structural behavior leaf signature length")?;
        sink.write_len_prefixed(
            domain.normalized_signature(),
            "structural behavior domain signature length",
        )?;
        sink.write_len(bands.len(), "structural behavior encoded band count")?;
        for band in bands {
            sink.write_len_prefixed(
                band.signature(),
                "structural behavior encoded band signature length",
            )?;
        }
        Ok(())
    }
}

fn build_minimal_bands(
    program: &Program,
    leaf: &StructuralLeafFormula,
    context: &ConstructionContext<'_>,
) -> Result<Vec<StructuralBehaviorBand>, EngineV2Error> {
    let domain = leaf.path().domain();
    let mut internal = BTreeSet::new();
    match program.template(leaf.template())? {
        NodeTemplate::Operation(operation) => {
            if let Some(partition) = operation.iteration_partition {
                for threshold in behavior_thresholds(operation, partition)? {
                    add_threshold_changes(
                        leaf.iteration_selector(),
                        threshold,
                        domain.len(),
                        &mut internal,
                        context,
                    )?;
                }
            }
        }
        NodeTemplate::Transfer(_) => {}
        _ => {
            return Err(EngineV2Error::ModelValidation(format!(
                "structural behavior endpoint {} is not executable",
                leaf.template().0
            )));
        }
    }

    let mut relative_boundaries = Vec::with_capacity(internal.len().saturating_add(2));
    relative_boundaries.push(0);
    relative_boundaries.extend(internal);
    relative_boundaries.push(domain.len());

    let mut merged = Vec::<(u64, u64, Arc<[u8]>)>::new();
    for pair in relative_boundaries.windows(2) {
        let relative_start = pair[0];
        let relative_end = pair[1];
        let start =
            domain
                .start()
                .checked_add(relative_start)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "structural behavior band start",
                ))?;
        let signature = behavior_signature(program, leaf, start, context)?;
        if let Some((_, end, previous)) = merged.last_mut() {
            if previous.as_ref() == signature.as_ref() {
                *end = relative_end;
                continue;
            }
        }
        merged.push((relative_start, relative_end, signature));
    }
    check_band_count(merged.len(), context)?;

    merged
        .into_iter()
        .map(|(relative_start, relative_end, signature)| {
            let start = domain.start().checked_add(relative_start).ok_or(
                EngineV2Error::IdentityOverflow("structural behavior band start"),
            )?;
            let len = relative_end.checked_sub(relative_start).ok_or_else(|| {
                EngineV2Error::KernelInvariant {
                    phase: "structural behavior construction",
                    message: "behavior partition boundaries are not ordered".to_string(),
                }
            })?;
            StructuralBehaviorBand::new(
                StructuralDomain::new(start, len, context)?,
                signature,
                context,
            )
        })
        .collect()
}

fn behavior_thresholds(
    operation: &OperationTemplate,
    partition: OperationIterationPartition,
) -> Result<BTreeSet<u64>, EngineV2Error> {
    let mut thresholds = BTreeSet::new();
    if partition.work {
        let remainder = operation.work.raw() % u128::from(partition.count);
        thresholds.insert(
            u64::try_from(remainder)
                .map_err(|_| EngineV2Error::IdentityOverflow("work partition remainder"))?,
        );
    }
    let count = i128::from(partition.count);
    for (selected, raw, authority) in [
        (
            partition.duration,
            operation.scheduling.duration.raw(),
            "duration partition remainder",
        ),
        (
            partition.task_device_workload,
            operation.scheduling.task_device_workload.raw(),
            "task-device partition remainder",
        ),
        (
            partition.next_node_workload,
            operation.scheduling.next_node_workload.raw(),
            "next-node partition remainder",
        ),
    ] {
        if selected {
            let remainder = raw % count;
            thresholds.insert(
                u64::try_from(remainder).map_err(|_| EngineV2Error::IdentityOverflow(authority))?,
            );
        }
    }
    thresholds.remove(&0);
    Ok(thresholds)
}

fn add_threshold_changes(
    selector: SelectorFormula,
    threshold: u64,
    len: u64,
    changes: &mut BTreeSet<u64>,
    context: &ConstructionContext<'_>,
) -> Result<(), EngineV2Error> {
    match selector {
        SelectorFormula::Constant { .. } => Ok(()),
        SelectorFormula::Affine { first, stride } => {
            if stride == 0 || first >= threshold {
                return Ok(());
            }
            let difference = threshold - first;
            let crossing = (difference - 1) / stride + 1;
            insert_change(crossing, len, changes, context)
        }
        SelectorFormula::RadixDigit {
            first,
            divisor,
            modulus,
        } => {
            if divisor == 0 || modulus == 0 {
                return Err(EngineV2Error::ModelValidation(
                    "radix selector requires nonzero divisor and modulus".to_string(),
                ));
            }
            let maximum = first
                .checked_add(modulus - 1)
                .ok_or(EngineV2Error::IdentityOverflow("radix selector maximum"))?;
            if threshold <= first || threshold > maximum {
                return Ok(());
            }
            let cut = u128::from(threshold - first);
            let divisor = u128::from(divisor);
            let cycle = divisor
                .checked_mul(u128::from(modulus))
                .ok_or(EngineV2Error::IdentityOverflow("radix behavior cycle"))?;
            let false_offset = cut
                .checked_mul(divisor)
                .ok_or(EngineV2Error::IdentityOverflow("radix behavior threshold"))?;
            let len_u128 = u128::from(len);
            let mut cycle_start = 0_u128;
            loop {
                let false_at = cycle_start.checked_add(false_offset).ok_or(
                    EngineV2Error::IdentityOverflow("radix behavior false boundary"),
                )?;
                if false_at < len_u128 {
                    insert_change(
                        u64::try_from(false_at).map_err(|_| {
                            EngineV2Error::IdentityOverflow("radix behavior boundary")
                        })?,
                        len,
                        changes,
                        context,
                    )?;
                }
                let next_cycle =
                    cycle_start
                        .checked_add(cycle)
                        .ok_or(EngineV2Error::IdentityOverflow(
                            "radix behavior cycle boundary",
                        ))?;
                if next_cycle >= len_u128 {
                    break;
                }
                insert_change(
                    u64::try_from(next_cycle).map_err(|_| {
                        EngineV2Error::IdentityOverflow("radix behavior cycle boundary")
                    })?,
                    len,
                    changes,
                    context,
                )?;
                cycle_start = next_cycle;
            }
            Ok(())
        }
    }
}

fn insert_change(
    offset: u64,
    len: u64,
    changes: &mut BTreeSet<u64>,
    context: &ConstructionContext<'_>,
) -> Result<(), EngineV2Error> {
    if offset == 0 || offset >= len || !changes.insert(offset) {
        return Ok(());
    }
    check_band_count(changes.len().saturating_add(1), context)
}

fn behavior_signature(
    program: &Program,
    leaf: &StructuralLeafFormula,
    ordinal: u64,
    context: &ConstructionContext<'_>,
) -> Result<Arc<[u8]>, EngineV2Error> {
    let iteration = leaf
        .iteration_selector()
        .resolve(leaf.path().domain(), ordinal)?;
    match program.template(leaf.template())? {
        NodeTemplate::Operation(operation) => {
            operation.effective_behavior_signature(iteration, context)
        }
        NodeTemplate::Transfer(_) => {
            context.build_signature("transfer structural behavior signature", |sink| {
                sink.write_bytes(b"TRB1")?;
                sink.write_u32(leaf.template().0)
            })
        }
        _ => Err(EngineV2Error::ModelValidation(format!(
            "structural behavior endpoint {} is not executable",
            leaf.template().0
        ))),
    }
}

fn validate_coverage(
    domain: &StructuralDomain,
    bands: &[StructuralBehaviorBand],
    context: &ConstructionContext<'_>,
) -> Result<(), EngineV2Error> {
    check_band_count(bands.len(), context)?;
    if bands.is_empty() {
        return Err(EngineV2Error::ModelValidation(
            "structural behavior partition must contain at least one band".to_string(),
        ));
    }
    let mut expected = domain.start();
    let mut previous_behavior: Option<&[u8]> = None;
    for band in bands {
        band.validate(context)?;
        if band.domain.start() != expected || band.domain.end_exclusive() > domain.end_exclusive() {
            return Err(EngineV2Error::ModelValidation(
                "structural behavior bands must exactly and contiguously cover their domain"
                    .to_string(),
            ));
        }
        if previous_behavior == Some(band.behavior_signature()) {
            return Err(EngineV2Error::ModelValidation(
                "adjacent structural behavior bands are not minimal".to_string(),
            ));
        }
        previous_behavior = Some(band.behavior_signature());
        expected = band.domain.end_exclusive();
    }
    if expected != domain.end_exclusive() {
        return Err(EngineV2Error::ModelValidation(
            "structural behavior bands do not cover their complete domain".to_string(),
        ));
    }
    Ok(())
}
