use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::completion_locus::CompletionLocusTable;
use super::limits::MaterializationLimits;
use super::structural_formula::StructuralFamilyDescriptor;
use super::{
    CanonicalSignatureSink, ConstructionContext, CursorId, CursorState, EngineV2Error,
    ExecutionScope, InstanceId, JobId, Program, SequenceId, TemplateId,
};
pub(crate) use crate::engine_v2::ir::structural::StructuralFamilyKey;

mod fallback;
mod preflight;
mod store;

pub use super::contracts::{StructuralFallbackEdit, StructuralFamilyEdit};
pub(crate) use preflight::{
    preflight_structural_authority_edits, projected_structural_authority,
    resident_structural_authority, transient_structural_descriptor, StructuralAuthorityPreflight,
};

const STRUCTURAL_SOURCE_SCHEMA_VERSION: u16 = 1;
const STRUCTURAL_CURSOR_SEAL_SCHEMA: &[u8; 4] = b"SCS1";
const STRUCTURAL_SOURCE_ENVELOPE_SCHEMA: &[u8; 4] = b"SSE1";

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct StructuralFamilyPreflightFootprint {
    pub(crate) complete_store_validations: usize,
    pub(crate) projected_store_clones: usize,
    pub(crate) endpoint_checks: usize,
    pub(crate) source_validations: usize,
    pub(crate) interval_neighbor_visits: usize,
}

#[cfg(test)]
thread_local! {
    static STRUCTURAL_FAMILY_PREFLIGHT_FOOTPRINT:
        std::cell::Cell<StructuralFamilyPreflightFootprint> =
        const { std::cell::Cell::new(StructuralFamilyPreflightFootprint {
            complete_store_validations: 0,
            projected_store_clones: 0,
            endpoint_checks: 0,
            source_validations: 0,
            interval_neighbor_visits: 0,
        }) };
}

#[cfg(test)]
pub(crate) fn reset_structural_family_preflight_footprint() {
    STRUCTURAL_FAMILY_PREFLIGHT_FOOTPRINT.set(StructuralFamilyPreflightFootprint::default());
}

#[cfg(test)]
pub(crate) fn structural_family_preflight_footprint() -> StructuralFamilyPreflightFootprint {
    STRUCTURAL_FAMILY_PREFLIGHT_FOOTPRINT.get()
}

#[cfg(test)]
fn record_structural_family_preflight(
    update: impl FnOnce(&mut StructuralFamilyPreflightFootprint),
) {
    let mut footprint = STRUCTURAL_FAMILY_PREFLIGHT_FOOTPRINT.get();
    update(&mut footprint);
    STRUCTURAL_FAMILY_PREFLIGHT_FOOTPRINT.set(footprint);
}

fn encode_source_schema(
    sink: &mut dyn CanonicalSignatureSink,
    schema: &[u8; 4],
) -> Result<(), EngineV2Error> {
    sink.write_bytes(schema)?;
    sink.write_u16(STRUCTURAL_SOURCE_SCHEMA_VERSION)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralCursorSeal {
    id: CursorId,
    job: JobId,
    root: TemplateId,
    scope: ExecutionScope,
    program_revision: u64,
    cursor_signature: Arc<[u8]>,
    normalized_signature: Arc<[u8]>,
}

impl StructuralCursorSeal {
    fn new(
        program: &Program,
        descriptor: &StructuralFamilyDescriptor,
        id: CursorId,
        cursor: &CursorState,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        let authority = descriptor.authority();
        if cursor.root() != authority.root() {
            return Err(EngineV2Error::ModelValidation(
                "structural source cursor root disagrees with descriptor authority".to_string(),
            ));
        }
        if program.revision() != authority.program_revision() {
            return Err(EngineV2Error::ModelValidation(
                "structural source cursor seal has a stale program revision".to_string(),
            ));
        }
        let cursor_signature = context
            .build_signature("structural source cursor-state signature", |sink| {
                cursor.encode_signature(sink)
            })?;
        let job = authority.job();
        let root = authority.root();
        let scope = cursor.scope().clone();
        let program_revision = authority.program_revision();
        let normalized_signature =
            context.build_signature("structural source cursor-seal signature", |sink| {
                Self::encode_fields(
                    id,
                    job,
                    root,
                    &scope,
                    program_revision,
                    cursor_signature.as_ref(),
                    sink,
                )
            })?;
        Ok(Self {
            id,
            job,
            root,
            scope,
            program_revision,
            cursor_signature,
            normalized_signature,
        })
    }

    pub(crate) const fn id(&self) -> CursorId {
        self.id
    }

    pub(crate) const fn job(&self) -> JobId {
        self.job
    }

    pub(crate) const fn root(&self) -> TemplateId {
        self.root
    }

    #[cfg(test)]
    pub(crate) const fn scope(&self) -> &ExecutionScope {
        &self.scope
    }

    pub(crate) const fn program_revision(&self) -> u64 {
        self.program_revision
    }

    pub(crate) fn signature(&self) -> &[u8] {
        self.normalized_signature.as_ref()
    }

    fn validate_persisted_against(
        &self,
        program: &Program,
        cursor: Option<&CursorState>,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        if program.revision() != self.program_revision || program.root(self.job)? != self.root {
            return Err(EngineV2Error::ModelValidation(
                "structural source cursor seal has stale program authority".to_string(),
            ));
        }
        let cursor = cursor.ok_or_else(|| {
            EngineV2Error::ModelValidation(
                "structural source cursor seal references a missing cursor".to_string(),
            )
        })?;
        if cursor.root() != self.root || cursor.scope() != &self.scope {
            return Err(EngineV2Error::ModelValidation(
                "structural source cursor seal disagrees with the live cursor endpoint".to_string(),
            ));
        }
        context.verify_signature(
            self.normalized_signature.as_ref(),
            "structural source cursor-seal signature",
            |sink| {
                Self::encode_fields(
                    self.id,
                    self.job,
                    self.root,
                    &self.scope,
                    self.program_revision,
                    self.cursor_signature.as_ref(),
                    sink,
                )
            },
        )
    }

    fn validate_insertion_against(
        &self,
        program: &Program,
        cursor: Option<&CursorState>,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        self.validate_persisted_against(program, cursor, context)?;
        let cursor = cursor.expect("persisted cursor validation requires a live cursor");
        if let Err(error) = context.verify_signature(
            self.cursor_signature.as_ref(),
            "structural source cursor-state signature",
            |sink| cursor.encode_signature(sink),
        ) {
            return match error {
                EngineV2Error::SignatureLengthMismatch { .. }
                | EngineV2Error::SignatureMismatch { .. } => Err(EngineV2Error::ModelValidation(
                    "structural source cursor seal disagrees with the live cursor state"
                        .to_string(),
                )),
                other => Err(other),
            };
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn encode_fields(
        id: CursorId,
        job: JobId,
        root: TemplateId,
        scope: &ExecutionScope,
        program_revision: u64,
        cursor_signature: &[u8],
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        encode_source_schema(sink, STRUCTURAL_CURSOR_SEAL_SCHEMA)?;
        sink.write_u64(id.0)?;
        sink.write_i64(job.0)?;
        sink.write_u32(root.0)?;
        scope.encode_signature(sink)?;
        sink.write_u64(program_revision)?;
        sink.write_len_prefixed(
            cursor_signature,
            "structural source cursor-state signature length",
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralSourceEnvelope {
    descriptor: StructuralFamilyDescriptor,
    completion: CompletionLocusTable,
    cursor: StructuralCursorSeal,
    normalized_signature: Arc<[u8]>,
}

impl StructuralSourceEnvelope {
    pub(crate) fn new(
        program: &Program,
        descriptor: StructuralFamilyDescriptor,
        completion: CompletionLocusTable,
        cursor_id: CursorId,
        cursor: &CursorState,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        descriptor.validate_against(program, context)?;
        completion.validate_against(program, &descriptor, context)?;
        let cursor_seal =
            StructuralCursorSeal::new(program, &descriptor, cursor_id, cursor, context)?;
        let normalized_signature = context
            .build_signature("structural source envelope signature", |sink| {
                Self::encode_fields(&descriptor, &completion, &cursor_seal, sink)
            })?;
        let source = Self {
            descriptor,
            completion,
            cursor: cursor_seal,
            normalized_signature,
        };
        source.validate_against(program, Some(cursor), context)?;
        Ok(source)
    }

    pub(crate) const fn descriptor(&self) -> &StructuralFamilyDescriptor {
        &self.descriptor
    }

    pub(crate) const fn completion(&self) -> &CompletionLocusTable {
        &self.completion
    }

    pub(crate) const fn cursor(&self) -> &StructuralCursorSeal {
        &self.cursor
    }

    pub(crate) fn signature(&self) -> &[u8] {
        self.normalized_signature.as_ref()
    }

    pub(crate) fn validate_against(
        &self,
        program: &Program,
        cursor: Option<&CursorState>,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        self.descriptor.validate_against(program, context)?;
        self.completion
            .validate_against(program, &self.descriptor, context)?;
        if self.cursor.job() != self.descriptor.authority().job()
            || self.cursor.root() != self.descriptor.authority().root()
            || self.cursor.program_revision() != self.descriptor.authority().program_revision()
        {
            return Err(EngineV2Error::ModelValidation(
                "structural source cursor seal belongs to a different descriptor authority"
                    .to_string(),
            ));
        }
        self.cursor
            .validate_insertion_against(program, cursor, context)?;
        context.verify_signature(
            self.normalized_signature.as_ref(),
            "structural source envelope signature",
            |sink| Self::encode_fields(&self.descriptor, &self.completion, &self.cursor, sink),
        )
    }

    fn validate_persisted_against(
        &self,
        program: &Program,
        cursor: Option<&CursorState>,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        self.descriptor.validate_against(program, context)?;
        self.completion
            .validate_against(program, &self.descriptor, context)?;
        if self.cursor.job() != self.descriptor.authority().job()
            || self.cursor.root() != self.descriptor.authority().root()
            || self.cursor.program_revision() != self.descriptor.authority().program_revision()
        {
            return Err(EngineV2Error::ModelValidation(
                "structural source cursor seal belongs to a different descriptor authority"
                    .to_string(),
            ));
        }
        self.cursor
            .validate_persisted_against(program, cursor, context)?;
        context.verify_signature(
            self.normalized_signature.as_ref(),
            "structural source envelope signature",
            |sink| Self::encode_fields(&self.descriptor, &self.completion, &self.cursor, sink),
        )
    }

    #[cfg(test)]
    pub(crate) fn corrupt_descriptor_signature_for_test(&mut self) {
        self.descriptor.corrupt_signature_for_test();
    }

    #[cfg(test)]
    pub(crate) fn corrupt_completion_signature_for_test(&mut self) {
        self.completion.corrupt_signature_for_test();
    }

    #[cfg(test)]
    pub(crate) fn corrupt_signature_for_test(&mut self) {
        let mut corrupted = self.normalized_signature.to_vec();
        if let Some(last) = corrupted.last_mut() {
            *last ^= 0x80;
        }
        self.normalized_signature = Arc::from(corrupted);
    }

    #[cfg(test)]
    pub(crate) fn validate_persisted_for_test(
        &self,
        program: &Program,
        cursor: Option<&CursorState>,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        self.validate_persisted_against(program, cursor, context)
    }

    #[cfg(test)]
    pub(crate) fn replace_instances_for_test(
        &mut self,
        instances: crate::engine_v2::foundation::InstanceRange,
    ) {
        self.descriptor.replace_instances_for_test(instances);
    }

    fn encode_fields(
        descriptor: &StructuralFamilyDescriptor,
        completion: &CompletionLocusTable,
        cursor: &StructuralCursorSeal,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        encode_source_schema(sink, STRUCTURAL_SOURCE_ENVELOPE_SCHEMA)?;
        sink.write_len_prefixed(
            descriptor.signature(),
            "structural source descriptor signature length",
        )?;
        sink.write_len_prefixed(
            completion.signature(),
            "structural source completion signature length",
        )?;
        sink.write_len_prefixed(
            cursor.signature(),
            "structural source cursor signature length",
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct StructuralMemberLocator {
    source: StructuralFamilyKey,
    descriptor_offset: u64,
}

impl StructuralMemberLocator {
    pub(crate) const fn source(self) -> StructuralFamilyKey {
        self.source
    }

    #[cfg(test)]
    pub(crate) const fn descriptor_offset(self) -> u64 {
        self.descriptor_offset
    }

    #[cfg(test)]
    pub(crate) fn ordinal(self) -> Result<u64, EngineV2Error> {
        self.source
            .domain_start()
            .checked_add(self.descriptor_offset)
            .ok_or(EngineV2Error::IdentityOverflow("structural member ordinal"))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StructuralAuthoritySource {
    Certified,
    Fallback,
}

impl StructuralFallbackEdit {
    #[cfg(test)]
    pub(crate) fn insert(source: StructuralSourceEnvelope) -> Self {
        Self {
            key: StructuralFamilyKey::from_descriptor(source.descriptor()),
            before: None,
            after: Some(source),
        }
    }

    pub(crate) fn remove(source: StructuralSourceEnvelope) -> Self {
        Self {
            key: StructuralFamilyKey::from_descriptor(source.descriptor()),
            before: Some(source),
            after: None,
        }
    }

    pub(crate) const fn key(&self) -> &StructuralFamilyKey {
        &self.key
    }
}

impl StructuralFamilyEdit {
    pub(crate) fn insert(source: StructuralSourceEnvelope) -> Self {
        Self {
            key: StructuralFamilyKey::from_descriptor(source.descriptor()),
            before: None,
            after: Some(source),
        }
    }

    pub(crate) fn remove(source: StructuralSourceEnvelope) -> Self {
        Self {
            key: StructuralFamilyKey::from_descriptor(source.descriptor()),
            before: Some(source),
            after: None,
        }
    }

    pub(crate) const fn key(&self) -> &StructuralFamilyKey {
        &self.key
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct IntervalOwner<I> {
    start: I,
    end_exclusive: I,
    family: StructuralFamilyKey,
}

#[derive(Debug, Default, Eq, PartialEq)]
pub(crate) struct StructuralFamilyStore {
    families: BTreeMap<StructuralFamilyKey, StructuralSourceEnvelope>,
    instance_intervals: BTreeMap<InstanceId, IntervalOwner<InstanceId>>,
    scheduler_sequence_intervals: BTreeMap<SequenceId, IntervalOwner<SequenceId>>,
    public_sequence_intervals: BTreeMap<SequenceId, IntervalOwner<SequenceId>>,
    sources_by_cursor: BTreeMap<CursorId, BTreeSet<StructuralFamilyKey>>,
}

impl Clone for StructuralFamilyStore {
    fn clone(&self) -> Self {
        #[cfg(test)]
        record_structural_family_preflight(|footprint| {
            footprint.projected_store_clones += 1;
        });
        Self {
            families: self.families.clone(),
            instance_intervals: self.instance_intervals.clone(),
            scheduler_sequence_intervals: self.scheduler_sequence_intervals.clone(),
            public_sequence_intervals: self.public_sequence_intervals.clone(),
            sources_by_cursor: self.sources_by_cursor.clone(),
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct StructuralFallbackStore {
    sources: BTreeMap<StructuralFamilyKey, StructuralSourceEnvelope>,
    instance_intervals: BTreeMap<InstanceId, IntervalOwner<InstanceId>>,
    scheduler_sequence_intervals: BTreeMap<SequenceId, IntervalOwner<SequenceId>>,
    public_sequence_intervals: BTreeMap<SequenceId, IntervalOwner<SequenceId>>,
    sources_by_cursor: BTreeMap<CursorId, BTreeSet<StructuralFamilyKey>>,
}

#[allow(clippy::too_many_arguments)]
fn validate_disjoint_intervals<I: Copy + Ord>(
    left: &BTreeMap<I, IntervalOwner<I>>,
    right: &BTreeMap<I, IntervalOwner<I>>,
    message: &'static str,
) -> Result<(), EngineV2Error> {
    for (start, owner) in left {
        let contains_start = right
            .range(..=*start)
            .next_back()
            .is_some_and(|(_, candidate)| candidate.end_exclusive > *start);
        let starts_inside = right.range(*start..owner.end_exclusive).next().is_some();
        if contains_start || starts_inside {
            return Err(family_invariant(message));
        }
    }
    Ok(())
}

fn validate_projected_frontiers(
    scheduler_end: Option<SequenceId>,
    public_end: Option<SequenceId>,
    next_scheduler_sequence: SequenceId,
    next_public_sequence: SequenceId,
    scheduler_message: &'static str,
    public_message: &'static str,
) -> Result<(), EngineV2Error> {
    if scheduler_end.is_some_and(|end| end > next_scheduler_sequence) {
        return Err(family_invariant(scheduler_message));
    }
    if public_end.is_some_and(|end| end > next_public_sequence) {
        return Err(family_invariant(public_message));
    }
    Ok(())
}

fn validate_descriptor_key(
    key: &StructuralFamilyKey,
    descriptor: &StructuralFamilyDescriptor,
) -> Result<(), EngineV2Error> {
    if key != &StructuralFamilyKey::from_descriptor(descriptor) {
        return Err(family_invariant(
            "structural family key disagrees with its immutable descriptor",
        ));
    }
    Ok(())
}

fn projected_cursor_endpoint<'a>(
    cursors: &'a BTreeMap<CursorId, CursorState>,
    projected_cursors: &'a BTreeMap<CursorId, Option<CursorState>>,
    cursor: CursorId,
) -> Option<&'a CursorState> {
    match projected_cursors.get(&cursor) {
        Some(projected) => projected.as_ref(),
        None => cursors.get(&cursor),
    }
}

fn validate_source_against_cursor_journal(
    source: &StructuralSourceEnvelope,
    program: &Program,
    cursors: &BTreeMap<CursorId, CursorState>,
    projected_cursors: &BTreeMap<CursorId, Option<CursorState>>,
    cursor_checkpoints: &BTreeMap<CursorId, Vec<CursorState>>,
    context: &ConstructionContext<'_>,
) -> Result<(), EngineV2Error> {
    let cursor_id = source.cursor().id();
    let mut checkpoint_error = None;
    if let Some(checkpoints) = cursor_checkpoints.get(&cursor_id) {
        for checkpoint in checkpoints {
            match source.validate_against(program, Some(checkpoint), context) {
                Ok(()) => return Ok(()),
                Err(error) => checkpoint_error = Some(error),
            }
        }
    }
    match source.validate_against(
        program,
        projected_cursor_endpoint(cursors, projected_cursors, cursor_id),
        context,
    ) {
        Ok(()) => Ok(()),
        Err(error) => Err(checkpoint_error.unwrap_or(error)),
    }
}

fn edit_endpoints(
    edit: &StructuralFamilyEdit,
    applying: bool,
) -> (
    Option<&StructuralSourceEnvelope>,
    Option<&StructuralSourceEnvelope>,
) {
    if applying {
        (edit.before.as_ref(), edit.after.as_ref())
    } else {
        (edit.after.as_ref(), edit.before.as_ref())
    }
}

fn fallback_edit_endpoints(
    edit: &StructuralFallbackEdit,
    applying: bool,
) -> (
    Option<&StructuralSourceEnvelope>,
    Option<&StructuralSourceEnvelope>,
) {
    if applying {
        (edit.before.as_ref(), edit.after.as_ref())
    } else {
        (edit.after.as_ref(), edit.before.as_ref())
    }
}

fn preflight_interval_insertion<I: Copy + Ord>(
    resident: &BTreeMap<I, IntervalOwner<I>>,
    local: &mut BTreeMap<I, IntervalOwner<I>>,
    removed: &BTreeSet<StructuralFamilyKey>,
    first: I,
    end_exclusive: I,
    family: StructuralFamilyKey,
    overlap_message: &'static str,
) -> Result<(), EngineV2Error> {
    for (_, owner) in resident.range(..=first).rev() {
        #[cfg(test)]
        record_structural_family_preflight(|footprint| {
            footprint.interval_neighbor_visits += 1;
        });
        if removed.contains(&owner.family) {
            continue;
        }
        if first < owner.end_exclusive {
            return Err(family_invariant(overlap_message));
        }
        break;
    }
    for (next, owner) in resident.range(first..) {
        #[cfg(test)]
        record_structural_family_preflight(|footprint| {
            footprint.interval_neighbor_visits += 1;
        });
        if removed.contains(&owner.family) {
            continue;
        }
        if *next < end_exclusive {
            return Err(family_invariant(overlap_message));
        }
        break;
    }
    insert_interval(local, first, end_exclusive, &family, overlap_message)
}

fn validate_interval_endpoint<I: Copy + Ord>(
    intervals: &BTreeMap<I, IntervalOwner<I>>,
    first: I,
    end_exclusive: I,
    family: &StructuralFamilyKey,
    message: &'static str,
) -> Result<(), EngineV2Error> {
    let expected = IntervalOwner {
        start: first,
        end_exclusive,
        family: *family,
    };
    if intervals.get(&first) != Some(&expected) {
        return Err(family_invariant(message));
    }
    Ok(())
}

fn locate_at<I: Copy + Ord>(
    intervals: &BTreeMap<I, IntervalOwner<I>>,
    value: I,
    offset_from: impl FnOnce(I, I) -> Option<u64>,
) -> Option<StructuralMemberLocator> {
    locate_at_observed(intervals, value, offset_from, || {})
}

fn locate_at_observed<I: Copy + Ord>(
    intervals: &BTreeMap<I, IntervalOwner<I>>,
    value: I,
    offset_from: impl FnOnce(I, I) -> Option<u64>,
    mut observe_predecessor_query: impl FnMut(),
) -> Option<StructuralMemberLocator> {
    observe_predecessor_query();
    let (_, owner) = intervals.range(..=value).next_back()?;
    if value >= owner.end_exclusive {
        return None;
    }
    Some(StructuralMemberLocator {
        source: owner.family,
        descriptor_offset: offset_from(value, owner.start)?,
    })
}

fn insert_interval<I: Copy + Ord>(
    intervals: &mut BTreeMap<I, IntervalOwner<I>>,
    first: I,
    end_exclusive: I,
    family: &StructuralFamilyKey,
    overlap_message: &'static str,
) -> Result<(), EngineV2Error> {
    if intervals
        .range(..=first)
        .next_back()
        .is_some_and(|(_, owner)| first < owner.end_exclusive)
        || intervals
            .range(first..)
            .next()
            .is_some_and(|(next, _)| *next < end_exclusive)
    {
        return Err(family_invariant(overlap_message));
    }
    intervals.insert(
        first,
        IntervalOwner {
            start: first,
            end_exclusive,
            family: *family,
        },
    );
    Ok(())
}

fn remove_interval_exact<I: Copy + Ord>(
    intervals: &mut BTreeMap<I, IntervalOwner<I>>,
    first: I,
    end_exclusive: I,
    family: &StructuralFamilyKey,
    message: &'static str,
) -> Result<(), EngineV2Error> {
    let expected = IntervalOwner {
        start: first,
        end_exclusive,
        family: *family,
    };
    if intervals.remove(&first).as_ref() != Some(&expected) {
        return Err(family_invariant(message));
    }
    Ok(())
}

fn family_invariant(message: impl Into<String>) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "structural-family",
        message: message.into(),
    }
}
