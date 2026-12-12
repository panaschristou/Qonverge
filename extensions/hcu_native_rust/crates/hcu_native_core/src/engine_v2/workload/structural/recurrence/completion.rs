#[cfg(test)]
use super::super::completion_locus::CompletionLocusBand;
#[cfg(test)]
use super::StructuralRecurrenceResidentFootprint;
use super::{
    encode_recurrence_schema, recurrence_invariant, Arc, CanonicalSignatureSink,
    CompletionLocusTable, ConstructionContext, CursorId, EngineV2Error, Program,
    StructuralCompletionLocus, StructuralDomain, StructuralFamilyDescriptor, StructuralFamilyKey,
    StructuralRecurrenceKey, StructuralSourceEnvelope, COMPLETION_LOCUS_SCHEMA,
};

#[cfg(test)]
impl StructuralRecurrenceResidentFootprint {
    pub(crate) fn total_units(self) -> usize {
        self.completion_tables
            .saturating_add(self.recurrence_states)
            .saturating_add(self.source_dependency_entries)
            .saturating_add(self.cursor_dependency_entries)
            .saturating_add(self.ready_slices)
            .saturating_add(self.sparse_retirement_nodes)
            .saturating_add(self.lifecycle_witnesses)
            .saturating_add(self.continuation_witnesses)
    }
}

impl StructuralCompletionLocus {
    pub(crate) fn new(
        source: &StructuralSourceEnvelope,
        band_index: u32,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        let band =
            source
                .completion()
                .bands()
                .get(usize::try_from(band_index).map_err(|_| {
                    EngineV2Error::IdentityOverflow("structural completion band index")
                })?)
                .ok_or_else(|| {
                    EngineV2Error::ModelValidation(
                        "structural completion locus references an unknown band".to_string(),
                    )
                })?;
        let source_key = StructuralFamilyKey::from_descriptor(source.descriptor());
        let cursor = source.cursor().id();
        let program_revision = source.cursor().program_revision();
        let descriptor_signature: Arc<[u8]> = Arc::from(source.descriptor().signature());
        let source_signature: Arc<[u8]> = Arc::from(source.signature());
        let cursor_signature: Arc<[u8]> = Arc::from(source.cursor().signature());
        let band_signature: Arc<[u8]> = Arc::from(band.signature());
        let domain = band.domain().clone();
        let normalized_signature =
            context.build_signature("structural completion locus signature", |sink| {
                Self::encode_fields(
                    &source_key,
                    cursor,
                    band_index,
                    program_revision,
                    &domain,
                    descriptor_signature.as_ref(),
                    source_signature.as_ref(),
                    cursor_signature.as_ref(),
                    band_signature.as_ref(),
                    sink,
                )
            })?;
        let locus = Self {
            key: StructuralRecurrenceKey::new(source_key, cursor, band_index),
            program_revision,
            domain,
            descriptor_signature,
            source_signature,
            cursor_signature,
            band_signature,
            normalized_signature,
        };
        locus.validate_against(source, context)?;
        Ok(locus)
    }

    pub(crate) const fn source(&self) -> &StructuralFamilyKey {
        self.key.family()
    }

    pub(crate) const fn cursor(&self) -> CursorId {
        self.key.cursor()
    }

    pub(crate) const fn band_index(&self) -> u32 {
        self.key.band_index()
    }

    pub(crate) const fn key(&self) -> &StructuralRecurrenceKey {
        &self.key
    }

    #[cfg(test)]
    pub(crate) const fn program_revision(&self) -> u64 {
        self.program_revision
    }

    pub(crate) const fn domain(&self) -> &StructuralDomain {
        &self.domain
    }

    pub(crate) fn source_signature(&self) -> &[u8] {
        self.source_signature.as_ref()
    }

    pub(crate) fn cursor_signature(&self) -> &[u8] {
        self.cursor_signature.as_ref()
    }

    pub(crate) fn band_signature(&self) -> &[u8] {
        self.band_signature.as_ref()
    }

    pub(crate) fn signature(&self) -> &[u8] {
        self.normalized_signature.as_ref()
    }

    pub(crate) fn validate_against(
        &self,
        source: &StructuralSourceEnvelope,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        let expected_key = StructuralFamilyKey::from_descriptor(source.descriptor());
        let band =
            source
                .completion()
                .bands()
                .get(usize::try_from(self.band_index()).map_err(|_| {
                    EngineV2Error::IdentityOverflow("structural completion band index")
                })?)
                .ok_or_else(|| {
                    EngineV2Error::ModelValidation(
                        "structural completion locus references an unknown band".to_string(),
                    )
                })?;
        if self.source() != &expected_key
            || self.cursor() != source.cursor().id()
            || self.program_revision != source.cursor().program_revision()
            || self.domain != *band.domain()
            || self.descriptor_signature.as_ref() != source.descriptor().signature()
            || self.source_signature.as_ref() != source.signature()
            || self.cursor_signature.as_ref() != source.cursor().signature()
            || self.band_signature.as_ref() != band.signature()
        {
            return Err(EngineV2Error::ModelValidation(
                "structural completion locus disagrees with retained source authority".to_string(),
            ));
        }
        context.verify_signature(
            self.normalized_signature.as_ref(),
            "structural completion locus signature",
            |sink| {
                Self::encode_fields(
                    self.source(),
                    self.cursor(),
                    self.band_index(),
                    self.program_revision,
                    &self.domain,
                    self.descriptor_signature.as_ref(),
                    self.source_signature.as_ref(),
                    self.cursor_signature.as_ref(),
                    self.band_signature.as_ref(),
                    sink,
                )
            },
        )
    }

    pub(super) fn validate_against_authority(
        &self,
        descriptor: &StructuralFamilyDescriptor,
        table: &CompletionLocusTable,
        program: &Program,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        descriptor.validate_against(program, context)?;
        table.validate_against(program, descriptor, context)?;
        let band =
            table
                .bands()
                .get(usize::try_from(self.band_index()).map_err(|_| {
                    EngineV2Error::IdentityOverflow("structural completion band index")
                })?)
                .ok_or_else(|| {
                    recurrence_invariant("structural completion locus references an unknown band")
                })?;
        if self.source() != &StructuralFamilyKey::from_descriptor(descriptor)
            || self.program_revision != program.revision()
            || self.program_revision != descriptor.authority().program_revision()
            || self.domain != *band.domain()
            || self.descriptor_signature.as_ref() != descriptor.signature()
            || self.band_signature.as_ref() != band.signature()
            || self.source_signature.is_empty()
            || self.cursor_signature.is_empty()
        {
            return Err(recurrence_invariant(
                "structural completion locus has stale source, cursor, band, or program authority",
            ));
        }
        context.verify_signature(
            self.normalized_signature.as_ref(),
            "structural completion locus signature",
            |sink| {
                Self::encode_fields(
                    self.source(),
                    self.cursor(),
                    self.band_index(),
                    self.program_revision,
                    &self.domain,
                    self.descriptor_signature.as_ref(),
                    self.source_signature.as_ref(),
                    self.cursor_signature.as_ref(),
                    self.band_signature.as_ref(),
                    sink,
                )
            },
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn encode_fields(
        source: &StructuralFamilyKey,
        cursor: CursorId,
        band_index: u32,
        program_revision: u64,
        domain: &StructuralDomain,
        descriptor_signature: &[u8],
        source_signature: &[u8],
        cursor_signature: &[u8],
        band_signature: &[u8],
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        encode_recurrence_schema(sink, COMPLETION_LOCUS_SCHEMA)?;
        let mut source_bytes = Vec::new();
        source.append_signature(&mut source_bytes);
        sink.write_len_prefixed(
            &source_bytes,
            "structural completion locus source-key signature length",
        )?;
        sink.write_u64(cursor.0)?;
        sink.write_u32(band_index)?;
        sink.write_u64(program_revision)?;
        sink.write_len_prefixed(
            domain.normalized_signature(),
            "structural completion locus domain signature length",
        )?;
        sink.write_len_prefixed(
            descriptor_signature,
            "structural completion locus descriptor signature length",
        )?;
        sink.write_len_prefixed(
            source_signature,
            "structural completion locus source signature length",
        )?;
        sink.write_len_prefixed(
            cursor_signature,
            "structural completion locus cursor signature length",
        )?;
        sink.write_len_prefixed(
            band_signature,
            "structural completion locus band signature length",
        )
    }

    #[cfg(test)]
    pub(super) fn synthetic(
        source: StructuralFamilyKey,
        cursor: CursorId,
        band_index: u32,
        band: &CompletionLocusBand,
    ) -> Result<Self, EngineV2Error> {
        let mut source_signature = Vec::new();
        source.append_signature(&mut source_signature);
        let cursor_signature = cursor.0.to_le_bytes().to_vec();
        let mut normalized_signature = b"SCL1-test".to_vec();
        normalized_signature.extend_from_slice(&source_signature);
        normalized_signature.extend_from_slice(&cursor_signature);
        normalized_signature.extend_from_slice(&band_index.to_le_bytes());
        normalized_signature.extend_from_slice(band.signature());
        Ok(Self {
            key: StructuralRecurrenceKey::new(source, cursor, band_index),
            program_revision: 0,
            domain: band.domain().clone(),
            descriptor_signature: Arc::from(source_signature.as_slice()),
            source_signature: source_signature.into(),
            cursor_signature: cursor_signature.into(),
            band_signature: Arc::from(band.signature()),
            normalized_signature: normalized_signature.into(),
        })
    }

    #[cfg(test)]
    pub(super) fn from_descriptor_for_test(
        descriptor: &StructuralFamilyDescriptor,
        cursor: CursorId,
        band_index: u32,
        band: &CompletionLocusBand,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        let source = StructuralFamilyKey::from_descriptor(descriptor);
        let program_revision = descriptor.authority().program_revision();
        let descriptor_signature: Arc<[u8]> = Arc::from(descriptor.signature());
        let source_signature = Arc::clone(&descriptor_signature);
        let cursor_signature: Arc<[u8]> = Arc::from(cursor.0.to_le_bytes());
        let band_signature: Arc<[u8]> = Arc::from(band.signature());
        let domain = band.domain().clone();
        let normalized_signature =
            context.build_signature("structural completion locus signature", |sink| {
                Self::encode_fields(
                    &source,
                    cursor,
                    band_index,
                    program_revision,
                    &domain,
                    descriptor_signature.as_ref(),
                    source_signature.as_ref(),
                    cursor_signature.as_ref(),
                    band_signature.as_ref(),
                    sink,
                )
            })?;
        Ok(Self {
            key: StructuralRecurrenceKey::new(source, cursor, band_index),
            program_revision,
            domain,
            descriptor_signature,
            source_signature,
            cursor_signature,
            band_signature,
            normalized_signature,
        })
    }

    #[cfg(test)]
    pub(crate) fn corrupt_signature_for_test(&mut self) {
        let mut signature = self.normalized_signature.to_vec();
        if let Some(last) = signature.last_mut() {
            *last ^= 0x80;
        }
        self.normalized_signature = signature.into();
    }
}
