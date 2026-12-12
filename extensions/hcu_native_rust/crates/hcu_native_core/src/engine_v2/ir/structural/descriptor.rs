use super::{
    encode_schema, Arc, CanonicalSignatureSink, ConstructionContext, EngineV2Error, ExecutionPath,
    InstanceId, InstanceRange, LogicalOpId, NodeTemplate, Program, ResourceBindingFormula,
    SequenceId, SequenceRange, StructuralBehaviorPartition, StructuralDomain,
    StructuralLeafFormula, StructuralProgramAuthority, TemplateId, FAMILY_DESCRIPTOR_SCHEMA,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralMemberIdentity {
    ordinal: u64,
    instance: InstanceId,
    scheduler_sequence: SequenceId,
    public_sequence: Option<(TemplateId, SequenceId)>,
    logical: LogicalOpId,
    path: ExecutionPath,
}

impl StructuralMemberIdentity {
    #[cfg(test)]
    pub(crate) const fn ordinal(&self) -> u64 {
        self.ordinal
    }

    pub(crate) const fn instance(&self) -> InstanceId {
        self.instance
    }

    pub(crate) const fn scheduler_sequence(&self) -> SequenceId {
        self.scheduler_sequence
    }

    pub(crate) const fn public_sequence(&self) -> Option<(TemplateId, SequenceId)> {
        self.public_sequence
    }

    pub(crate) const fn logical(&self) -> &LogicalOpId {
        &self.logical
    }

    #[cfg(test)]
    pub(crate) const fn path(&self) -> &ExecutionPath {
        &self.path
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StructuralFamilyDescriptor {
    authority: StructuralProgramAuthority,
    domain: StructuralDomain,
    leaf: StructuralLeafFormula,
    binding: ResourceBindingFormula,
    behavior_partition: StructuralBehaviorPartition,
    pub(super) instances: InstanceRange,
    scheduler_sequences: SequenceRange,
    public_sequences: Option<(TemplateId, SequenceRange)>,
    pub(super) normalized_signature: Arc<[u8]>,
}

pub(crate) struct ValidatedStructuralFamily<'a> {
    descriptor: &'a StructuralFamilyDescriptor,
    program: &'a Program,
}

impl StructuralFamilyDescriptor {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        program: &Program,
        authority: StructuralProgramAuthority,
        leaf: StructuralLeafFormula,
        binding: ResourceBindingFormula,
        instances: InstanceRange,
        scheduler_sequences: SequenceRange,
        public_sequences: Option<(TemplateId, SequenceRange)>,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        authority.validate_against(program, context)?;
        leaf.validate_against(program, authority.job(), context)?;
        binding.validate_against(program, &authority, context)?;
        if binding.template() != leaf.template() {
            return Err(EngineV2Error::ModelValidation(
                "structural family leaf and binding endpoints disagree".to_string(),
            ));
        }
        let domain = leaf.path().domain().clone();
        let behavior_partition =
            StructuralBehaviorPartition::new(program, &authority, &leaf, context)?;
        validate_descriptor_lengths(&domain, instances, scheduler_sequences, public_sequences)?;
        validate_public_sequence_authority(program, leaf.template(), public_sequences)?;
        let normalized_signature =
            context.build_signature("structural family descriptor signature", |sink| {
                Self::encode_fields(
                    &authority,
                    &domain,
                    &leaf,
                    &binding,
                    &behavior_partition,
                    instances,
                    scheduler_sequences,
                    public_sequences,
                    sink,
                )
            })?;
        let descriptor = Self {
            authority,
            domain,
            leaf,
            binding,
            behavior_partition,
            instances,
            scheduler_sequences,
            public_sequences,
            normalized_signature,
        };
        descriptor.validate(context)?;
        Ok(descriptor)
    }

    pub(crate) const fn authority(&self) -> &StructuralProgramAuthority {
        &self.authority
    }

    pub(crate) const fn domain(&self) -> &StructuralDomain {
        &self.domain
    }

    pub(crate) const fn leaf(&self) -> &StructuralLeafFormula {
        &self.leaf
    }

    pub(crate) const fn binding(&self) -> &ResourceBindingFormula {
        &self.binding
    }

    pub(crate) fn proves_member_distinct_scopes(&self) -> Result<bool, EngineV2Error> {
        self.leaf.path().proves_member_distinct_scopes()
    }

    pub(crate) const fn behavior_partition(&self) -> &StructuralBehaviorPartition {
        &self.behavior_partition
    }

    pub(crate) const fn instances(&self) -> InstanceRange {
        self.instances
    }

    pub(crate) const fn scheduler_sequences(&self) -> SequenceRange {
        self.scheduler_sequences
    }

    pub(crate) const fn public_sequences(&self) -> Option<(TemplateId, SequenceRange)> {
        self.public_sequences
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

    #[cfg(test)]
    pub(crate) fn replace_instances_for_test(&mut self, instances: InstanceRange) {
        self.instances = instances;
    }

    pub(crate) fn validate(&self, context: &ConstructionContext<'_>) -> Result<(), EngineV2Error> {
        self.authority.validate(context)?;
        self.domain.validate(context)?;
        self.leaf.validate(context)?;
        self.binding.validate(context)?;
        self.behavior_partition
            .validate_bindings(&self.authority, &self.leaf, context)?;
        if self.leaf.path().root() != self.authority.root()
            || self.leaf.path().domain() != &self.domain
        {
            return Err(EngineV2Error::ModelValidation(
                "structural family path authority or domain is inconsistent".to_string(),
            ));
        }
        if self.binding.authority_signature.as_ref() != self.authority.normalized_signature()
            || self.binding.template() != self.leaf.template()
        {
            return Err(EngineV2Error::ModelValidation(
                "structural family binding authority or endpoint is inconsistent".to_string(),
            ));
        }
        validate_descriptor_lengths(
            &self.domain,
            self.instances,
            self.scheduler_sequences,
            self.public_sequences,
        )?;
        context.verify_signature(
            self.normalized_signature.as_ref(),
            "structural family descriptor signature",
            |sink| {
                Self::encode_fields(
                    &self.authority,
                    &self.domain,
                    &self.leaf,
                    &self.binding,
                    &self.behavior_partition,
                    self.instances,
                    self.scheduler_sequences,
                    self.public_sequences,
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
        self.validate(context)?;
        self.authority.validate_against(program, context)?;
        self.leaf
            .validate_against(program, self.authority.job(), context)?;
        self.binding
            .validate_against(program, &self.authority, context)?;
        validate_public_sequence_authority(program, self.leaf.template(), self.public_sequences)?;
        Ok(())
    }

    pub(crate) fn validated<'a>(
        &'a self,
        program: &'a Program,
        context: &ConstructionContext<'_>,
    ) -> Result<ValidatedStructuralFamily<'a>, EngineV2Error> {
        self.validate_against(program, context)?;
        Ok(ValidatedStructuralFamily {
            descriptor: self,
            program,
        })
    }

    fn resolve_validated(
        &self,
        ordinal: u64,
        context: &ConstructionContext<'_>,
    ) -> Result<StructuralMemberIdentity, EngineV2Error> {
        let offset = self.domain.relative_offset(ordinal)?;
        let instance = self.instances.at(offset)?;
        let scheduler_sequence = self.scheduler_sequences.at(offset)?;
        let public_sequence = self
            .public_sequences
            .map(|(template, sequences)| sequences.at(offset).map(|value| (template, value)))
            .transpose()?;
        let (path, logical) =
            self.leaf
                .resolve(self.authority.job(), instance, ordinal, context)?;
        Ok(StructuralMemberIdentity {
            ordinal,
            instance,
            scheduler_sequence,
            public_sequence,
            logical,
            path,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn encode_fields(
        authority: &StructuralProgramAuthority,
        domain: &StructuralDomain,
        leaf: &StructuralLeafFormula,
        binding: &ResourceBindingFormula,
        behavior_partition: &StructuralBehaviorPartition,
        instances: InstanceRange,
        scheduler_sequences: SequenceRange,
        public_sequences: Option<(TemplateId, SequenceRange)>,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        encode_schema(sink, FAMILY_DESCRIPTOR_SCHEMA)?;
        sink.write_len_prefixed(
            authority.normalized_signature(),
            "structural family authority signature length",
        )?;
        sink.write_len_prefixed(
            domain.normalized_signature(),
            "structural family domain signature length",
        )?;
        sink.write_len_prefixed(
            leaf.normalized_signature(),
            "structural family leaf signature length",
        )?;
        sink.write_len_prefixed(
            binding.normalized_signature(),
            "structural family binding signature length",
        )?;
        sink.write_len_prefixed(
            behavior_partition.signature(),
            "structural family behavior partition signature length",
        )?;
        instances.encode_signature(sink)?;
        scheduler_sequences.encode_signature(sink)?;
        match public_sequences {
            None => sink.write_u8(0),
            Some((template, sequences)) => {
                sink.write_u8(1)?;
                sink.write_u32(template.0)?;
                sequences.encode_signature(sink)
            }
        }
    }
}

impl ValidatedStructuralFamily<'_> {
    pub(crate) fn resolve(
        &self,
        ordinal: u64,
        context: &ConstructionContext<'_>,
    ) -> Result<StructuralMemberIdentity, EngineV2Error> {
        if self.program.revision() != self.descriptor.authority.program_revision() {
            return Err(EngineV2Error::ModelValidation(
                "validated structural family has a stale program revision".to_string(),
            ));
        }
        self.descriptor.resolve_validated(ordinal, context)
    }
}

fn validate_descriptor_lengths(
    domain: &StructuralDomain,
    instances: InstanceRange,
    scheduler_sequences: SequenceRange,
    public_sequences: Option<(TemplateId, SequenceRange)>,
) -> Result<(), EngineV2Error> {
    let len = domain.len();
    if instances.len() != len
        || scheduler_sequences.len() != len
        || public_sequences.is_some_and(|(_, sequences)| sequences.len() != len)
    {
        return Err(EngineV2Error::ModelValidation(
            "structural family identity ranges must match its domain cardinality".to_string(),
        ));
    }
    if public_sequences.is_some_and(|(_, sequences)| sequences.first().0 == 0) {
        return Err(EngineV2Error::ModelValidation(
            "structural family public sequence range must be nonzero".to_string(),
        ));
    }
    Ok(())
}

fn validate_public_sequence_authority(
    program: &Program,
    leaf_template: TemplateId,
    public_sequences: Option<(TemplateId, SequenceRange)>,
) -> Result<(), EngineV2Error> {
    let Some((source_template, _)) = public_sequences else {
        return Ok(());
    };
    let canonical_source = match program.template(leaf_template)? {
        NodeTemplate::Acquire(_) => program
            .dqc_lifecycle(leaf_template)?
            .services
            .first()
            .copied()
            .ok_or_else(|| {
                EngineV2Error::ModelValidation(
                    "structural family acquire lifecycle has no public source service".to_string(),
                )
            })?,
        _ => leaf_template,
    };
    if source_template != canonical_source {
        return Err(EngineV2Error::ModelValidation(
            "structural family public sequences require the canonical public source template"
                .to_string(),
        ));
    }
    Ok(())
}
