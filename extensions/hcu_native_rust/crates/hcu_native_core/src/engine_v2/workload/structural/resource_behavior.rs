use std::{collections::BTreeSet, sync::Arc};

use super::{
    resident_structural_authority, AdmissionRejection, CanonicalSignatureSink, ConstructionContext,
    ConstructionLimitKind, EngineV2Error, InstanceId, ResourceCatalog, ResourceDemand, ResourceId,
    SchedulerState, StructuralFamilyKey,
};

const DOMAIN_SCHEMA: &[u8; 4] = b"RBD1";
const FEASIBILITY_SCHEMA: &[u8; 4] = b"RBF1";
const DOMAIN_SCHEMA_VERSION: u16 = 1;
const FEASIBILITY_SCHEMA_VERSION: u16 = 1;
const DEPENDENCY_SCHEMA: &[u8; 4] = b"RBG1";
const BLOCKED_CELL_SCHEMA: &[u8; 4] = b"RBC1";
const DEPENDENCY_SCHEMA_VERSION: u16 = 1;
const BLOCKED_CELL_SCHEMA_VERSION: u16 = 1;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ResourceBehaviorDomainInput {
    pub(crate) family: StructuralFamilyKey,
    pub(crate) descriptor_signature: Arc<[u8]>,
    pub(crate) behavior_band_signature: Arc<[u8]>,
    pub(crate) binding_formula_signature: Arc<[u8]>,
    pub(crate) recurrence_progress_signature: Arc<[u8]>,
    pub(crate) start: u64,
    pub(crate) len: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ResourceBehaviorDomainProof {
    input: ResourceBehaviorDomainInput,
    end_exclusive: u64,
    normalized_signature: Arc<[u8]>,
}

impl ResourceBehaviorDomainProof {
    pub(crate) fn capture(
        state: &SchedulerState,
        instance: InstanceId,
        context: &ConstructionContext<'_>,
    ) -> Result<Option<Self>, EngineV2Error> {
        let Some(lifecycle) = state.structural_recurrence.lifecycle(instance) else {
            return Ok(None);
        };
        if !lifecycle.is_queued() {
            return Ok(None);
        }
        let family = lifecycle.source().family();
        let (descriptor, _) = resident_structural_authority(
            &state.structural_families,
            &state.structural_fallbacks,
            family,
        )?
        .ok_or_else(|| {
            EngineV2Error::CertificateValidation(
                "queued structural cell has no resident family authority".to_string(),
            )
        })?;
        descriptor.validate_against(&state.program, context)?;
        let recurrence = state
            .structural_recurrence
            .validated_queued_cell_state(instance, descriptor, &state.program, context)?
            .ok_or_else(|| {
                EngineV2Error::CertificateValidation(
                    "queued structural cell has no live recurrence authority".to_string(),
                )
            })?;
        let ordinal = lifecycle.source().structural_ordinal();
        let behavior_band = descriptor.behavior_partition().lookup(ordinal, context)?;
        let start = behavior_band.domain().start().max(recurrence.band_start());
        let end_exclusive = behavior_band
            .domain()
            .end_exclusive()
            .min(recurrence.exposed_end_exclusive());
        let len = end_exclusive
            .checked_sub(start)
            .filter(|len| *len > 0)
            .ok_or_else(|| {
                EngineV2Error::CertificateValidation(
                    "queued structural cell has an empty live behavior intersection".to_string(),
                )
            })?;
        if ordinal < start || ordinal >= end_exclusive {
            return Err(EngineV2Error::CertificateValidation(
                "queued structural member is outside its live behavior cell".to_string(),
            ));
        }
        Self::seal(
            ResourceBehaviorDomainInput {
                family: *family,
                descriptor_signature: Arc::from(descriptor.signature()),
                behavior_band_signature: Arc::from(behavior_band.signature()),
                binding_formula_signature: Arc::from(descriptor.binding().normalized_signature()),
                recurrence_progress_signature: recurrence.progress_signature(),
                start,
                len,
            },
            context,
        )
        .map(Some)
    }

    pub(crate) fn seal(
        input: ResourceBehaviorDomainInput,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        if input.descriptor_signature.is_empty()
            || input.behavior_band_signature.is_empty()
            || input.binding_formula_signature.is_empty()
            || input.recurrence_progress_signature.is_empty()
        {
            return Err(EngineV2Error::CertificateConstruction(
                "resource behavior domain has empty authority".to_string(),
            ));
        }
        if input.len == 0 {
            return Err(EngineV2Error::CertificateConstruction(
                "resource behavior domain must be nonempty".to_string(),
            ));
        }
        let end_exclusive =
            input
                .start
                .checked_add(input.len)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "resource behavior domain endpoint",
                ))?;
        let normalized_signature =
            context.build_signature("resource behavior domain signature", |sink| {
                sink.write_bytes(DOMAIN_SCHEMA)?;
                sink.write_u16(DOMAIN_SCHEMA_VERSION)?;
                let mut family = Vec::new();
                input.family.append_signature(&mut family);
                sink.write_len_prefixed(&family, "resource behavior family signature length")?;
                sink.write_len_prefixed(
                    input.descriptor_signature.as_ref(),
                    "resource behavior descriptor signature length",
                )?;
                sink.write_len_prefixed(
                    input.behavior_band_signature.as_ref(),
                    "resource behavior band signature length",
                )?;
                sink.write_len_prefixed(
                    input.binding_formula_signature.as_ref(),
                    "resource behavior binding signature length",
                )?;
                sink.write_len_prefixed(
                    input.recurrence_progress_signature.as_ref(),
                    "resource behavior progress signature length",
                )?;
                sink.write_u64(input.start)?;
                sink.write_u64(input.len)
            })?;
        Ok(Self {
            input,
            end_exclusive,
            normalized_signature,
        })
    }

    #[cfg(test)]
    pub(crate) const fn start(&self) -> u64 {
        self.input.start
    }

    #[cfg(test)]
    pub(crate) const fn len(&self) -> u64 {
        self.input.len
    }

    #[cfg(test)]
    pub(crate) const fn contains(&self, ordinal: u64) -> bool {
        self.input.start <= ordinal && ordinal < self.end_exclusive
    }

    #[cfg(test)]
    pub(crate) fn signature(&self) -> &[u8] {
        self.normalized_signature.as_ref()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct AdmissionFeasibilitySignature(Arc<[u8]>);

impl AdmissionFeasibilitySignature {
    pub(crate) fn capture(
        demands: &[ResourceDemand],
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        let mut canonical = demands.iter().collect::<Vec<_>>();
        canonical.sort_by_key(|demand| demand.resource);
        let signature =
            context.build_signature("resource behavior feasibility signature", |sink| {
                sink.write_bytes(FEASIBILITY_SCHEMA)?;
                sink.write_u16(FEASIBILITY_SCHEMA_VERSION)?;
                sink.write_len(canonical.len(), "resource behavior demand count")?;
                for demand in &canonical {
                    encode_blocked_feasibility(demand, sink)?;
                }
                Ok(())
            })?;
        Ok(Self(signature))
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct ResourceBehaviorCellKey {
    domain_signature: Arc<[u8]>,
    feasibility_signature: Arc<[u8]>,
}

impl ResourceBehaviorCellKey {
    pub(crate) fn new(
        domain: &ResourceBehaviorDomainProof,
        feasibility: &AdmissionFeasibilitySignature,
    ) -> Self {
        Self {
            domain_signature: Arc::clone(&domain.normalized_signature),
            feasibility_signature: Arc::clone(&feasibility.0),
        }
    }
}

fn encode_blocked_feasibility(
    demand: &ResourceDemand,
    sink: &mut dyn CanonicalSignatureSink,
) -> Result<(), EngineV2Error> {
    // Structural authority proves generated identities are injective members of the
    // same family. Placement and service identity can influence a successful choice,
    // but cannot turn an unchanged rejection into an admission: replicated and
    // partitioned arbiters fall back to any feasible lane, while service arbiters use
    // the signed work/rank/weight fields for admission. Identity-bearing lock, token,
    // route, and batch semantics remain encoded below.
    sink.write_u32(demand.resource.0)?;
    demand.capacity.encode_signature(sink)?;
    encode_option_u16(sink, demand.preferred_lane.map(|lane| lane.0))?;
    sink.write_u8(u8::from(demand.affinity.is_some()))?;
    match &demand.service {
        Some(service) => {
            sink.write_u8(1)?;
            sink.write_u128(service.work.raw())?;
            sink.write_bytes(&service.priority.to_le_bytes())?;
            sink.write_u32(service.weight)?;
        }
        None => sink.write_u8(0)?,
    }
    encode_option_u32(sink, demand.lock.map(|lock| lock.0))?;
    encode_option_u64(sink, demand.token.map(|token| token.0))?;
    match demand.route {
        Some(route) => {
            sink.write_u8(1)?;
            sink.write_u32(route.source.0)?;
            sink.write_u32(route.destination.0)?;
            sink.write_u64(route.payload_bytes)?;
            sink.write_u8(route.policy.tag())?;
            sink.write_u8(u8::from(route.exclusive))?;
            match route.duration_override {
                Some(duration) => {
                    sink.write_u8(1)?;
                    sink.write_i128(duration.raw())?;
                }
                None => sink.write_u8(0)?,
            }
        }
        None => sink.write_u8(0)?,
    }
    match demand.batch {
        Some(batch) => {
            sink.write_u8(1)?;
            sink.write_u64(batch.compatibility.0)?;
            sink.write_u128(batch.work.raw())?;
        }
        None => sink.write_u8(0)?,
    }
    Ok(())
}

fn encode_option_u16(
    sink: &mut dyn CanonicalSignatureSink,
    value: Option<u16>,
) -> Result<(), EngineV2Error> {
    match value {
        Some(value) => {
            sink.write_u8(1)?;
            sink.write_u16(value)
        }
        None => sink.write_u8(0),
    }
}

fn encode_option_u32(
    sink: &mut dyn CanonicalSignatureSink,
    value: Option<u32>,
) -> Result<(), EngineV2Error> {
    match value {
        Some(value) => {
            sink.write_u8(1)?;
            sink.write_u32(value)
        }
        None => sink.write_u8(0),
    }
}

fn encode_option_u64(
    sink: &mut dyn CanonicalSignatureSink,
    value: Option<u64>,
) -> Result<(), EngineV2Error> {
    match value {
        Some(value) => {
            sink.write_u8(1)?;
            sink.write_u64(value)
        }
        None => sink.write_u8(0),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BehaviorGuardStatus {
    Current,
    Stale,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ResourceDependency {
    resource: ResourceId,
    revision: u64,
    semantic_signature: Arc<[u8]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ResourceDependencySet {
    dependencies: Arc<[ResourceDependency]>,
    resources: Arc<[ResourceId]>,
    normalized_signature: Arc<[u8]>,
}

impl ResourceDependencySet {
    pub(crate) fn capture(
        catalog: &ResourceCatalog,
        resources: &[ResourceId],
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        let resources = resources.iter().copied().collect::<BTreeSet<_>>();
        let count = resources.len();
        let requested = u64::try_from(count)
            .map_err(|_| EngineV2Error::IdentityOverflow("resource behavior dependency count"))?;
        let limit = u64::from(context.limits().max_dependency_guards);
        if requested > limit {
            return Err(EngineV2Error::ConstructionLimit {
                authority: "resource behavior dependency count",
                kind: ConstructionLimitKind::Count,
                requested,
                limit,
            });
        }
        let mut dependencies = Vec::with_capacity(count);
        for resource in &resources {
            let revision = catalog.resource_revision(*resource)?;
            let semantic_signature: Arc<[u8]> =
                catalog.resource_semantic_signature(*resource)?.0.into();
            dependencies.push(ResourceDependency {
                resource: *resource,
                revision,
                semantic_signature,
            });
        }
        let dependencies = context.build_arc_slice_exact(
            count,
            dependencies,
            context.limits().max_dependency_guards,
            "resource behavior dependency count",
        )?;
        let resources = context.build_arc_slice_exact(
            count,
            resources,
            context.limits().max_dependency_guards,
            "resource behavior dependency count",
        )?;
        let normalized_signature =
            context.build_signature("resource behavior dependency signature", |sink| {
                sink.write_bytes(DEPENDENCY_SCHEMA)?;
                sink.write_u16(DEPENDENCY_SCHEMA_VERSION)?;
                sink.write_len(
                    dependencies.len(),
                    "resource behavior encoded dependency count",
                )?;
                for dependency in dependencies.iter() {
                    sink.write_u32(dependency.resource.0)?;
                    sink.write_u64(dependency.revision)?;
                    sink.write_len_prefixed(
                        dependency.semantic_signature.as_ref(),
                        "resource behavior semantic signature length",
                    )?;
                }
                Ok(())
            })?;
        Ok(Self {
            dependencies,
            resources,
            normalized_signature,
        })
    }

    pub(crate) fn resources(&self) -> &[ResourceId] {
        self.resources.as_ref()
    }

    pub(crate) fn validate(
        &self,
        catalog: &ResourceCatalog,
    ) -> Result<BehaviorGuardStatus, EngineV2Error> {
        let mut status = BehaviorGuardStatus::Current;
        for dependency in self.dependencies.iter() {
            let revision = catalog.resource_revision(dependency.resource)?;
            if revision != dependency.revision {
                status = BehaviorGuardStatus::Stale;
                continue;
            }
            let semantic_signature = catalog.resource_semantic_signature(dependency.resource)?;
            if semantic_signature.0.as_slice() != dependency.semantic_signature.as_ref() {
                return Err(EngineV2Error::CertificateValidation(format!(
                    "resource {} semantic state changed without a revision",
                    dependency.resource.0
                )));
            }
        }
        Ok(status)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct BlockedResourceBehaviorCell {
    key: ResourceBehaviorCellKey,
    rejection: AdmissionRejection,
    dependencies: ResourceDependencySet,
    demand_count: usize,
    normalized_signature: Arc<[u8]>,
}

impl BlockedResourceBehaviorCell {
    pub(crate) fn capture(
        catalog: &ResourceCatalog,
        domain: &ResourceBehaviorDomainProof,
        feasibility: &AdmissionFeasibilitySignature,
        demands: &[ResourceDemand],
        rejection: AdmissionRejection,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        let resources = demands
            .iter()
            .map(|demand| demand.resource)
            .collect::<Vec<_>>();
        if !resources.contains(&rejection.resource()) {
            return Err(EngineV2Error::CertificateConstruction(
                "blocked resource behavior rejection is outside its dependency set".to_string(),
            ));
        }
        let dependencies = ResourceDependencySet::capture(catalog, &resources, context)?;
        let key = ResourceBehaviorCellKey::new(domain, feasibility);
        let demand_count = demands.len();
        let normalized_signature =
            context.build_signature("blocked resource behavior cell signature", |sink| {
                sink.write_bytes(BLOCKED_CELL_SCHEMA)?;
                sink.write_u16(BLOCKED_CELL_SCHEMA_VERSION)?;
                sink.write_len_prefixed(
                    key.domain_signature.as_ref(),
                    "blocked resource behavior domain signature length",
                )?;
                sink.write_len_prefixed(
                    key.feasibility_signature.as_ref(),
                    "blocked resource behavior feasibility signature length",
                )?;
                encode_rejection(&rejection, sink)?;
                sink.write_len(demand_count, "blocked resource behavior demand count")?;
                sink.write_len_prefixed(
                    dependencies.normalized_signature.as_ref(),
                    "blocked resource behavior dependency signature length",
                )
            })?;
        Ok(Self {
            key,
            rejection,
            dependencies,
            demand_count,
            normalized_signature,
        })
    }

    pub(crate) const fn key(&self) -> &ResourceBehaviorCellKey {
        &self.key
    }

    #[cfg(test)]
    pub(crate) const fn rejection(&self) -> &AdmissionRejection {
        &self.rejection
    }

    #[cfg(test)]
    pub(crate) fn signature(&self) -> &[u8] {
        self.normalized_signature.as_ref()
    }

    pub(crate) fn validate(
        &self,
        catalog: &ResourceCatalog,
        demand_count: usize,
    ) -> Result<BehaviorGuardStatus, EngineV2Error> {
        if demand_count != self.demand_count {
            return Ok(BehaviorGuardStatus::Stale);
        }
        // Resource-local revisions cover every arbiter mutation. Allocation identity
        // is the only admission input outside those arbiters, and only its overflow
        // boundary can change a previously rejected plan into a fatal result.
        catalog.validate_admission_headroom(demand_count)?;
        self.dependencies.validate(catalog)
    }
}

fn encode_rejection(
    rejection: &AdmissionRejection,
    sink: &mut dyn CanonicalSignatureSink,
) -> Result<(), EngineV2Error> {
    match rejection {
        AdmissionRejection::ResourceUnavailable { resource } => {
            sink.write_u8(9)?;
            sink.write_u32(resource.0)
        }
        AdmissionRejection::CapacityUnavailable { resource } => {
            sink.write_u8(0)?;
            sink.write_u32(resource.0)
        }
        AdmissionRejection::LaneUnavailable {
            resource,
            preferred,
        } => {
            sink.write_u8(1)?;
            sink.write_u32(resource.0)?;
            encode_option_u16(sink, preferred.map(|lane| lane.0))
        }
        AdmissionRejection::PartitionUnavailable {
            resource,
            preferred,
        } => {
            sink.write_u8(2)?;
            sink.write_u32(resource.0)?;
            encode_option_u16(sink, preferred.map(|lane| lane.0))
        }
        AdmissionRejection::RouteUnavailable { resource } => {
            sink.write_u8(3)?;
            sink.write_u32(resource.0)
        }
        AdmissionRejection::OwnershipUnavailable { resource } => {
            sink.write_u8(4)?;
            sink.write_u32(resource.0)
        }
        AdmissionRejection::LockUnavailable { resource, lock } => {
            sink.write_u8(5)?;
            sink.write_u32(resource.0)?;
            sink.write_u32(lock.0)
        }
        AdmissionRejection::BufferUnavailable { resource } => {
            sink.write_u8(6)?;
            sink.write_u32(resource.0)
        }
        AdmissionRejection::BatchUnavailable { resource } => {
            sink.write_u8(7)?;
            sink.write_u32(resource.0)
        }
        AdmissionRejection::TimingUnavailable {
            resource,
            current,
            requested,
        } => {
            sink.write_u8(8)?;
            sink.write_u32(resource.0)?;
            sink.write_i128(current.raw())?;
            sink.write_i128(requested.raw())
        }
    }
}
