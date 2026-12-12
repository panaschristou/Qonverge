use std::sync::Arc;

use super::resource_behavior::{
    AdmissionFeasibilitySignature, BehaviorGuardStatus, BlockedResourceBehaviorCell,
    ResourceBehaviorDomainInput, ResourceBehaviorDomainProof, ResourceDependencySet,
};
use super::{
    AdmissionRejection, CapacityVector, ConstructionContext, EngineV2Error, InstanceId, JobId,
    LaneId, LockId, LogicalOpId, MaterializationLimits, ResourceCatalog, ResourceDemand,
    ResourceId, ServiceDemand, StructuralFamilyKey, TemplateId, TokenId, WorkAmount,
};

fn context() -> (MaterializationLimits, ConstructionContext<'static>) {
    let limits = Box::leak(Box::new(MaterializationLimits::default()));
    let context = ConstructionContext::new(limits).unwrap();
    (limits.clone(), context)
}

fn domain_input() -> ResourceBehaviorDomainInput {
    ResourceBehaviorDomainInput {
        family: StructuralFamilyKey::new_for_test(JobId(3), TemplateId(5), 7, InstanceId(11)),
        descriptor_signature: Arc::from(&b"descriptor"[..]),
        behavior_band_signature: Arc::from(&b"behavior"[..]),
        binding_formula_signature: Arc::from(&b"binding"[..]),
        recurrence_progress_signature: Arc::from(&b"progress"[..]),
        start: 13,
        len: 17,
    }
}

#[test]
fn behavior_domain_is_canonical_and_binds_every_semantic_component() {
    let (_limits, context) = context();
    let input = domain_input();
    let baseline = ResourceBehaviorDomainProof::seal(input.clone(), &context).unwrap();

    assert_eq!(baseline.start(), 13);
    assert_eq!(baseline.len(), 17);
    assert!(baseline.contains(13));
    assert!(baseline.contains(29));
    assert!(!baseline.contains(30));

    let mut variants = Vec::new();
    let mut descriptor = input.clone();
    descriptor.descriptor_signature = Arc::from(&b"other-descriptor"[..]);
    variants.push(descriptor);
    let mut behavior = input.clone();
    behavior.behavior_band_signature = Arc::from(&b"other-behavior"[..]);
    variants.push(behavior);
    let mut binding = input.clone();
    binding.binding_formula_signature = Arc::from(&b"other-binding"[..]);
    variants.push(binding);
    let mut progress = input.clone();
    progress.recurrence_progress_signature = Arc::from(&b"other-progress"[..]);
    variants.push(progress);
    let mut start = input.clone();
    start.start += 1;
    variants.push(start);
    let mut len = input;
    len.len -= 1;
    variants.push(len);

    for changed in variants {
        let changed = ResourceBehaviorDomainProof::seal(changed, &context).unwrap();
        assert_ne!(changed.signature(), baseline.signature());
    }
}

#[test]
fn behavior_domain_rejects_empty_authority_and_endpoint_overflow() {
    let (_limits, context) = context();
    let mut empty = domain_input();
    empty.binding_formula_signature = Arc::from(&b""[..]);
    assert!(matches!(
        ResourceBehaviorDomainProof::seal(empty, &context),
        Err(EngineV2Error::CertificateConstruction(message))
            if message == "resource behavior domain has empty authority"
    ));

    let mut overflow = domain_input();
    overflow.start = u64::MAX - 3;
    overflow.len = 5;
    assert!(matches!(
        ResourceBehaviorDomainProof::seal(overflow, &context),
        Err(EngineV2Error::IdentityOverflow(
            "resource behavior domain endpoint"
        ))
    ));
}

fn identity(instance: u64) -> LogicalOpId {
    LogicalOpId::new(JobId(19), TemplateId(23), 29, 31, 37, instance)
}

fn service_demand(instance: u64) -> ResourceDemand {
    ResourceDemand::new(ResourceId(2), CapacityVector::new(1, 3, 5, 7, 11))
        .with_preferred_lane(LaneId(13))
        .with_affinity(identity(instance))
        .with_service(
            ServiceDemand::new(identity(instance), WorkAmount::new(17))
                .with_priority(-19)
                .with_weight(23)
                .unwrap(),
        )
        .with_lock(LockId(29))
        .with_token(TokenId(31))
}

#[test]
fn blocked_feasibility_normalizes_generated_identity_but_not_admission_semantics() {
    let (_limits, context) = context();
    let first = AdmissionFeasibilitySignature::capture(&[service_demand(41)], &context).unwrap();
    let second = AdmissionFeasibilitySignature::capture(&[service_demand(43)], &context).unwrap();
    assert_eq!(first, second);

    let mut changed = service_demand(43);
    changed.capacity.memory_bytes += 1;
    assert_ne!(
        first,
        AdmissionFeasibilitySignature::capture(&[changed], &context).unwrap()
    );

    let mut changed = service_demand(43);
    changed.token = Some(TokenId(47));
    assert_ne!(
        first,
        AdmissionFeasibilitySignature::capture(&[changed], &context).unwrap()
    );
}

#[test]
fn dependency_set_ignores_unrelated_resources_and_invalidates_touched_resources() {
    let (_limits, context) = context();
    let dependent = ResourceId(2);
    let unrelated = ResourceId(3);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(dependent, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    catalog
        .insert_capacity(unrelated, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let dependencies = ResourceDependencySet::capture(&catalog, &[dependent], &context).unwrap();

    let unrelated_start = catalog
        .plan_admit_atomic(
            InstanceId(101),
            &[ResourceDemand::new(
                unrelated,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            super::Tick::ZERO,
        )
        .unwrap();
    catalog.apply_bundle_operation(&unrelated_start).unwrap();
    assert_eq!(
        dependencies.validate(&catalog).unwrap(),
        BehaviorGuardStatus::Current
    );

    let dependent_start = catalog
        .plan_admit_atomic(
            InstanceId(103),
            &[ResourceDemand::new(
                dependent,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            super::Tick::ZERO,
        )
        .unwrap();
    catalog.apply_bundle_operation(&dependent_start).unwrap();
    assert_eq!(
        dependencies.validate(&catalog).unwrap(),
        BehaviorGuardStatus::Stale
    );
}

#[test]
fn dependency_set_detects_semantic_change_without_revision() {
    let (_limits, context) = context();
    let resource = ResourceId(7);
    let mut original = ResourceCatalog::new();
    original
        .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();
    let dependencies = ResourceDependencySet::capture(&original, &[resource], &context).unwrap();

    let mut corrupted = ResourceCatalog::new();
    corrupted
        .insert_capacity(resource, CapacityVector::new(2, 0, 0, 0, 0))
        .unwrap();
    assert!(matches!(
        dependencies.validate(&corrupted),
        Err(EngineV2Error::CertificateValidation(message))
            if message == "resource 7 semantic state changed without a revision"
    ));
}

#[test]
fn dependency_capture_is_sorted_unique_and_bounded_atomically() {
    let limits = MaterializationLimits {
        max_dependency_guards: 1,
        ..MaterializationLimits::default()
    };
    let context = ConstructionContext::new(&limits).unwrap();
    let mut catalog = ResourceCatalog::new();
    for resource in [ResourceId(2), ResourceId(3)] {
        catalog
            .insert_capacity(resource, CapacityVector::new(1, 0, 0, 0, 0))
            .unwrap();
    }

    let duplicate =
        ResourceDependencySet::capture(&catalog, &[ResourceId(2), ResourceId(2)], &context)
            .unwrap();
    assert_eq!(duplicate.resources(), &[ResourceId(2)]);

    assert!(matches!(
        ResourceDependencySet::capture(&catalog, &[ResourceId(3), ResourceId(2)], &context,),
        Err(EngineV2Error::ConstructionLimit {
            requested: 2,
            limit: 1,
            ..
        })
    ));
}

#[test]
fn feasibility_signature_preserves_bundle_order_independence() {
    let (_limits, context) = context();
    let first = ResourceDemand::new(ResourceId(2), CapacityVector::ZERO);
    let second = ResourceDemand::new(ResourceId(3), CapacityVector::ZERO);
    let forward =
        AdmissionFeasibilitySignature::capture(&[first.clone(), second.clone()], &context).unwrap();
    let reverse = AdmissionFeasibilitySignature::capture(&[second, first], &context).unwrap();
    assert_eq!(forward, reverse);
}

#[test]
fn blocked_cell_binds_rejection_and_only_invalidates_on_touched_resources() {
    let (_limits, context) = context();
    let dependent = ResourceId(2);
    let unrelated = ResourceId(3);
    let demand = ResourceDemand::new(dependent, CapacityVector::new(1, 0, 0, 0, 0));
    let domain = ResourceBehaviorDomainProof::seal(domain_input(), &context).unwrap();
    let feasibility =
        AdmissionFeasibilitySignature::capture(std::slice::from_ref(&demand), &context).unwrap();
    let rejection = AdmissionRejection::CapacityUnavailable {
        resource: dependent,
    };
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(dependent, CapacityVector::ZERO)
        .unwrap();
    catalog
        .insert_capacity(unrelated, CapacityVector::new(1, 0, 0, 0, 0))
        .unwrap();

    let cell = BlockedResourceBehaviorCell::capture(
        &catalog,
        &domain,
        &feasibility,
        std::slice::from_ref(&demand),
        rejection.clone(),
        &context,
    )
    .unwrap();
    assert_eq!(cell.rejection(), &rejection);
    assert!(!cell.signature().is_empty());
    assert_eq!(
        cell.validate(&catalog, 1).unwrap(),
        BehaviorGuardStatus::Current
    );

    let unrelated_start = catalog
        .plan_admit_atomic(
            InstanceId(101),
            &[ResourceDemand::new(
                unrelated,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            super::Tick::ZERO,
        )
        .unwrap();
    catalog.apply_bundle_operation(&unrelated_start).unwrap();
    assert_eq!(
        cell.validate(&catalog, 1).unwrap(),
        BehaviorGuardStatus::Current
    );

    catalog.bump_resource_revision_for_test(dependent).unwrap();
    assert_eq!(
        cell.validate(&catalog, 1).unwrap(),
        BehaviorGuardStatus::Stale
    );
}

#[test]
fn blocked_cell_rejects_a_rejection_outside_its_exact_dependency_set() {
    let (_limits, context) = context();
    let demand = ResourceDemand::new(ResourceId(2), CapacityVector::ZERO);
    let domain = ResourceBehaviorDomainProof::seal(domain_input(), &context).unwrap();
    let feasibility =
        AdmissionFeasibilitySignature::capture(std::slice::from_ref(&demand), &context).unwrap();
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_capacity(ResourceId(2), CapacityVector::ZERO)
        .unwrap();

    assert!(matches!(
        BlockedResourceBehaviorCell::capture(
            &catalog,
            &domain,
            &feasibility,
            &[demand],
            AdmissionRejection::CapacityUnavailable {
                resource: ResourceId(3),
            },
            &context,
        ),
        Err(EngineV2Error::CertificateConstruction(message))
            if message == "blocked resource behavior rejection is outside its dependency set"
    ));
}
