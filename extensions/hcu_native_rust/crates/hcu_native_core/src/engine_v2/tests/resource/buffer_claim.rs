use crate::engine_v2::{AllocationId, InstanceId, LaneId, ResourceId, Tick, TokenId};

use super::{
    BufferOverflowPolicy, CapacityVector, ResourceBundleOperation, ResourceCatalog, ResourceDemand,
};

fn admit_token(
    catalog: &mut ResourceCatalog,
    buffer: ResourceId,
    producer: u64,
    token: u64,
) -> super::Allocation {
    catalog
        .admit_atomic(
            InstanceId(producer),
            &[ResourceDemand::new(buffer, CapacityVector::ZERO).with_token(TokenId(token))],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0)
}

#[test]
fn overlap_claim_releases_an_exhausted_fifo_prefix_from_distinct_producers() {
    let buffer = ResourceId(1);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_buffer(buffer, 4, BufferOverflowPolicy::Backpressure)
        .unwrap();
    let produced = (0..4)
        .map(|token| admit_token(&mut catalog, buffer, token + 10, token))
        .collect::<Vec<_>>();
    let before = catalog.normalized_signature();

    let claim = catalog
        .plan_buffer_claim(
            buffer,
            &[TokenId(0), TokenId(1), TokenId(2), TokenId(3)],
            &[TokenId(0), TokenId(1)],
            Tick::ZERO,
        )
        .unwrap();
    assert_eq!(claim.allocations(), &produced[..2]);

    catalog.apply_bundle_operation(&claim).unwrap();
    assert_eq!(
        catalog.buffer_tokens(buffer).unwrap(),
        vec![TokenId(2), TokenId(3)]
    );
    catalog.revert_bundle_operation(&claim).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn overlap_claim_rejects_wrong_context_or_nonprefix_release_without_mutation() {
    let buffer = ResourceId(2);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_buffer(buffer, 4, BufferOverflowPolicy::Backpressure)
        .unwrap();
    for token in 0..4 {
        admit_token(&mut catalog, buffer, token + 20, token);
    }
    let before = catalog.normalized_signature();

    assert!(catalog
        .plan_buffer_claim(buffer, &[TokenId(0), TokenId(2)], &[TokenId(0)], Tick::ZERO,)
        .is_err());
    assert!(catalog
        .plan_buffer_claim(
            buffer,
            &[TokenId(0), TokenId(1), TokenId(2)],
            &[TokenId(1)],
            Tick::ZERO,
        )
        .is_err());
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn aggregate_claim_restores_capacity_for_the_next_producer() {
    let buffer = ResourceId(3);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_buffer(buffer, 4, BufferOverflowPolicy::Backpressure)
        .unwrap();
    for token in 0..4 {
        admit_token(&mut catalog, buffer, token + 30, token);
    }

    let claim = catalog
        .plan_buffer_claim(
            buffer,
            &[TokenId(0), TokenId(1), TokenId(2), TokenId(3)],
            &[TokenId(0), TokenId(1)],
            Tick::ZERO,
        )
        .unwrap();
    catalog.apply_bundle_operation(&claim).unwrap();

    let refill = admit_token(&mut catalog, buffer, 99, 4);
    assert_eq!(refill.id, AllocationId(4));
    assert_eq!(
        catalog.buffer_tokens(buffer).unwrap(),
        vec![TokenId(2), TokenId(3), TokenId(4)]
    );
}

#[test]
fn buffer_claim_and_decoder_admission_form_one_reversible_resource_chain() {
    let buffer = ResourceId(4);
    let decoder = ResourceId(5);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_buffer(buffer, 4, BufferOverflowPolicy::Backpressure)
        .unwrap();
    catalog.insert_replicated(decoder, 2).unwrap();
    for token in 0..4 {
        admit_token(&mut catalog, buffer, token + 40, token);
    }
    let before = catalog.normalized_signature();

    let claim = catalog
        .plan_buffer_claim(
            buffer,
            &[TokenId(0), TokenId(1), TokenId(2), TokenId(3)],
            &[TokenId(0), TokenId(1)],
            Tick::ZERO,
        )
        .unwrap();
    let decode = catalog
        .plan_admit_atomic(
            InstanceId(100),
            &[ResourceDemand::new(decoder, CapacityVector::ZERO)],
            Tick::ZERO,
        )
        .unwrap();
    ResourceBundleOperation::preflight_chain([&claim, &decode]).unwrap();
    catalog
        .preflight_bundle_operation_chain(&[&claim, &decode], false, true)
        .unwrap();
    catalog
        .commit_prepared_bundle_operation_chain(&[claim.clone(), decode.clone()])
        .unwrap();

    assert_eq!(
        catalog.buffer_tokens(buffer).unwrap(),
        vec![TokenId(2), TokenId(3)]
    );
    assert_eq!(
        catalog
            .allocation_record(decode.allocations()[0].id)
            .unwrap()
            .lane,
        Some(LaneId(0))
    );
    catalog.revert_bundle_operation(&decode).unwrap();
    catalog.revert_bundle_operation(&claim).unwrap();
    assert_eq!(catalog.normalized_signature(), before);
}

#[test]
fn stale_buffer_claim_is_rejected_atomically() {
    let buffer = ResourceId(6);
    let mut catalog = ResourceCatalog::new();
    catalog
        .insert_buffer(buffer, 3, BufferOverflowPolicy::Backpressure)
        .unwrap();
    let first = admit_token(&mut catalog, buffer, 60, 0);
    admit_token(&mut catalog, buffer, 61, 1);
    admit_token(&mut catalog, buffer, 62, 2);
    let claim = catalog
        .plan_buffer_claim(buffer, &[TokenId(0), TokenId(1)], &[TokenId(0)], Tick::ZERO)
        .unwrap();

    catalog.complete(first.id, Tick::ZERO).unwrap();
    let stale_endpoint = catalog.normalized_signature();
    assert!(catalog.apply_bundle_operation(&claim).is_err());
    assert_eq!(catalog.normalized_signature(), stale_endpoint);
}
