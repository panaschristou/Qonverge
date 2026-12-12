use super::*;
use crate::engine_v2::resource::arbiter::{ResourceArbiter, ResourceAvailability};
use crate::engine_v2::resource::operation::{ResourceEffect, ResourceEntry};

#[test]
fn partial_active_batch_cancellation_preserves_unaffected_receipt_authority() {
    let (mut server, formation, receipt, eligible, mut transition) =
        super::super::receipt_tests::direct_receipt_fixture();
    let attachment = server
        .plan_formation_receipt_attachment(&formation, receipt, eligible)
        .unwrap()
        .transition;
    transition
        .active_receipts
        .extend(attachment.active_receipts);
    transition
        .formation_witnesses
        .extend(attachment.formation_witnesses);
    transition
        .completion_anchors
        .extend(attachment.completion_anchors);
    transition.apply(&mut server).unwrap();
    let receipt_before = server.active_receipts.clone();
    let witness_before = server.formation_witnesses.clone();
    let anchor_before = server.completion_anchors.clone();

    let first = formation.member_views[0].allocation;
    let second = formation.member_views[1].allocation;
    let first_plan = server.plan_cancellation(first, Tick::ZERO).unwrap();
    assert!(first_plan.transition.active_receipts.is_empty());
    first_plan.transition.apply(&mut server).unwrap();
    assert_eq!(server.active_receipts, receipt_before);
    assert_eq!(server.formation_witnesses, witness_before);
    assert_eq!(server.completion_anchors, anchor_before);
    assert!(server.records.get(&first).is_none());
    assert!(server.records.get(&second).is_some());
    server.validate_active_receipts().unwrap();

    let final_plan = server.plan_cancellation(second, Tick::ZERO).unwrap();
    assert_eq!(final_plan.transition.active_receipts.len(), 1);
    assert_eq!(final_plan.transition.formation_witnesses.len(), 1);
    assert_eq!(final_plan.transition.completion_anchors.len(), 1);
    final_plan.transition.apply(&mut server).unwrap();
    assert!(server.active_receipts.is_empty());
    assert!(server.active_member_batches.is_empty());
    assert!(server.formation_witnesses.is_empty());
    assert!(server.completion_anchors.is_empty());
    server.validate_active_receipts().unwrap();
}

#[test]
fn partial_active_batch_cancellation_journal_reverts_byte_identically() {
    let (mut server, formation, receipt, eligible, mut transition) =
        super::super::receipt_tests::direct_receipt_fixture();
    let attachment = server
        .plan_formation_receipt_attachment(&formation, receipt, eligible)
        .unwrap()
        .transition;
    transition
        .active_receipts
        .extend(attachment.active_receipts);
    transition
        .formation_witnesses
        .extend(attachment.formation_witnesses);
    transition
        .completion_anchors
        .extend(attachment.completion_anchors);
    transition.apply(&mut server).unwrap();
    let allocation = server
        .records
        .get(&formation.member_views[0].allocation)
        .unwrap()
        .allocation
        .clone();
    let mut entry = ResourceEntry {
        revision: 7,
        availability: ResourceAvailability::Available,
        arbiter: ResourceArbiter::Batch(server),
    };
    let before = entry.clone();
    let (effect, _) = ResourceEffect::prepare_cancellation(
        formation.resource,
        entry.revision,
        &entry.arbiter,
        &allocation,
        Tick::ZERO,
    )
    .unwrap();

    effect.preflight(&entry, false).unwrap();
    effect.commit(&mut entry);
    let ResourceArbiter::Batch(batch) = &entry.arbiter else {
        panic!("cancellation fixture changed resource kind");
    };
    assert_eq!(batch.now, Tick::ZERO);
    batch.validate_canonical_state().unwrap();
    effect.preflight(&entry, true).unwrap();
    effect.revert(&mut entry);

    assert_eq!(entry, before);
    let ResourceArbiter::Batch(batch) = &entry.arbiter else {
        panic!("cancellation fixture changed resource kind");
    };
    assert_eq!(batch.now, Tick::ZERO);
    batch.validate_canonical_state().unwrap();
}
