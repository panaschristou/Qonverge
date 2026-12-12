use crate::engine_v2::{
    BatchDemand, BatchQueueOrigin, CapacityVector, LaneId, QueueIdentity, SequenceId,
};

use super::*;

fn batch_demand(resource: ResourceId, compatibility: CohortId) -> ResourceDemand {
    ResourceDemand::new(resource, CapacityVector::ZERO).with_batch(BatchDemand::new(compatibility))
}

#[test]
fn timeout_event_groups_distinct_cohorts_in_linear_queue_visits() {
    const COHORTS: u64 = 64;
    let resource = ResourceId(30);
    let mut server = BatchServer::with_discipline(
        resource,
        usize::try_from(COHORTS + 1).unwrap(),
        DurationTick::new(10).unwrap(),
        Box::new(AdditiveBatchCost),
        BatchDiscipline::EventDrivenIndependent,
    )
    .unwrap();
    for id in 1..=COHORTS {
        let demand = batch_demand(resource, CohortId(id));
        let admission = server
            .plan_admission(AllocationId(id), InstanceId(id), &demand, Tick::ZERO)
            .unwrap();
        admission.transition.apply(&mut server).unwrap();
    }

    reset_batch_grouping_record_visits();
    assert!(server.timeout_event().unwrap().is_some());

    assert!(
        batch_grouping_record_visits() <= usize::try_from(COHORTS * 2).unwrap(),
        "timeout grouping revisited {} records for {COHORTS} queued cohorts",
        batch_grouping_record_visits()
    );
}

fn same_cohort_max_size_one_server(members: u64) -> BatchServer {
    let resource = ResourceId(30);
    let mut server = BatchServer::with_discipline(
        resource,
        1,
        DurationTick::new(10).unwrap(),
        Box::new(AdditiveBatchCost),
        BatchDiscipline::Independent,
    )
    .unwrap();
    let demand = batch_demand(resource, CohortId(7));
    for id in 1..=members {
        let admission = server
            .plan_admission(AllocationId(id), InstanceId(id), &demand, Tick::ZERO)
            .unwrap();
        admission.transition.apply(&mut server).unwrap();
    }
    server
}

#[test]
fn max_size_one_fixed_point_visits_each_queued_member_linearly() {
    const MEMBERS: u64 = 256;
    let server = same_cohort_max_size_one_server(MEMBERS);

    reset_batch_grouping_record_visits();
    let plan = server.plan_advance_to(Tick::ZERO).unwrap();
    let visits = batch_grouping_record_visits();

    assert_eq!(plan.formed_batches.len(), usize::try_from(MEMBERS).unwrap());
    assert!(
        visits <= usize::try_from(MEMBERS * 2).unwrap(),
        "max-size-one fixed point revisited {visits} records for {MEMBERS} queued members"
    );
}

#[test]
fn max_size_one_formations_retain_each_eligible_member_once() {
    const MEMBERS: u64 = 256;
    let server = same_cohort_max_size_one_server(MEMBERS);

    let plan = server.plan_advance_to(Tick::ZERO).unwrap();
    let retained_members = plan
        .formed_batches
        .iter()
        .map(|formation| formation.eligible_member_views.len())
        .sum::<usize>();

    assert_eq!(retained_members, usize::try_from(MEMBERS).unwrap());
}

#[test]
fn event_driven_max_size_one_retains_only_selected_prefix_with_aggregate_evidence() {
    const MEMBERS: u64 = 256;
    let resource = ResourceId(30);
    let mut server = BatchServer::with_discipline(
        resource,
        1,
        DurationTick::new(10).unwrap(),
        Box::new(AdditiveBatchCost),
        BatchDiscipline::EventDrivenIndependent,
    )
    .unwrap();
    let demand = batch_demand(resource, CohortId(7));
    for id in 1..=MEMBERS {
        let admission = server
            .plan_admission(AllocationId(id), InstanceId(id), &demand, Tick::ZERO)
            .unwrap();
        admission.transition.apply(&mut server).unwrap();
    }
    let timeout = server.timeout_event().unwrap().unwrap();

    let plan = server.plan_timeout_formation(timeout, Tick::ZERO).unwrap();
    let formation = plan.formation.unwrap();

    assert_eq!(formation.member_views.len(), 1);
    assert_eq!(formation.eligible_member_views.len(), 1);
    assert_eq!(
        formation.evidence,
        BatchFormationEvidence::Capacity {
            eligible_count: MEMBERS,
            max_size: 1,
        }
    );
}

#[test]
fn small_selected_prefix_does_not_rescan_large_unrelated_tail_for_positions() {
    const UNRELATED: u64 = 512;
    let resource = ResourceId(30);
    let mut server = BatchServer::with_discipline(
        resource,
        2,
        DurationTick::new(10).unwrap(),
        Box::new(AdditiveBatchCost),
        BatchDiscipline::Independent,
    )
    .unwrap();
    for id in 1..=2 {
        let admission = server
            .plan_admission(
                AllocationId(id),
                InstanceId(id),
                &batch_demand(resource, CohortId(7)),
                Tick::ZERO,
            )
            .unwrap();
        admission.transition.apply(&mut server).unwrap();
    }
    for offset in 0..UNRELATED {
        let id = offset + 3;
        let admission = server
            .plan_admission(
                AllocationId(id),
                InstanceId(id),
                &batch_demand(resource, CohortId(100 + offset)),
                Tick::ZERO,
            )
            .unwrap();
        admission.transition.apply(&mut server).unwrap();
    }

    reset_batch_grouping_record_visits();
    reset_batch_position_recovery_visits();
    let plan = server.plan_advance_to(Tick::ZERO).unwrap();

    assert_eq!(plan.formed_batches.len(), 1);
    assert_eq!(
        plan.formed_batches[0].allocations,
        vec![AllocationId(1), AllocationId(2)]
    );
    assert!(
        batch_position_recovery_visits() <= 2,
        "position recovery visited {} queue members for a two-member selected prefix",
        batch_position_recovery_visits()
    );
    assert!(
        batch_grouping_record_visits() <= 2,
        "selected-prefix grouping visited {} queue members for a two-member batch",
        batch_grouping_record_visits()
    );
}

pub(super) fn direct_receipt_fixture() -> (
    BatchServer,
    BatchFormation,
    ActiveBatchReceipt,
    Vec<BatchMemberView>,
    BatchTransition,
) {
    let resource = ResourceId(30);
    let compatibility = CohortId(7);
    let mut server = BatchServer::with_discipline(
        resource,
        2,
        DurationTick::new(10).unwrap(),
        Box::new(AdditiveBatchCost),
        BatchDiscipline::Independent,
    )
    .unwrap();
    let demand = batch_demand(resource, compatibility);
    for id in 1..=2 {
        let admission = server
            .plan_admission(AllocationId(id), InstanceId(id), &demand, Tick::ZERO)
            .unwrap();
        admission.transition.apply(&mut server).unwrap();
    }
    let plan = server.plan_advance_to(Tick::ZERO).unwrap();
    let formation = plan.formed_batches[0].clone();
    let leader = formation.members[0];
    let duration = DurationTick::new(10).unwrap();
    let completion_at = formation.formed_at.checked_add(duration).unwrap();
    let completion_events = formation
        .members
        .iter()
        .enumerate()
        .map(|(offset, member)| {
            ScheduledEvent::new(
                completion_at,
                SequenceId(10 + u64::try_from(offset).unwrap()),
                EventPayload::Complete(*member),
            )
        })
        .collect::<Vec<_>>();
    let receipt = ActiveBatchReceipt {
        resource,
        batch: formation.id,
        formed_at: formation.formed_at,
        evidence: formation.evidence,
        compatibility,
        leader,
        members: formation.member_views.clone(),
        cost_function_version: 0,
        cost_function_signature: Vec::new(),
        formed_work: formation.cost,
        controller: ResourceId(9),
        physical_allocation: Allocation {
            id: AllocationId(100),
            resource: ResourceId(9),
            instance: leader,
            capacity: CapacityVector::new(1, 0, 0, 0, 0),
            lane: Some(LaneId(0)),
            lock: None,
            affinity: None,
            started_at: formation.formed_at,
        },
        descriptor: BatchTraceDescriptor {
            source: "batch".to_string(),
            stage_signature: "batch:DQC_BATCH".to_string(),
            resource_label: "controller".to_string(),
            queue: QueueIdentity::batch(
                BatchQueueOrigin {
                    resource,
                    batch: formation.id,
                    leader,
                    compatibility,
                },
                formation.formed_at,
                SequenceId(1),
            ),
            started_at: formation.formed_at,
            duration,
            capacity_units: 1,
            queue_area_ticks: 0,
        },
        completion_events,
    };
    let eligible = formation.eligible_member_views.clone();
    (server, formation, receipt, eligible, plan.transition)
}

#[test]
fn direct_receipt_binding_rejects_forged_formation_metadata_without_mutation() {
    type Mutation = fn(&mut BatchFormation);
    let mutations: [Mutation; 7] = [
        |formation| formation.resource = ResourceId(999),
        |formation| formation.id = WindowId(formation.id.0 + 1),
        |formation| formation.formed_at = Tick::new(1).unwrap(),
        |formation| formation.discipline = BatchDiscipline::EventDrivenIndependent,
        |formation| formation.cost = WorkAmount::new(formation.cost.raw() + 1),
        |formation| formation.eligible_member_views.reverse(),
        |formation| {
            let BatchFormationEvidence::Capacity {
                eligible_count,
                max_size,
            } = formation.evidence
            else {
                panic!("expected capacity formation");
            };
            formation.evidence = BatchFormationEvidence::Capacity {
                eligible_count,
                max_size: max_size + 1,
            };
        },
    ];

    for mutate in mutations {
        let (server, mut formation, receipt, eligible, _) = direct_receipt_fixture();
        mutate(&mut formation);
        let before = server.normalized_signature();

        assert!(server
            .plan_formation_receipt_attachment(&formation, receipt, eligible)
            .is_err());
        assert_eq!(server.normalized_signature(), before);
    }
}

#[test]
fn direct_receipt_binding_rejects_coherent_nonexistent_eligible_suffix() {
    let (server, mut formation, mut receipt, _, _) = direct_receipt_fixture();
    let forged_suffix = BatchMemberView {
        allocation: AllocationId(999),
        instance: InstanceId(999),
        compatibility: formation.compatibility,
        enqueued_at: formation.formed_at,
        work: WorkAmount::new(1),
    };
    formation.eligible_member_views.push(forged_suffix);
    let BatchFormationEvidence::Capacity { max_size, .. } = formation.evidence else {
        panic!("expected capacity formation");
    };
    formation.evidence = BatchFormationEvidence::Capacity {
        eligible_count: u64::try_from(formation.eligible_member_views.len()).unwrap(),
        max_size,
    };
    receipt.evidence = formation.evidence;
    let eligible = formation.eligible_member_views.clone();

    assert!(server
        .plan_formation_receipt_attachment(&formation, receipt, eligible)
        .is_err());
}

#[test]
fn direct_receipt_binding_rejects_stale_server_frontier_without_mutation() {
    let (mut server, formation, receipt, eligible, transition) = direct_receipt_fixture();
    transition.apply(&mut server).unwrap();
    let before = server.normalized_signature();

    assert!(server
        .plan_formation_receipt_attachment(&formation, receipt, eligible)
        .is_err());
    assert_eq!(server.normalized_signature(), before);
}

#[test]
fn retained_eligibility_aggregate_is_part_of_the_exact_signature() {
    let (mut server, formation, receipt, eligible, mut transition) = direct_receipt_fixture();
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
    server.validate_active_receipts().unwrap();
    let before = server.normalized_signature();

    server
        .formation_witnesses
        .get_mut(&formation.id)
        .unwrap()
        .eligibility_authority
        .eligible_count += 1;

    assert_ne!(server.normalized_signature(), before);
    assert!(server.validate_active_receipts().is_err());
}

#[test]
fn direct_batch_plans_expose_only_changed_members_and_queue_positions() {
    let resource = ResourceId(30);
    let mut server = BatchServer::with_discipline(
        resource,
        2,
        DurationTick::new(10).unwrap(),
        Box::new(AdditiveBatchCost),
        BatchDiscipline::Independent,
    )
    .unwrap();
    let demand = batch_demand(resource, CohortId(7));

    let first_plan = server
        .plan_admission(AllocationId(1), InstanceId(1), &demand, Tick::ZERO)
        .unwrap();
    assert_eq!(first_plan.transition.queue.len(), 1);
    assert_eq!(first_plan.transition.queue[0].before_position, None);
    assert_eq!(first_plan.transition.queue[0].after_position, Some(0));
    assert_eq!(first_plan.transition.records.len(), 1);
    first_plan.transition.apply(&mut server).unwrap();

    let second_plan = server
        .plan_admission(AllocationId(2), InstanceId(2), &demand, Tick::ZERO)
        .unwrap();
    second_plan.transition.apply(&mut server).unwrap();
    let formation_plan = server.plan_advance_to(Tick::ZERO).unwrap();

    assert_eq!(formation_plan.formed_batches.len(), 1);
    assert_eq!(
        formation_plan.formed_batches[0].allocations,
        vec![first_plan.allocation.id, AllocationId(2)]
    );
    assert_eq!(formation_plan.transition.queue.len(), 2);
    assert_eq!(formation_plan.transition.records.len(), 2);
    assert!(formation_plan.transition.records.iter().all(|edit| edit
        .before
        .as_ref()
        .unwrap()
        .status
        == BatchMemberStatus::Queued
        && edit.after.as_ref().unwrap().status == BatchMemberStatus::Ready));
}

#[test]
fn drain_before_refill_activates_one_compatibility_group_until_it_drains() {
    let resource = ResourceId(20);
    let mut server = BatchServer::with_discipline(
        resource,
        usize::MAX,
        DurationTick::ZERO,
        Box::new(LinearBatchCost::new(WorkAmount::ZERO, WorkAmount::ZERO, 1)),
        BatchDiscipline::DrainBeforeRefill {
            device: ResourceId(9),
        },
    )
    .unwrap();
    server
        .admit(
            AllocationId(1),
            InstanceId(1),
            &batch_demand(resource, CohortId(7)),
            Tick::ZERO,
        )
        .unwrap();
    server
        .admit(
            AllocationId(2),
            InstanceId(2),
            &batch_demand(resource, CohortId(8)),
            Tick::ZERO,
        )
        .unwrap();

    let first = server.advance_to(Tick::ZERO).unwrap();
    assert_eq!(first.formed_batches.len(), 1);
    assert_eq!(first.formed_batches[0].compatibility, CohortId(7));
    assert_eq!(
        server.status(AllocationId(1)).unwrap(),
        BatchMemberStatus::Ready
    );
    assert_eq!(
        server.status(AllocationId(2)).unwrap(),
        BatchMemberStatus::Queued
    );
    assert_eq!(server.next_internal_boundary(Tick::ZERO), None);
    server.validate_canonical_state().unwrap();

    server.complete(AllocationId(1), Tick::ZERO).unwrap();
    assert_eq!(server.next_internal_boundary(Tick::ZERO), Some(Tick::ZERO));
    let second = server.advance_to(Tick::ZERO).unwrap();
    assert_eq!(second.formed_batches.len(), 1);
    assert_eq!(second.formed_batches[0].compatibility, CohortId(8));
    assert_eq!(
        server.status(AllocationId(2)).unwrap(),
        BatchMemberStatus::Ready
    );
    server.validate_canonical_state().unwrap();
}

#[test]
fn independent_batch_discipline_still_forms_every_due_group() {
    let resource = ResourceId(21);
    let mut server = BatchServer::with_discipline(
        resource,
        usize::MAX,
        DurationTick::ZERO,
        Box::new(LinearBatchCost::new(WorkAmount::ZERO, WorkAmount::ZERO, 1)),
        BatchDiscipline::Independent,
    )
    .unwrap();
    for (id, compatibility) in [(1, CohortId(7)), (2, CohortId(8))] {
        server
            .admit(
                AllocationId(id),
                InstanceId(id),
                &batch_demand(resource, compatibility),
                Tick::ZERO,
            )
            .unwrap();
    }

    let formed = server.advance_to(Tick::ZERO).unwrap();
    assert_eq!(formed.formed_batches.len(), 2);
    assert_eq!(
        formed
            .formed_batches
            .iter()
            .map(|formation| formation.compatibility)
            .collect::<Vec<_>>(),
        vec![CohortId(7), CohortId(8)]
    );
}

#[test]
fn event_driven_timeout_plan_keeps_issued_timeout_as_formation_authority() {
    let resource = ResourceId(31);
    let mut server = BatchServer::with_discipline(
        resource,
        4,
        DurationTick::new(10).unwrap(),
        Box::new(AdditiveBatchCost),
        BatchDiscipline::EventDrivenIndependent,
    )
    .unwrap();
    let demand = batch_demand(resource, CohortId(7));

    let admission = server
        .plan_admission(AllocationId(1), InstanceId(1), &demand, Tick::ZERO)
        .unwrap();
    assert_eq!(admission.transition.issued_timeouts.len(), 1);
    let timeout = admission.transition.issued_timeouts[0].timeout;
    assert!(!admission.transition.issued_timeouts[0].before);
    assert!(admission.transition.issued_timeouts[0].after);
    admission.transition.apply(&mut server).unwrap();

    let advance = server.plan_advance_to(Tick::new(10).unwrap()).unwrap();
    assert!(advance.formed_batches.is_empty());
    advance.transition.apply(&mut server).unwrap();

    let timeout_plan = server
        .plan_timeout_formation(timeout, Tick::new(10).unwrap())
        .unwrap();
    let formation = timeout_plan.formation.as_ref().unwrap();
    assert_eq!(formation.evidence, BatchFormationEvidence::Timeout(timeout));
    assert_eq!(timeout_plan.transition.records.len(), 1);
    assert!(timeout_plan.transition.issued_timeouts.is_empty());
    timeout_plan.transition.apply(&mut server).unwrap();
    assert!(server.issued_timeout(timeout));
}

#[test]
fn active_receipt_survives_partial_member_completion_and_closes_on_last_member() {
    let resource = ResourceId(20);
    let compatibility = CohortId(9);
    let mut server = BatchServer::with_discipline(
        resource,
        4,
        DurationTick::new(10).unwrap(),
        Box::new(LinearBatchCost::new(
            WorkAmount::new(10),
            WorkAmount::ZERO,
            1,
        )),
        BatchDiscipline::EventDrivenIndependent,
    )
    .unwrap();
    let demand = ResourceDemand::new(resource, CapacityVector::ZERO)
        .with_batch(BatchDemand::new(compatibility));
    server
        .admit(AllocationId(1), InstanceId(1), &demand, Tick::ZERO)
        .unwrap();
    server
        .admit(AllocationId(2), InstanceId(2), &demand, Tick::ZERO)
        .unwrap();
    server.advance_to(Tick::new(10).unwrap()).unwrap();
    let timeout = server.timeout_event().unwrap().unwrap();
    let formation = server
        .form_due_once(timeout, Tick::new(10).unwrap())
        .unwrap()
        .unwrap();
    let descriptor = BatchTraceDescriptor {
        source: "batch".to_string(),
        stage_signature: "batch:DQC_BATCH".to_string(),
        resource_label: "controller".to_string(),
        queue: QueueIdentity::batch(
            BatchQueueOrigin {
                resource,
                batch: formation.id,
                leader: InstanceId(1),
                compatibility,
            },
            Tick::new(10).unwrap(),
            SequenceId(1),
        ),
        started_at: Tick::new(10).unwrap(),
        duration: DurationTick::new(10).unwrap(),
        capacity_units: 1,
        queue_area_ticks: 0,
    };
    let completion_events = vec![
        ScheduledEvent::new(
            Tick::new(20).unwrap(),
            SequenceId(2),
            EventPayload::Complete(InstanceId(1)),
        ),
        ScheduledEvent::new(
            Tick::new(20).unwrap(),
            SequenceId(3),
            EventPayload::Complete(InstanceId(2)),
        ),
    ];
    let receipt = ActiveBatchReceipt {
        resource,
        batch: formation.id,
        formed_at: formation.formed_at,
        evidence: formation.evidence,
        compatibility,
        leader: InstanceId(1),
        members: formation.member_views.clone(),
        cost_function_version: server.cost.version(),
        cost_function_signature: server.cost.normalized_signature(),
        formed_work: formation.cost,
        controller: ResourceId(9),
        physical_allocation: Allocation {
            id: AllocationId(3),
            resource: ResourceId(9),
            instance: InstanceId(1),
            capacity: CapacityVector::new(1, 0, 0, 0, 0),
            lane: Some(LaneId(0)),
            lock: None,
            affinity: None,
            started_at: Tick::new(10).unwrap(),
        },
        descriptor,
        completion_events: completion_events.clone(),
    };
    let witness = BatchFormationWitness {
        resource,
        batch: formation.id,
        formed_at: formation.formed_at,
        compatibility,
        evidence: formation.evidence,
        max_size: 4,
        timeout: DurationTick::new(10).unwrap(),
        eligible_members: formation.eligible_member_views,
        eligibility_authority: formation.eligibility_authority,
        selected_count: 2,
        cost_function_version: server.cost.version(),
        cost_function_signature: server.cost.normalized_signature(),
        formed_work: formation.cost,
        completion_events,
    };
    server.attach_receipt(receipt, witness).unwrap();
    server.advance_to(Tick::new(20).unwrap()).unwrap();
    let first_completion = server
        .plan_completion(AllocationId(1), Tick::new(20).unwrap())
        .unwrap();
    assert_eq!(first_completion.transition.records.len(), 1);
    assert!(first_completion.transition.active_receipts.is_empty());
    first_completion.transition.apply(&mut server).unwrap();
    assert_eq!(server.active_receipts.len(), 1);
    assert_eq!(server.formation_witnesses.len(), 1);
    server.validate_active_receipts().unwrap();
    let final_completion = server
        .plan_completion(AllocationId(2), Tick::new(20).unwrap())
        .unwrap();
    assert_eq!(final_completion.transition.active_receipts.len(), 1);
    assert_eq!(final_completion.transition.formation_witnesses.len(), 1);
    assert_eq!(final_completion.transition.completion_anchors.len(), 1);
    assert!(final_completion
        .transition
        .active_receipts
        .iter()
        .all(|edit| edit.before.is_some() && edit.after.is_none()));
    final_completion.transition.apply(&mut server).unwrap();
    assert!(server.active_receipts.is_empty());
    assert!(server.formation_witnesses.is_empty());
}
