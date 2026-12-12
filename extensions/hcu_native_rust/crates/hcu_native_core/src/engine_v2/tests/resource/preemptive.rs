use super::*;
use crate::engine_v2::{
    AllocationId, Arbiter, CapacityVector, InstanceId, JobId, LogicalOpId, ResourceDemand,
    ResourceId, ServiceDemand, TemplateId, Tick, WorkAmount, WorkRate,
};

fn identity(instance: u64) -> LogicalOpId {
    LogicalOpId::new(JobId(1), TemplateId(2), 0, 0, 0, instance)
}

fn demand(instance: u64, work: u128, priority: i32) -> ResourceDemand {
    ResourceDemand::new(ResourceId(1), CapacityVector::ZERO).with_service(
        ServiceDemand::new(identity(instance), WorkAmount(work)).with_priority(priority),
    )
}

fn admit(
    server: &mut PreemptiveServer,
    allocation: u64,
    instance: u64,
    work: u128,
    priority: i32,
    now: Tick,
) -> Allocation {
    server
        .admit(
            AllocationId(allocation),
            InstanceId(instance),
            &demand(instance, work, priority),
            now,
        )
        .unwrap()
}

#[test]
fn preemption_accounts_completed_work_and_preserves_resume_identity() {
    let mut server = PreemptiveServer::new(ResourceId(1), WorkRate::per_tick(1).unwrap());
    let low = admit(&mut server, 1, 1, 100, 1, Tick::ZERO);
    server.advance_to(Tick::new(25).unwrap()).unwrap();
    let delta = server
        .preempt_and_admit(
            low.id,
            AllocationId(2),
            InstanceId(2),
            &demand(2, 10, 10),
            Tick::new(25).unwrap(),
        )
        .unwrap();

    assert_eq!(delta.preempted, vec![low.id]);
    assert_eq!(server.remaining(low.id).unwrap(), WorkAmount(75));
    assert_eq!(server.remaining_exact(low.id).unwrap(), (75, 1));
    assert_eq!(server.running(), Some(delta.started[0].id));
    assert_eq!(server.service_identity(low.id).unwrap(), identity(1));
}

#[test]
fn resource_executes_policy_selected_preemption_without_reranking_priority() {
    let mut server = PreemptiveServer::new(ResourceId(1), WorkRate::per_tick(1).unwrap());
    let running = admit(&mut server, 1, 1, 100, 10, Tick::ZERO);

    let replacement = server
        .preempt_and_admit(
            running.id,
            AllocationId(2),
            InstanceId(2),
            &demand(2, 10, 1),
            Tick::ZERO,
        )
        .unwrap();

    assert_eq!(replacement.preempted, vec![running.id]);
    assert_eq!(server.running(), Some(replacement.started[0].id));
    assert_eq!(
        server.service_status(running.id).unwrap(),
        ServiceStatus::Paused
    );
}

#[test]
fn completed_high_priority_work_allows_exact_resume() {
    let mut server = PreemptiveServer::new(ResourceId(1), WorkRate::per_tick(1).unwrap());
    let low = admit(&mut server, 1, 1, 100, 1, Tick::ZERO);
    server.advance_to(Tick::new(25).unwrap()).unwrap();
    let high = server
        .preempt_and_admit(
            low.id,
            AllocationId(2),
            InstanceId(2),
            &demand(2, 10, 10),
            Tick::new(25).unwrap(),
        )
        .unwrap()
        .started
        .remove(0);
    assert_eq!(
        server.advance_to(Tick::new(35).unwrap()).unwrap().completed,
        vec![high.id]
    );
    server.complete(high.id, Tick::new(35).unwrap()).unwrap();
    let resume = server
        .resume_preempted(low.id, Tick::new(35).unwrap())
        .unwrap();
    assert_eq!(resume.resumed, low.id);
    server.advance_to(Tick::new(110).unwrap()).unwrap();

    assert_eq!(server.remaining(low.id).unwrap(), WorkAmount::ZERO);
    assert_eq!(
        server.service_status(low.id).unwrap(),
        ServiceStatus::Completed
    );
}

#[test]
fn malformed_server_rate_is_rejected_without_mutation() {
    let mut server = PreemptiveServer::new(
        ResourceId(1),
        WorkRate {
            numerator: 1,
            denominator: 0,
        },
    );
    let before = server.normalized_signature();

    assert!(matches!(
        server.admit(
            AllocationId(1),
            InstanceId(1),
            &demand(1, 10, 1),
            Tick::ZERO,
        ),
        Err(EngineV2Error::InvalidRate(_))
    ));
    assert_eq!(server.normalized_signature(), before);
    assert!(server.allocations.is_empty());
}

#[test]
fn failed_replacement_restores_the_preempted_allocation_exactly() {
    let mut server = PreemptiveServer::new(ResourceId(1), WorkRate::per_tick(1).unwrap());
    let low = admit(&mut server, 1, 1, 100, 1, Tick::ZERO);
    let before = server.normalized_signature();

    assert!(matches!(
        server.preempt_and_admit(
            low.id,
            AllocationId(2),
            InstanceId(2),
            &demand(2, u128::MAX, 10),
            Tick::ZERO,
        ),
        Err(EngineV2Error::TickOverflow)
    ));
    assert_eq!(server.normalized_signature(), before);
    assert_eq!(server.running(), Some(low.id));
    assert_eq!(server.remaining(low.id).unwrap(), WorkAmount(100));
}

#[test]
fn resume_command_uses_the_policy_selected_paused_allocation() {
    let mut server = PreemptiveServer::new(ResourceId(1), WorkRate::per_tick(1).unwrap());
    let first = admit(&mut server, 1, 1, 100, 1, Tick::ZERO);
    let second = server
        .preempt_and_admit(
            first.id,
            AllocationId(2),
            InstanceId(2),
            &demand(2, 100, 2),
            Tick::ZERO,
        )
        .unwrap()
        .started
        .remove(0);
    let third = server
        .preempt_and_admit(
            second.id,
            AllocationId(3),
            InstanceId(3),
            &demand(3, 1, 3),
            Tick::ZERO,
        )
        .unwrap()
        .started
        .remove(0);
    server.advance_to(Tick::new(1).unwrap()).unwrap();
    server.complete(third.id, Tick::new(1).unwrap()).unwrap();

    assert_eq!(
        server
            .resume_preempted(first.id, Tick::new(1).unwrap())
            .unwrap(),
        ResumeDelta { resumed: first.id }
    );
    assert_eq!(server.running(), Some(first.id));
    assert_eq!(
        server.service_status(second.id).unwrap(),
        ServiceStatus::Paused
    );
}

#[test]
fn direct_admission_plan_round_trips_exact_endpoints() {
    let mut server = PreemptiveServer::new(ResourceId(1), WorkRate::per_tick(2).unwrap());
    let before = server.normalized_signature();
    reset_preemptive_planning_footprint();

    let plan = server
        .plan_admission(
            AllocationId(10),
            InstanceId(10),
            &demand(10, 8, 1),
            Tick::ZERO,
        )
        .unwrap();

    assert_eq!(server.normalized_signature(), before);
    assert_eq!(plan.allocation.id, AllocationId(10));
    assert_eq!(plan.transition.allocations.len(), 1);
    assert_eq!(plan.transition.allocations[0].allocation, AllocationId(10));
    assert_eq!(plan.transition.allocations[0].before, None);
    assert_eq!(
        plan.transition.allocations[0]
            .after
            .as_ref()
            .map(|allocation| allocation.id),
        Some(AllocationId(10))
    );
    assert_eq!(plan.transition.records.len(), 1);
    assert_eq!(plan.transition.records[0].instance, InstanceId(10));
    assert_eq!(plan.transition.records[0].before, None);
    assert_eq!(
        plan.transition.records[0]
            .after
            .as_ref()
            .map(|record| (record.remaining.pair(), record.status)),
        Some(((8, 1), ServiceStatus::Running))
    );
    assert!(plan.transition.pending_completions.is_empty());
    assert_eq!(plan.transition.running_before, None);
    assert_eq!(plan.transition.running_after, Some(InstanceId(10)));
    assert_eq!(
        plan.transition.next_boundary_after,
        Some(Tick::new(4).unwrap())
    );
    assert_eq!(
        preemptive_planning_footprint(),
        PreemptivePlanningFootprint {
            server_clones: 0,
            allocation_lookups: 1,
            record_lookups: 1,
            pending_completion_visits: 0,
        }
    );

    plan.transition.apply(&mut server).unwrap();
    let after = server.normalized_signature();
    assert_eq!(server.running(), Some(AllocationId(10)));
    plan.transition.revert(&mut server).unwrap();
    assert_eq!(server.normalized_signature(), before);
    plan.transition.apply(&mut server).unwrap();
    assert_eq!(server.normalized_signature(), after);
}

#[test]
fn direct_passive_advance_preserves_exact_remaining_work_on_rollback() {
    let mut server = PreemptiveServer::new(ResourceId(1), WorkRate::new(2, 3).unwrap());
    let allocation = admit(&mut server, 1, 1, 10, 1, Tick::ZERO);
    let before = server.normalized_signature();
    reset_preemptive_planning_footprint();

    let plan = server.plan_advance_to(Tick::new(4).unwrap()).unwrap();

    assert_eq!(server.normalized_signature(), before);
    assert!(plan.completed.is_empty());
    assert_eq!(plan.next_boundary, Some(Tick::new(15).unwrap()));
    assert_eq!(plan.transition.records.len(), 1);
    assert_eq!(plan.transition.records[0].instance, allocation.instance);
    assert_eq!(
        plan.transition.records[0]
            .before
            .as_ref()
            .map(|record| record.remaining.pair()),
        Some((10, 1))
    );
    assert_eq!(
        plan.transition.records[0]
            .after
            .as_ref()
            .map(|record| (record.remaining.pair(), record.status)),
        Some(((22, 3), ServiceStatus::Running))
    );
    assert_eq!(
        preemptive_planning_footprint(),
        PreemptivePlanningFootprint {
            server_clones: 0,
            allocation_lookups: 1,
            record_lookups: 1,
            pending_completion_visits: 0,
        }
    );

    plan.transition.apply(&mut server).unwrap();
    let after = server.normalized_signature();
    assert_eq!(server.remaining_exact(allocation.id).unwrap(), (22, 3));
    plan.transition.revert(&mut server).unwrap();
    assert_eq!(server.normalized_signature(), before);
    assert_eq!(server.remaining_exact(allocation.id).unwrap(), (10, 1));
    plan.transition.apply(&mut server).unwrap();
    assert_eq!(server.normalized_signature(), after);
}

#[test]
fn direct_completion_plan_removes_only_the_completed_allocation() {
    let mut server = PreemptiveServer::new(ResourceId(1), WorkRate::per_tick(1).unwrap());
    let allocation = admit(&mut server, 1, 1, 1, 1, Tick::ZERO);
    server.advance_to(Tick::new(1).unwrap()).unwrap();
    let before = server.normalized_signature();
    reset_preemptive_planning_footprint();

    let plan = server
        .plan_completion(allocation.id, Tick::new(1).unwrap())
        .unwrap();

    assert_eq!(plan.released, allocation);
    assert_eq!(plan.next_boundary, None);
    assert_eq!(plan.transition.allocations.len(), 1);
    assert_eq!(
        plan.transition.allocations[0].before,
        Some(plan.released.clone())
    );
    assert_eq!(plan.transition.allocations[0].after, None);
    assert_eq!(plan.transition.records.len(), 1);
    assert_eq!(plan.transition.records[0].instance, plan.released.instance);
    assert!(plan.transition.records[0].before.is_some());
    assert_eq!(plan.transition.records[0].after, None);
    assert!(plan.transition.pending_completions.is_empty());
    assert_eq!(
        preemptive_planning_footprint(),
        PreemptivePlanningFootprint {
            server_clones: 0,
            allocation_lookups: 1,
            record_lookups: 1,
            pending_completion_visits: 0,
        }
    );

    plan.transition.apply(&mut server).unwrap();
    let after = server.normalized_signature();
    assert!(!server.allocations.contains_key(&allocation.id));
    assert!(!server.records.contains_key(&allocation.instance));
    plan.transition.revert(&mut server).unwrap();
    assert_eq!(server.normalized_signature(), before);
    plan.transition.apply(&mut server).unwrap();
    assert_eq!(server.normalized_signature(), after);
}

#[test]
fn direct_zero_work_and_running_work_share_the_same_tick_boundary() {
    let mut server = PreemptiveServer::new(ResourceId(1), WorkRate::per_tick(1).unwrap());
    let zero = server
        .plan_admission(AllocationId(1), InstanceId(1), &demand(1, 0, 1), Tick::ZERO)
        .unwrap();
    zero.transition.apply(&mut server).unwrap();
    let running = server
        .plan_admission(
            AllocationId(2),
            InstanceId(2),
            &demand(2, 10, 1),
            Tick::ZERO,
        )
        .unwrap();
    assert_eq!(running.transition.next_boundary_after, Some(Tick::ZERO));
    running.transition.apply(&mut server).unwrap();

    let plan = server.plan_advance_to(Tick::ZERO).unwrap();

    assert_eq!(plan.completed, vec![AllocationId(1)]);
    assert_eq!(plan.next_boundary, Some(Tick::new(10).unwrap()));
    assert!(plan.transition.records.is_empty());
    assert_eq!(
        plan.transition.pending_completions,
        vec![PreemptivePendingCompletionEdit {
            allocation: AllocationId(1),
            before: true,
            after: false,
        }]
    );
    assert_eq!(plan.transition.running_before, Some(InstanceId(2)));
    assert_eq!(plan.transition.running_after, Some(InstanceId(2)));
    plan.transition.apply(&mut server).unwrap();
    assert_eq!(server.running(), Some(AllocationId(2)));
    assert_eq!(
        server.next_internal_boundary(),
        Some(Tick::new(10).unwrap())
    );
}

#[test]
fn direct_preemption_plan_preserves_victim_identity_and_exact_work() {
    let mut server = PreemptiveServer::new(ResourceId(1), WorkRate::new(1, 2).unwrap());
    let victim = admit(&mut server, 1, 1, 5, 1, Tick::ZERO);
    server.advance_to(Tick::new(1).unwrap()).unwrap();
    let before = server.normalized_signature();
    reset_preemptive_planning_footprint();

    let plan = server
        .plan_preempt_and_admit(
            victim.id,
            AllocationId(2),
            InstanceId(2),
            &demand(2, 2, 10),
            Tick::new(1).unwrap(),
        )
        .unwrap();

    assert_eq!(server.normalized_signature(), before);
    assert_eq!(plan.preempted, victim.id);
    assert_eq!(plan.started.id, AllocationId(2));
    assert_eq!(plan.transition.allocations.len(), 1);
    assert_eq!(plan.transition.records.len(), 2);
    let victim_edit = plan
        .transition
        .records
        .iter()
        .find(|edit| edit.instance == victim.instance)
        .unwrap();
    assert_eq!(
        victim_edit
            .before
            .as_ref()
            .map(|record| (record.remaining.pair(), record.status)),
        Some(((9, 2), ServiceStatus::Running))
    );
    assert_eq!(
        victim_edit
            .after
            .as_ref()
            .map(|record| (record.remaining.pair(), record.status)),
        Some(((9, 2), ServiceStatus::Paused))
    );
    assert_eq!(
        preemptive_planning_footprint(),
        PreemptivePlanningFootprint {
            server_clones: 0,
            allocation_lookups: 2,
            record_lookups: 2,
            pending_completion_visits: 0,
        }
    );

    plan.transition.apply(&mut server).unwrap();
    let after = server.normalized_signature();
    assert_eq!(server.running(), Some(plan.started.id));
    assert_eq!(server.remaining_exact(victim.id).unwrap(), (9, 2));
    assert_eq!(server.service_identity(victim.id).unwrap(), identity(1));
    plan.transition.revert(&mut server).unwrap();
    assert_eq!(server.normalized_signature(), before);
    plan.transition.apply(&mut server).unwrap();
    assert_eq!(server.normalized_signature(), after);
}

#[test]
fn direct_resume_plan_touches_only_the_policy_selected_record() {
    let mut server = PreemptiveServer::new(ResourceId(1), WorkRate::per_tick(1).unwrap());
    let first = admit(&mut server, 1, 1, 100, 1, Tick::ZERO);
    let second = server
        .preempt_and_admit(
            first.id,
            AllocationId(2),
            InstanceId(2),
            &demand(2, 100, 2),
            Tick::ZERO,
        )
        .unwrap()
        .started
        .remove(0);
    let third = server
        .preempt_and_admit(
            second.id,
            AllocationId(3),
            InstanceId(3),
            &demand(3, 1, 3),
            Tick::ZERO,
        )
        .unwrap()
        .started
        .remove(0);
    server.advance_to(Tick::new(1).unwrap()).unwrap();
    server.complete(third.id, Tick::new(1).unwrap()).unwrap();
    let before = server.normalized_signature();
    reset_preemptive_planning_footprint();

    let plan = server
        .plan_resume_preempted(first.id, Tick::new(1).unwrap())
        .unwrap();

    assert_eq!(plan.resumed, first.id);
    assert_eq!(plan.transition.records.len(), 1);
    assert_eq!(plan.transition.records[0].instance, first.instance);
    assert_eq!(
        plan.transition.records[0]
            .after
            .as_ref()
            .map(|record| record.status),
        Some(ServiceStatus::Running)
    );
    assert_eq!(plan.transition.running_before, None);
    assert_eq!(plan.transition.running_after, Some(first.instance));
    assert_eq!(
        preemptive_planning_footprint(),
        PreemptivePlanningFootprint {
            server_clones: 0,
            allocation_lookups: 1,
            record_lookups: 1,
            pending_completion_visits: 0,
        }
    );

    plan.transition.apply(&mut server).unwrap();
    let after = server.normalized_signature();
    assert_eq!(server.running(), Some(first.id));
    assert_eq!(
        server.service_status(second.id).unwrap(),
        ServiceStatus::Paused
    );
    plan.transition.revert(&mut server).unwrap();
    assert_eq!(server.normalized_signature(), before);
    plan.transition.apply(&mut server).unwrap();
    assert_eq!(server.normalized_signature(), after);
}

#[test]
fn direct_plan_stale_guard_is_atomic() {
    let mut server = PreemptiveServer::new(ResourceId(1), WorkRate::per_tick(1).unwrap());
    let allocation = admit(&mut server, 1, 1, 10, 1, Tick::ZERO);
    let plan = server.plan_advance_to(Tick::new(1).unwrap()).unwrap();
    server
        .records
        .get_mut(&allocation.instance)
        .unwrap()
        .remaining = ExactWork::from_amount(WorkAmount(9));
    let diverged = server.normalized_signature();

    assert!(matches!(
        plan.transition.apply(&mut server),
        Err(EngineV2Error::KernelInvariant {
            phase: "preemptive-plan",
            ..
        })
    ));
    assert_eq!(server.normalized_signature(), diverged);
}

#[test]
fn direct_advance_footprint_is_independent_of_historical_records() {
    let mut server = PreemptiveServer::new(ResourceId(1), WorkRate::per_tick(1).unwrap());
    for id in 1..=64 {
        let zero = admit(&mut server, id, id, 0, 1, Tick::ZERO);
        assert_eq!(
            server.advance_to(Tick::ZERO).unwrap().completed,
            vec![zero.id]
        );
    }
    let mut running = admit(&mut server, 100, 100, 100, 1, Tick::ZERO);
    for id in 101..=164 {
        running = server
            .preempt_and_admit(
                running.id,
                AllocationId(id),
                InstanceId(id),
                &demand(id, 100, id as i32),
                Tick::ZERO,
            )
            .unwrap()
            .started
            .remove(0);
    }
    reset_preemptive_planning_footprint();

    let plan = server.plan_advance_to(Tick::new(1).unwrap()).unwrap();

    assert_eq!(plan.transition.records.len(), 1);
    assert_eq!(plan.transition.records[0].instance, running.instance);
    assert!(plan.transition.allocations.is_empty());
    assert!(plan.transition.pending_completions.is_empty());
    assert_eq!(
        preemptive_planning_footprint(),
        PreemptivePlanningFootprint {
            server_clones: 0,
            allocation_lookups: 1,
            record_lookups: 1,
            pending_completion_visits: 0,
        }
    );
}
