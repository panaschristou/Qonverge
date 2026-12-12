use super::*;

fn demand(resource: ResourceId, token: TokenId) -> ResourceDemand {
    ResourceDemand::new(resource, CapacityVector::ZERO).with_token(token)
}

#[test]
fn drop_oldest_admission_plan_captures_local_endpoints() {
    let resource = ResourceId(7);
    let mut buffer = BufferArbiter::new(resource, 1, BufferOverflowPolicy::DropOldest).unwrap();
    let first = buffer
        .admit(
            AllocationId(10),
            InstanceId(1),
            &demand(resource, TokenId(100)),
            Tick::ZERO,
        )
        .unwrap();

    let plan = buffer
        .plan_admission(
            AllocationId(11),
            InstanceId(2),
            &demand(resource, TokenId(101)),
            Tick::ZERO,
        )
        .unwrap();

    assert_eq!(plan.allocation.id, AllocationId(11));
    assert_eq!(
        plan.disposition,
        BufferAdmissionDisposition::DropOldest {
            dropped: BufferDrop {
                allocation: first.id,
                token: TokenId(100),
            },
            position: 0,
        }
    );
    assert_eq!(plan.transition.now_before, Tick::ZERO);
    assert_eq!(plan.transition.now_after, Tick::ZERO);
    assert_eq!(plan.transition.next_boundary, Some(Tick::ZERO));
    assert_eq!(
        plan.transition.queue,
        vec![
            BufferQueueEdit {
                allocation: first.id,
                before_position: Some(0),
                after_position: None,
            },
            BufferQueueEdit {
                allocation: AllocationId(11),
                before_position: None,
                after_position: Some(0),
            },
        ]
    );
    assert_eq!(
        plan.transition.records,
        vec![
            BufferRecordEdit {
                allocation: first.id,
                before: Some(BufferRecord {
                    allocation: first.clone(),
                    token: TokenId(100),
                    status: BufferRecordStatus::Queued,
                }),
                after: Some(BufferRecord {
                    allocation: first.clone(),
                    token: TokenId(100),
                    status: BufferRecordStatus::DropPending,
                }),
            },
            BufferRecordEdit {
                allocation: AllocationId(11),
                before: None,
                after: Some(BufferRecord {
                    allocation: plan.allocation.clone(),
                    token: TokenId(101),
                    status: BufferRecordStatus::Queued,
                }),
            },
        ]
    );
    assert_eq!(
        plan.transition.pending_drops,
        vec![BufferPendingDropEdit {
            allocation: first.id,
            before: false,
            after: true,
        }]
    );
    assert_eq!(buffer.front(), Some((first.id, TokenId(100))));
}

#[test]
fn admission_plans_preserve_backpressure_and_drop_newest_identity() {
    let resource = ResourceId(8);
    let mut backpressure =
        BufferArbiter::new(resource, 1, BufferOverflowPolicy::Backpressure).unwrap();
    backpressure
        .admit(
            AllocationId(20),
            InstanceId(1),
            &demand(resource, TokenId(200)),
            Tick::ZERO,
        )
        .unwrap();
    assert!(matches!(
        backpressure.plan_admission(
            AllocationId(21),
            InstanceId(2),
            &demand(resource, TokenId(201)),
            Tick::ZERO,
        ),
        Err(EngineV2Error::AdmissionRejected(
            AdmissionRejection::BufferUnavailable { resource: rejected }
        )) if rejected == resource
    ));

    let mut drop_newest =
        BufferArbiter::new(resource, 1, BufferOverflowPolicy::DropNewest).unwrap();
    drop_newest
        .admit(
            AllocationId(30),
            InstanceId(1),
            &demand(resource, TokenId(300)),
            Tick::ZERO,
        )
        .unwrap();
    let before = drop_newest.normalized_signature();
    let plan = drop_newest
        .plan_admission(
            AllocationId(31),
            InstanceId(2),
            &demand(resource, TokenId(301)),
            Tick::ZERO,
        )
        .unwrap();

    assert_eq!(
        plan.disposition,
        BufferAdmissionDisposition::DropNewest {
            dropped: BufferDrop {
                allocation: AllocationId(31),
                token: TokenId(301),
            },
        }
    );
    assert!(plan.transition.queue.is_empty());
    assert_eq!(plan.transition.records.len(), 1);
    assert_eq!(
        plan.transition.records[0]
            .after
            .as_ref()
            .map(|record| record.status),
        Some(BufferRecordStatus::DropPending)
    );
    assert_eq!(
        plan.transition.pending_drops,
        vec![BufferPendingDropEdit {
            allocation: AllocationId(31),
            before: false,
            after: true,
        }]
    );
    assert_eq!(plan.transition.next_boundary, Some(Tick::ZERO));
    assert_eq!(drop_newest.normalized_signature(), before);
}

#[test]
fn completion_plans_require_fifo_and_release_drop_notified_records() {
    let resource = ResourceId(9);
    let mut fifo = BufferArbiter::new(resource, 2, BufferOverflowPolicy::Backpressure).unwrap();
    let first = fifo
        .admit(
            AllocationId(40),
            InstanceId(1),
            &demand(resource, TokenId(400)),
            Tick::ZERO,
        )
        .unwrap();
    let second = fifo
        .admit(
            AllocationId(41),
            InstanceId(2),
            &demand(resource, TokenId(401)),
            Tick::ZERO,
        )
        .unwrap();
    assert!(matches!(
        fifo.plan_completion(second.id, Tick::ZERO),
        Err(EngineV2Error::AdmissionRejected(
            AdmissionRejection::BufferUnavailable { resource: rejected }
        )) if rejected == resource
    ));
    let first_plan = fifo.plan_completion(first.id, Tick::ZERO).unwrap();
    assert_eq!(
        first_plan.disposition,
        BufferCompletionDisposition::Dequeued { position: 0 }
    );
    assert_eq!(first_plan.released, first);
    assert_eq!(first_plan.transition.queue[0].before_position, Some(0));
    assert_eq!(first_plan.transition.next_boundary, None);

    let mut dropped = BufferArbiter::new(resource, 1, BufferOverflowPolicy::DropNewest).unwrap();
    dropped
        .admit(
            AllocationId(50),
            InstanceId(1),
            &demand(resource, TokenId(500)),
            Tick::ZERO,
        )
        .unwrap();
    let notified = dropped
        .admit(
            AllocationId(51),
            InstanceId(2),
            &demand(resource, TokenId(501)),
            Tick::ZERO,
        )
        .unwrap();
    dropped.advance_to(Tick::ZERO).unwrap();
    let notified_plan = dropped.plan_completion(notified.id, Tick::ZERO).unwrap();
    assert_eq!(
        notified_plan.disposition,
        BufferCompletionDisposition::DropNotified
    );
    assert_eq!(notified_plan.released, notified);
    assert!(notified_plan.transition.queue.is_empty());
    assert!(notified_plan.transition.pending_drops.is_empty());
    assert_eq!(notified_plan.transition.records[0].after, None);
}

#[test]
fn same_tick_notification_plan_advances_pending_drop_status() {
    let resource = ResourceId(10);
    let mut buffer = BufferArbiter::new(resource, 1, BufferOverflowPolicy::DropNewest).unwrap();
    buffer
        .admit(
            AllocationId(60),
            InstanceId(1),
            &demand(resource, TokenId(600)),
            Tick::ZERO,
        )
        .unwrap();
    let dropped = buffer
        .admit(
            AllocationId(61),
            InstanceId(2),
            &demand(resource, TokenId(601)),
            Tick::ZERO,
        )
        .unwrap();
    let before = buffer.normalized_signature();
    let plan = buffer.plan_advance_to(Tick::ZERO).unwrap();

    assert_eq!(plan.completed, vec![dropped.id]);
    assert_eq!(
        plan.dropped,
        vec![BufferDrop {
            allocation: dropped.id,
            token: TokenId(601),
        }]
    );
    assert_eq!(plan.transition.now_before, Tick::ZERO);
    assert_eq!(plan.transition.now_after, Tick::ZERO);
    assert_eq!(
        plan.transition.records[0]
            .before
            .as_ref()
            .map(|record| record.status),
        Some(BufferRecordStatus::DropPending)
    );
    assert_eq!(
        plan.transition.records[0]
            .after
            .as_ref()
            .map(|record| record.status),
        Some(BufferRecordStatus::DropNotified)
    );
    assert_eq!(
        plan.transition.pending_drops,
        vec![BufferPendingDropEdit {
            allocation: dropped.id,
            before: true,
            after: false,
        }]
    );
    assert_eq!(plan.transition.next_boundary, None);
    assert_eq!(buffer.normalized_signature(), before);
}
