use super::*;
use crate::engine_v2::JobId;

fn runtime(status: InstanceStatus, remaining_work: WorkAmount) -> RuntimeInstance {
    RuntimeInstance {
        id: InstanceId(8),
        identity: LogicalOpId::new(JobId(-2), TemplateId(3), 4, 5, 6, 8),
        template: TemplateId(3),
        status,
        remaining_work,
    }
}

#[test]
fn terminal_predicate_covers_every_exact_terminal_status() {
    for status in [
        InstanceStatus::Ready,
        InstanceStatus::Queued,
        InstanceStatus::Running,
        InstanceStatus::Blocked,
    ] {
        assert!(!status.is_terminal(), "{status:?}");
    }
    for status in [
        InstanceStatus::Completed,
        InstanceStatus::Cancelled,
        InstanceStatus::Failed,
    ] {
        assert!(status.is_terminal(), "{status:?}");
    }
}

#[test]
fn every_live_status_can_cancel_or_fail_without_rewriting_work() {
    for source in [
        InstanceStatus::Ready,
        InstanceStatus::Queued,
        InstanceStatus::Blocked,
        InstanceStatus::Running,
    ] {
        for terminal in [InstanceStatus::Cancelled, InstanceStatus::Failed] {
            let before = runtime(source, WorkAmount::new(7));
            let after = runtime(terminal, WorkAmount::new(7));
            assert!(
                after.is_canonical_transition_from(&before),
                "{source:?} -> {terminal:?}"
            );
        }
    }
    let running = runtime(InstanceStatus::Running, WorkAmount::new(7));
    assert!(
        runtime(InstanceStatus::Completed, WorkAmount::ZERO).is_canonical_transition_from(&running)
    );
    assert!(!runtime(InstanceStatus::Completed, WorkAmount::new(7))
        .is_canonical_transition_from(&running));
}

#[test]
fn terminalization_rejects_work_rewrites_and_every_terminal_successor() {
    let ready = runtime(InstanceStatus::Ready, WorkAmount::new(7));
    let cancelled = runtime(InstanceStatus::Cancelled, WorkAmount::new(7));
    let failed = runtime(InstanceStatus::Failed, WorkAmount::new(7));
    assert!(!runtime(InstanceStatus::Cancelled, WorkAmount::new(6))
        .is_canonical_transition_from(&ready));
    for before in [&cancelled, &failed] {
        for status in [
            InstanceStatus::Ready,
            InstanceStatus::Queued,
            InstanceStatus::Blocked,
            InstanceStatus::Running,
            InstanceStatus::Completed,
            InstanceStatus::Cancelled,
            InstanceStatus::Failed,
        ] {
            assert!(!runtime(status, WorkAmount::new(7)).is_canonical_transition_from(before));
        }
    }
}

#[test]
fn runtime_instance_signature_encodes_identity_status_and_work() {
    let instance = RuntimeInstance {
        id: InstanceId(8),
        identity: LogicalOpId::new(JobId(-2), TemplateId(3), 4, 5, 6, 7),
        template: TemplateId(3),
        status: InstanceStatus::Running,
        remaining_work: WorkAmount::new(9),
    };
    let mut actual = Vec::new();
    instance.append_signature(&mut actual);
    let mut expected = b"INS2".to_vec();
    expected.extend_from_slice(&8_u64.to_le_bytes());
    expected.extend_from_slice(&(-2_i64).to_le_bytes());
    expected.extend_from_slice(&3_u32.to_le_bytes());
    expected.extend_from_slice(&0_u64.to_le_bytes());
    expected.extend_from_slice(&4_u64.to_le_bytes());
    expected.extend_from_slice(&5_u32.to_le_bytes());
    expected.extend_from_slice(&6_u32.to_le_bytes());
    expected.extend_from_slice(&7_u64.to_le_bytes());
    expected.extend_from_slice(&3_u32.to_le_bytes());
    expected.push(2);
    expected.extend_from_slice(&9_u128.to_le_bytes());

    assert_eq!(actual, expected);
}
