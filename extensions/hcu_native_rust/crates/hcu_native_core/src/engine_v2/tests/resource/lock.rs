use super::*;

#[test]
fn validation_rejects_a_mismatched_selected_lock_endpoint() {
    let resource = ResourceId(1);
    let lock = LockId(2);
    let mut arbiter = LockArbiter::new(resource);
    arbiter
        .admit(
            AllocationId(3),
            InstanceId(4),
            &ResourceDemand::new(resource, CapacityVector::ZERO).with_lock(lock),
            Tick::ZERO,
        )
        .unwrap();
    arbiter.owners.get_mut(&lock).unwrap().lock = Some(LockId(5));

    assert!(matches!(
        arbiter.validate(),
        Err(EngineV2Error::ModelValidation(_))
    ));
}
