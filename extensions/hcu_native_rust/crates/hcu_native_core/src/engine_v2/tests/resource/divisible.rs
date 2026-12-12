use super::*;
use crate::engine_v2::{
    AllocationId, Arbiter, CapacityVector, InstanceId, JobId, LogicalOpId, ResourceDemand,
    ResourceId, ServiceDemand, TemplateId, Tick, WorkAmount,
};

fn request(instance: u64, work: u128) -> ServiceRequest {
    ServiceRequest {
        instance: InstanceId(instance),
        identity: LogicalOpId::new(JobId(1), TemplateId(2), instance, 0, 0, instance),
        work: WorkAmount(work),
        capacity: CapacityVector::ZERO,
        priority: 0,
        weight: 1,
    }
}

fn demand_for(resource: ResourceId, request: &ServiceRequest) -> ResourceDemand {
    let service = ServiceDemand::new(request.identity.clone(), request.work)
        .with_priority(request.priority)
        .with_weight(request.weight)
        .unwrap();
    ResourceDemand::new(resource, request.capacity).with_service(service)
}

fn try_admit_request(
    server: &mut DivisibleServer,
    request: ServiceRequest,
    now: Tick,
) -> Result<AllocationId, EngineV2Error> {
    let id = AllocationId(request.instance.0);
    let service = ServiceDemand::new(request.identity, request.work)
        .with_priority(request.priority)
        .with_weight(request.weight)?;
    let demand = ResourceDemand::new(server.resource, request.capacity).with_service(service);
    server
        .admit(id, request.instance, &demand, now)
        .map(|allocation| allocation.id)
}

fn admit_request(server: &mut DivisibleServer, request: ServiceRequest, now: Tick) -> AllocationId {
    try_admit_request(server, request, now).unwrap()
}

fn fair_share_server(rate_per_second: u128) -> DivisibleServer {
    DivisibleServer::new(
        ResourceId(1),
        CapacityVector::new(100, u32::MAX, u64::MAX, u64::MAX, u32::MAX),
        ServiceModel::RateShared(Box::new(FairShareRate::new(
            WorkRate::per_second(rate_per_second).unwrap(),
        ))),
    )
}

#[derive(Clone, Debug)]
struct MalformedRate;

impl RateFunction for MalformedRate {
    fn rates(
        &self,
        _capacity: CapacityVector,
        active: &[ActiveWork],
    ) -> Result<Vec<WorkRate>, EngineV2Error> {
        Ok(vec![
            WorkRate {
                numerator: 1,
                denominator: 0,
            };
            active.len()
        ])
    }

    fn version(&self) -> u64 {
        1
    }

    fn normalized_signature(&self) -> Vec<u8> {
        self.version().to_le_bytes().to_vec()
    }

    fn clone_box(&self) -> Box<dyn RateFunction> {
        Box::new(self.clone())
    }
}

#[derive(Clone, Debug)]
struct RejectAfterProgress;

impl RateFunction for RejectAfterProgress {
    fn rates(
        &self,
        _capacity: CapacityVector,
        active: &[ActiveWork],
    ) -> Result<Vec<WorkRate>, EngineV2Error> {
        if active
            .iter()
            .any(|work| work.remaining_numerator < work.remaining_denominator * 10)
        {
            return Err(EngineV2Error::InvalidRate(
                "profile unavailable after progress".to_string(),
            ));
        }
        Ok(vec![WorkRate::per_tick(1)?; active.len()])
    }

    fn version(&self) -> u64 {
        1
    }

    fn normalized_signature(&self) -> Vec<u8> {
        self.version().to_le_bytes().to_vec()
    }

    fn clone_box(&self) -> Box<dyn RateFunction> {
        Box::new(self.clone())
    }
}

#[derive(Clone, Debug)]
struct WrongLengthRate;

impl RateFunction for WrongLengthRate {
    fn rates(
        &self,
        _capacity: CapacityVector,
        _active: &[ActiveWork],
    ) -> Result<Vec<WorkRate>, EngineV2Error> {
        Ok(Vec::new())
    }

    fn version(&self) -> u64 {
        2
    }

    fn normalized_signature(&self) -> Vec<u8> {
        self.version().to_le_bytes().to_vec()
    }

    fn clone_box(&self) -> Box<dyn RateFunction> {
        Box::new(self.clone())
    }
}

#[derive(Clone, Debug)]
struct ZeroRate;

impl RateFunction for ZeroRate {
    fn rates(
        &self,
        _capacity: CapacityVector,
        active: &[ActiveWork],
    ) -> Result<Vec<WorkRate>, EngineV2Error> {
        Ok(vec![WorkRate::ZERO; active.len()])
    }

    fn version(&self) -> u64 {
        3
    }

    fn normalized_signature(&self) -> Vec<u8> {
        self.version().to_le_bytes().to_vec()
    }

    fn clone_box(&self) -> Box<dyn RateFunction> {
        Box::new(self.clone())
    }
}

#[derive(Clone, Debug)]
struct ProfileSlowdown {
    penalty: u128,
}

impl RateFunction for ProfileSlowdown {
    fn rates(
        &self,
        _capacity: CapacityVector,
        active: &[ActiveWork],
    ) -> Result<Vec<WorkRate>, EngineV2Error> {
        let occupancy = u128::try_from(active.len())
            .map_err(|_| EngineV2Error::WorkOverflow)?
            .checked_mul(self.penalty)
            .ok_or(EngineV2Error::WorkOverflow)?;
        let rate = WorkRate::per_tick(1)?.divide_by(occupancy)?;
        Ok(vec![rate; active.len()])
    }

    fn version(&self) -> u64 {
        7
    }

    fn normalized_signature(&self) -> Vec<u8> {
        let mut signature = self.version().to_le_bytes().to_vec();
        signature.extend_from_slice(&self.penalty.to_le_bytes());
        signature
    }

    fn clone_box(&self) -> Box<dyn RateFunction> {
        Box::new(self.clone())
    }
}

#[derive(Clone, Debug)]
struct VersionedUnitRate {
    version: u64,
}

impl RateFunction for VersionedUnitRate {
    fn rates(
        &self,
        _capacity: CapacityVector,
        active: &[ActiveWork],
    ) -> Result<Vec<WorkRate>, EngineV2Error> {
        Ok(vec![WorkRate::per_tick(1)?; active.len()])
    }

    fn version(&self) -> u64 {
        self.version
    }

    fn normalized_signature(&self) -> Vec<u8> {
        b"unit-rate".to_vec()
    }

    fn clone_box(&self) -> Box<dyn RateFunction> {
        Box::new(self.clone())
    }
}

#[test]
fn fair_share_updates_remaining_work_at_arrival_boundary() {
    let mut server = fair_share_server(100);
    let a = admit_request(&mut server, request(1, 100), Tick::ZERO);
    server.advance_to(Tick::from_seconds(0.2).unwrap()).unwrap();
    let b = admit_request(
        &mut server,
        request(2, 100),
        Tick::from_seconds(0.2).unwrap(),
    );
    server.advance_to(Tick::from_seconds(1.0).unwrap()).unwrap();

    assert_eq!(server.remaining(a).unwrap(), WorkAmount(40));
    assert_eq!(server.remaining(b).unwrap(), WorkAmount(60));
}

#[test]
fn fractional_progress_is_preserved_across_rate_changes() {
    let mut server = fair_share_server(1);
    let a = admit_request(&mut server, request(1, 2), Tick::ZERO);
    server.advance_to(Tick::from_seconds(0.5).unwrap()).unwrap();
    let b = admit_request(&mut server, request(2, 2), Tick::from_seconds(0.5).unwrap());
    server.advance_to(Tick::from_seconds(1.5).unwrap()).unwrap();

    assert_eq!(server.remaining_exact(a).unwrap(), (1, 1));
    assert_eq!(server.remaining_exact(b).unwrap(), (3, 2));
}

#[test]
fn simultaneous_completions_share_one_exact_boundary() {
    let mut server = fair_share_server(200);
    let a = admit_request(&mut server, request(1, 100), Tick::ZERO);
    let b = admit_request(&mut server, request(2, 100), Tick::ZERO);

    assert_eq!(
        server.next_internal_boundary(),
        Some(Tick::from_seconds(1.0).unwrap())
    );
    let completed = server.advance_to(Tick::from_seconds(1.0).unwrap()).unwrap();

    assert_eq!(completed.completed, vec![a, b]);
    assert_eq!(server.service_status(a).unwrap(), ServiceStatus::Completed);
    assert_eq!(server.service_status(b).unwrap(), ServiceStatus::Completed);
}

#[test]
fn advancing_past_a_completion_boundary_is_rejected_without_mutation() {
    let mut server = fair_share_server(100);
    let a = admit_request(&mut server, request(1, 100), Tick::ZERO);
    let before = server.normalized_signature();

    assert!(server.advance_to(Tick::from_seconds(2.0).unwrap()).is_err());
    assert_eq!(server.normalized_signature(), before);
    assert_eq!(server.remaining(a).unwrap(), WorkAmount(100));
}

#[test]
fn reserved_capacity_runs_concurrent_work_at_independent_exact_rates() {
    let mut server = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::new(2, 0, 0, 0, 0),
        ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
    );
    let first = admit_request(
        &mut server,
        ServiceRequest {
            instance: InstanceId(1),
            identity: LogicalOpId::new(JobId(1), TemplateId(1), 0, 0, 0, 1),
            work: WorkAmount(100),
            capacity: CapacityVector::new(1, 0, 0, 0, 0),
            priority: 0,
            weight: 1,
        },
        Tick::ZERO,
    );
    let second = admit_request(
        &mut server,
        ServiceRequest {
            instance: InstanceId(2),
            identity: LogicalOpId::new(JobId(1), TemplateId(1), 0, 0, 0, 2),
            work: WorkAmount(100),
            capacity: CapacityVector::new(1, 0, 0, 0, 0),
            priority: 0,
            weight: 1,
        },
        Tick::ZERO,
    );

    server.advance_to(Tick::new(25).unwrap()).unwrap();

    assert_eq!(server.remaining(first).unwrap(), WorkAmount(75));
    assert_eq!(server.remaining(second).unwrap(), WorkAmount(75));
    assert_eq!(
        server.next_internal_boundary(),
        Some(Tick::new(100).unwrap())
    );
}

#[test]
fn rational_completion_uses_the_first_representable_tick_without_losing_progress() {
    let mut server = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::ZERO,
        ServiceModel::ReservedCapacity(WorkRate::new(2, 3).unwrap()),
    );
    let instance = admit_request(&mut server, request(1, 1), Tick::ZERO);

    assert_eq!(server.next_internal_boundary(), Some(Tick::new(2).unwrap()));
    assert!(server
        .advance_to(Tick::new(1).unwrap())
        .unwrap()
        .completed
        .is_empty());
    assert_eq!(server.remaining_exact(instance).unwrap(), (1, 3));
    assert_eq!(
        server.advance_to(Tick::new(2).unwrap()).unwrap().completed,
        vec![instance]
    );
    assert_eq!(server.remaining_exact(instance).unwrap(), (0, 1));
}

#[test]
fn malformed_rate_function_output_is_rejected_without_mutation() {
    let mut server = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::ZERO,
        ServiceModel::RateShared(Box::new(MalformedRate)),
    );
    let before = server.normalized_signature();

    assert!(matches!(
        try_admit_request(&mut server, request(1, 10), Tick::ZERO),
        Err(EngineV2Error::InvalidRate(_))
    ));
    assert_eq!(server.normalized_signature(), before);
    assert!(server.allocations.is_empty());
}

#[test]
fn wrong_length_rate_output_is_rejected_without_mutation() {
    let mut server = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::ZERO,
        ServiceModel::RateShared(Box::new(WrongLengthRate)),
    );
    let before = server.normalized_signature();

    assert!(matches!(
        try_admit_request(&mut server, request(1, 10), Tick::ZERO),
        Err(EngineV2Error::InvalidRate(_))
    ));
    assert_eq!(server.normalized_signature(), before);
}

#[test]
fn zero_rate_output_is_rejected_without_mutation() {
    let mut server = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::ZERO,
        ServiceModel::RateShared(Box::new(ZeroRate)),
    );
    let before = server.normalized_signature();

    assert!(matches!(
        try_admit_request(&mut server, request(1, 10), Tick::ZERO),
        Err(EngineV2Error::InvalidRate(_))
    ));
    assert_eq!(server.normalized_signature(), before);
}

#[test]
fn rate_recalculation_failure_rolls_back_integrated_progress() {
    let mut server = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::ZERO,
        ServiceModel::RateShared(Box::new(RejectAfterProgress)),
    );
    let instance = admit_request(&mut server, request(1, 10), Tick::ZERO);
    let before = server.normalized_signature();

    assert!(matches!(
        server.advance_to(Tick::new(1).unwrap()),
        Err(EngineV2Error::InvalidRate(_))
    ));
    assert_eq!(server.normalized_signature(), before);
    assert_eq!(server.remaining_exact(instance).unwrap(), (10, 1));
}

#[test]
fn profile_slowdown_changes_the_exact_completion_boundary_with_occupancy() {
    let mut server = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::ZERO,
        ServiceModel::RateShared(Box::new(ProfileSlowdown { penalty: 2 })),
    );
    let first = admit_request(&mut server, request(1, 1), Tick::ZERO);
    let second = admit_request(&mut server, request(2, 1), Tick::ZERO);

    assert_eq!(server.next_internal_boundary(), Some(Tick::new(4).unwrap()));
    assert_eq!(
        server.advance_to(Tick::new(4).unwrap()).unwrap().completed,
        vec![first, second]
    );
}

#[test]
fn profile_parameters_are_part_of_the_recurrence_signature() {
    let first = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::ZERO,
        ServiceModel::RateShared(Box::new(ProfileSlowdown { penalty: 2 })),
    );
    let second = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::ZERO,
        ServiceModel::RateShared(Box::new(ProfileSlowdown { penalty: 3 })),
    );

    assert_ne!(first.normalized_signature(), second.normalized_signature());
}

#[test]
fn profile_version_is_always_part_of_the_recurrence_signature() {
    let first = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::new(1, 0, 0, 0, 0),
        ServiceModel::RateShared(Box::new(VersionedUnitRate { version: 1 })),
    );
    let second = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::new(1, 0, 0, 0, 0),
        ServiceModel::RateShared(Box::new(VersionedUnitRate { version: 2 })),
    );

    assert_ne!(first.normalized_signature(), second.normalized_signature());
}

#[test]
fn direct_admission_plan_recomputes_active_rates_and_round_trips() {
    let mut server = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::ZERO,
        ServiceModel::RateShared(Box::new(FairShareRate::new(WorkRate::per_tick(2).unwrap()))),
    );
    let first = admit_request(&mut server, request(1, 4), Tick::ZERO);
    let incoming = request(2, 4);
    let demand = demand_for(server.resource, &incoming);
    let before = server.normalized_signature();
    reset_divisible_server_clones();

    let plan = server
        .plan_admission(AllocationId(2), incoming.instance, &demand, Tick::ZERO)
        .unwrap();

    assert_eq!(divisible_server_clones(), 0);
    assert_eq!(server.normalized_signature(), before);
    assert_eq!(plan.allocation.id, AllocationId(2));
    assert_eq!(plan.transition.allocations.len(), 1);
    assert!(plan.transition.pending_completions.is_empty());
    assert_eq!(plan.transition.records.len(), 2);
    assert_eq!(
        plan.transition.next_boundary_before,
        Some(Tick::new(2).unwrap())
    );
    assert_eq!(
        plan.transition.next_boundary_after,
        Some(Tick::new(4).unwrap())
    );
    let first_edit = plan
        .transition
        .records
        .iter()
        .find(|edit| edit.instance == InstanceId(1))
        .unwrap();
    assert_eq!(
        first_edit.before.as_ref().map(|record| record.rate),
        Some(WorkRate::per_tick(2).unwrap())
    );
    assert_eq!(
        first_edit.after.as_ref().map(|record| record.rate),
        Some(WorkRate::per_tick(1).unwrap())
    );
    let incoming_edit = plan
        .transition
        .records
        .iter()
        .find(|edit| edit.instance == incoming.instance)
        .unwrap();
    assert_eq!(incoming_edit.before, None);
    assert_eq!(
        incoming_edit.after.as_ref().map(|record| record.rate),
        Some(WorkRate::per_tick(1).unwrap())
    );

    plan.transition.apply(&mut server).unwrap();
    assert_eq!(server.remaining(first).unwrap(), WorkAmount(4));
    assert_eq!(server.remaining(plan.allocation.id).unwrap(), WorkAmount(4));
    plan.transition.revert(&mut server).unwrap();
    assert_eq!(server.normalized_signature(), before);
    plan.transition.apply(&mut server).unwrap();
    assert_eq!(server.next_internal_boundary(), Some(Tick::new(4).unwrap()));
}

#[test]
fn reserved_admission_plan_does_not_project_the_active_set() {
    let mut server = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::ZERO,
        ServiceModel::ReservedCapacity(WorkRate {
            numerator: 2,
            denominator: 4,
        }),
    );
    admit_request(&mut server, request(1, 1), Tick::ZERO);
    let incoming = request(2, 4);
    let demand = demand_for(server.resource, &incoming);
    reset_divisible_active_set_projections();

    let plan = server
        .plan_admission(AllocationId(2), incoming.instance, &demand, Tick::ZERO)
        .unwrap();

    assert_eq!(divisible_active_set_projections(), 0);
    assert_eq!(plan.transition.records.len(), 1);
    assert_eq!(plan.transition.records[0].instance, incoming.instance);
    assert_eq!(
        plan.transition.records[0]
            .after
            .as_ref()
            .map(|record| record.rate),
        Some(WorkRate::new(1, 2).unwrap())
    );
    assert_eq!(
        plan.transition.next_boundary_before,
        Some(Tick::new(2).unwrap())
    );
    assert_eq!(
        plan.transition.next_boundary_after,
        Some(Tick::new(2).unwrap())
    );
}

#[test]
fn zero_work_plans_publish_clear_and_release_the_pending_completion() {
    let mut server = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::ZERO,
        ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
    );
    let incoming = request(1, 0);
    let demand = demand_for(server.resource, &incoming);

    let admission = server
        .plan_admission(AllocationId(1), incoming.instance, &demand, Tick::ZERO)
        .unwrap();

    assert_eq!(admission.transition.records.len(), 1);
    assert_eq!(admission.transition.pending_completions.len(), 1);
    assert_eq!(admission.transition.next_boundary_before, None);
    assert_eq!(admission.transition.next_boundary_after, Some(Tick::ZERO));
    assert_eq!(
        admission.transition.records[0]
            .after
            .as_ref()
            .map(|record| record.status),
        Some(ServiceStatus::Completed)
    );
    admission.transition.apply(&mut server).unwrap();

    let running_request = request(2, 10);
    let running_demand = demand_for(server.resource, &running_request);
    let running = server
        .plan_admission(
            AllocationId(2),
            running_request.instance,
            &running_demand,
            Tick::ZERO,
        )
        .unwrap();
    assert_eq!(running.transition.next_boundary_after, Some(Tick::ZERO));
    running.transition.apply(&mut server).unwrap();

    let advance = server.plan_advance_to(Tick::ZERO).unwrap();
    assert_eq!(advance.completed, vec![AllocationId(1)]);
    assert_eq!(advance.next_boundary, Some(Tick::new(10).unwrap()));
    assert!(advance.transition.records.is_empty());
    assert_eq!(advance.transition.pending_completions.len(), 1);
    assert_eq!(advance.transition.next_boundary_before, Some(Tick::ZERO));
    assert_eq!(
        advance.transition.next_boundary_after,
        Some(Tick::new(10).unwrap())
    );
    advance.transition.apply(&mut server).unwrap();

    let completion = server.plan_completion(AllocationId(1), Tick::ZERO).unwrap();
    assert_eq!(completion.released, admission.allocation);
    assert_eq!(completion.transition.allocations.len(), 1);
    assert_eq!(completion.transition.records.len(), 1);
    assert!(completion.transition.pending_completions.is_empty());
    completion.transition.apply(&mut server).unwrap();
    assert_eq!(server.allocations.len(), 1);
    assert_eq!(server.records.len(), 1);
    assert!(server.allocations.contains_key(&running.allocation.id));
}

#[test]
fn advance_plan_captures_every_simultaneous_completion_boundary() {
    let mut server = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::ZERO,
        ServiceModel::RateShared(Box::new(FairShareRate::new(WorkRate::per_tick(2).unwrap()))),
    );
    let first = admit_request(&mut server, request(1, 4), Tick::ZERO);
    let second = admit_request(&mut server, request(2, 4), Tick::ZERO);
    let before = server.normalized_signature();

    let plan = server.plan_advance_to(Tick::new(4).unwrap()).unwrap();

    assert_eq!(server.normalized_signature(), before);
    assert_eq!(plan.completed, vec![first, second]);
    assert_eq!(plan.transition.records.len(), 2);
    assert!(plan.transition.records.iter().all(|edit| {
        edit.before
            .as_ref()
            .is_some_and(|record| record.status == ServiceStatus::Running)
            && edit.after.as_ref().is_some_and(|record| {
                record.status == ServiceStatus::Completed && record.remaining == ExactWork::ZERO
            })
    }));
    assert_eq!(
        plan.transition.next_boundary_before,
        Some(Tick::new(4).unwrap())
    );
    assert_eq!(plan.transition.next_boundary_after, None);

    plan.transition.apply(&mut server).unwrap();
    assert_eq!(
        server.service_status(first).unwrap(),
        ServiceStatus::Completed
    );
    assert_eq!(
        server.service_status(second).unwrap(),
        ServiceStatus::Completed
    );
}

#[test]
fn fractional_advance_plan_reverts_and_reapplies_exactly() {
    let mut server = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::ZERO,
        ServiceModel::ReservedCapacity(WorkRate::new(2, 3).unwrap()),
    );
    let allocation = admit_request(&mut server, request(1, 1), Tick::ZERO);
    let before = server.normalized_signature();
    let plan = server.plan_advance_to(Tick::new(1).unwrap()).unwrap();
    let edit = &plan.transition.records[0];

    assert_eq!(edit.before.as_ref().unwrap().remaining.pair(), (1, 1));
    assert_eq!(edit.after.as_ref().unwrap().remaining.pair(), (1, 3));
    plan.transition.apply(&mut server).unwrap();
    let after = server.normalized_signature();
    assert_eq!(server.remaining_exact(allocation).unwrap(), (1, 3));

    plan.transition.revert(&mut server).unwrap();
    assert_eq!(server.normalized_signature(), before);
    assert_eq!(server.remaining_exact(allocation).unwrap(), (1, 1));

    plan.transition.apply(&mut server).unwrap();
    assert_eq!(server.normalized_signature(), after);
    assert_eq!(server.remaining_exact(allocation).unwrap(), (1, 3));
}

#[test]
fn transition_rejects_a_stale_touched_record_without_mutation() {
    let mut server = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::ZERO,
        ServiceModel::RateShared(Box::new(FairShareRate::new(WorkRate::per_tick(2).unwrap()))),
    );
    admit_request(&mut server, request(1, 4), Tick::ZERO);
    let incoming = request(2, 4);
    let demand = demand_for(server.resource, &incoming);
    let plan = server
        .plan_admission(AllocationId(2), incoming.instance, &demand, Tick::ZERO)
        .unwrap();
    server.records.get_mut(&InstanceId(1)).unwrap().rate = WorkRate::per_tick(3).unwrap();
    let stale = server.normalized_signature();

    assert!(matches!(
        plan.transition.apply(&mut server),
        Err(EngineV2Error::KernelInvariant {
            phase: "divisible-plan",
            ..
        })
    ));
    assert_eq!(server.normalized_signature(), stale);
}

#[test]
fn advance_plan_footprint_excludes_historical_completed_records() {
    let mut server = DivisibleServer::new(
        ResourceId(1),
        CapacityVector::ZERO,
        ServiceModel::ReservedCapacity(WorkRate::per_tick(1).unwrap()),
    );
    for instance in 100..132 {
        admit_request(&mut server, request(instance, 0), Tick::ZERO);
        server.advance_to(Tick::ZERO).unwrap();
    }
    let active = admit_request(&mut server, request(1, 10), Tick::ZERO);
    assert_eq!(server.records.len(), 33);
    reset_divisible_server_clones();

    let plan = server.plan_advance_to(Tick::new(1).unwrap()).unwrap();

    assert_eq!(divisible_server_clones(), 0);
    assert!(plan.completed.is_empty());
    assert!(plan.transition.allocations.is_empty());
    assert!(plan.transition.pending_completions.is_empty());
    assert_eq!(plan.transition.records.len(), 1);
    assert_eq!(plan.transition.records[0].instance, InstanceId(1));
    assert_eq!(plan.transition.changed_endpoint_count(), 2);
    plan.transition.apply(&mut server).unwrap();
    assert_eq!(server.remaining_exact(active).unwrap(), (9, 1));
    assert_eq!(server.records.len(), 33);
}
