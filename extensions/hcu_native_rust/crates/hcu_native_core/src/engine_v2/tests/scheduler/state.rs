use std::{collections::BTreeMap, sync::Arc};

use crate::engine_v2::foundation::performance_instrumentation::{
    performance_footprint, reset_performance_footprint,
};
use crate::engine_v2::{
    AccountingDelta, Allocation, AllocationId, BatchCompletionAnchor, BatchCompletionDependency,
    BatchCompletionDependencyKey, BatchCompletionIssuance, BatchCompletionIssuanceMember,
    BatchFormationEvidence, BatchFormationKey, BatchFormationProvenance, BatchFormationReason,
    BatchMemberView, BatchTimeoutEvent, BatchTraceDescriptor, BoundaryReason, CapacityVector,
    CohortId, CompletedAllocation, CursorId, CursorState, DurationTick, EventFrontier,
    EventPayload, InstanceEdit, InstanceId, InstanceStatus, JobId, LaneId, LockId, LogicalOpId,
    NodeTemplate, OperationScheduling, OperationTemplate, OwnershipEdit, OwnershipKey,
    OwnershipRecord, OwnershipTemplate, QueueIdentity, ReadyEdit, ReadyEntry, ResourceDemand,
    ResourceId, RunningEdit, RunningEntry, RuntimeInstance, ScheduledEvent, SequenceId,
    SpawnTemplate, StartedAllocation, TemplateId, Tick, TraceSink, TransitionDelta, ValueChange,
    WindowId, WorkAmount,
};

use super::{
    preflight_map_edits, reset_scheduler_preflight_footprint, scheduler_preflight_footprint,
    ScalarSequenceClaims, ScalarSequenceOccupancyIndex, SchedulerState,
};

#[path = "state/invariants.rs"]
mod invariants;
#[path = "state/occupancy.rs"]
mod occupancy;
#[path = "state/sequences.rs"]
mod sequences;

fn instance(id: InstanceId) -> RuntimeInstance {
    RuntimeInstance {
        id,
        identity: LogicalOpId::new(JobId(7), TemplateId(3), 0, 0, 0, id.0),
        template: TemplateId(3),
        status: InstanceStatus::Ready,
        remaining_work: WorkAmount::new(5),
    }
}

fn queued_instance(id: InstanceId) -> RuntimeInstance {
    let mut instance = instance(id);
    instance.status = InstanceStatus::Queued;
    instance
}

fn install_instance_program_for_setup(state: &mut SchedulerState) {
    if state.program.template(TemplateId(3)).is_err() {
        state
            .program
            .insert(
                TemplateId(3),
                NodeTemplate::Operation(OperationTemplate::new(
                    "state-test-op",
                    WorkAmount::new(5),
                )),
            )
            .unwrap();
    }
    state.program.set_root(JobId(7), TemplateId(3)).unwrap();
}

#[test]
#[ignore = "release-only common map-edit preflight allocation gate"]
fn common_map_edit_preflight_borrows_rich_endpoints_without_allocation() {
    use std::hint::black_box;

    struct Edit {
        key: u64,
        before: Option<Vec<u64>>,
        after: Option<Vec<u64>>,
    }

    const ITERATIONS: usize = 10_000;
    let before = (0_u64..64).collect::<Vec<_>>();
    let mut after = before.clone();
    after[63] += 1;
    let store = BTreeMap::from([(7_u64, before.clone())]);
    let edits = [Edit {
        key: 7,
        before: Some(before),
        after: Some(after),
    }];
    let validate = || {
        preflight_map_edits(
            black_box(&store),
            black_box(&edits),
            true,
            "rich endpoint",
            |edit| edit.key,
            |edit, _| (&edit.before, &edit.after),
        )
        .unwrap();
    };
    validate();

    let allocation_before = crate::test_allocator::snapshot();
    for _ in 0..ITERATIONS {
        validate();
    }
    let allocation = crate::test_allocator::snapshot().delta_since(allocation_before);

    assert_eq!(allocation.allocation_calls, 0, "{allocation:?}");
    assert_eq!(allocation.allocated_bytes, 0, "{allocation:?}");
}

#[test]
fn map_edit_preflight_spills_and_preserves_forward_reverse_chains() {
    #[derive(Clone)]
    struct Edit {
        key: u64,
        before: Option<Vec<u64>>,
        after: Option<Vec<u64>>,
    }

    fn endpoints(edit: &Edit, forward: bool) -> (&Option<Vec<u64>>, &Option<Vec<u64>>) {
        if forward {
            (&edit.before, &edit.after)
        } else {
            (&edit.after, &edit.before)
        }
    }

    let store = (0_u64..17)
        .map(|key| (key, vec![key, 0]))
        .collect::<BTreeMap<_, _>>();
    let mut edits = (0_u64..17)
        .map(|key| Edit {
            key,
            before: Some(vec![key, 0]),
            after: (key != 0).then_some(vec![key, 1]),
        })
        .collect::<Vec<_>>();
    edits.push(Edit {
        key: 0,
        before: None,
        after: Some(vec![0, 2]),
    });

    preflight_map_edits(
        &store,
        &edits,
        true,
        "spilled endpoint",
        |edit| edit.key,
        endpoints,
    )
    .unwrap();

    let final_store = (0_u64..17)
        .map(|key| (key, vec![key, if key == 0 { 2 } else { 1 }]))
        .collect::<BTreeMap<_, _>>();
    preflight_map_edits(
        &final_store,
        &edits,
        false,
        "spilled endpoint",
        |edit| edit.key,
        endpoints,
    )
    .unwrap();

    let mut malformed = edits;
    malformed.last_mut().unwrap().before = Some(vec![0, u64::MAX]);
    assert!(preflight_map_edits(
        &store,
        &malformed,
        true,
        "spilled endpoint",
        |edit| edit.key,
        endpoints,
    )
    .is_err());
}

#[test]
fn stale_program_reachability_index_cannot_authorize_a_detached_runtime() {
    let mut state = SchedulerState::default();
    install_instance_program_for_setup(&mut state);
    state
        .program
        .insert(
            TemplateId(4),
            NodeTemplate::Operation(OperationTemplate::new(
                "replacement-root",
                WorkAmount::new(5),
            )),
        )
        .unwrap();
    state.validate_program_if_changed().unwrap();

    state.program.set_root(JobId(7), TemplateId(4)).unwrap();
    reset_performance_footprint();
    let runtime = instance(InstanceId(1));
    let error = state
        .validate_runtime_instance(runtime.id, &runtime)
        .unwrap_err();

    assert!(error
        .to_string()
        .contains("template 3 is not reachable from job 7"));
    assert_eq!(performance_footprint().program_reachability_traversals, 1);
}

#[test]
fn snapshot_fork_preserves_validated_program_reachability() {
    let mut state = SchedulerState::default();
    install_instance_program_for_setup(&mut state);
    state.validate_program_if_changed().unwrap();
    let fork = state.snapshot_fork();
    let state_cache = state.validated_program_reachability.as_ref().unwrap();
    let fork_cache = fork.validated_program_reachability.as_ref().unwrap();
    assert!(Arc::ptr_eq(&state_cache.by_job, &fork_cache.by_job));
    let runtime = instance(InstanceId(1));
    reset_performance_footprint();

    fork.validate_runtime_instance(runtime.id, &runtime)
        .unwrap();

    assert_eq!(performance_footprint().program_reachability_traversals, 0);
}

#[test]
fn invariant_audit_reuses_only_a_current_program_validation_certificate() {
    let mut state = SchedulerState::default();
    install_instance_program_for_setup(&mut state);
    state.validate_program_if_changed().unwrap();
    reset_scheduler_preflight_footprint();

    state
        .assert_invariants("current-program-certificate")
        .unwrap();

    let current = scheduler_preflight_footprint();
    assert_eq!(current.full_invariant_entries, 1);
    assert_eq!(current.program_validation_entries, 0);

    state
        .program
        .insert(
            TemplateId(4),
            NodeTemplate::Spawn(SpawnTemplate {
                child: TemplateId(u32::MAX),
                count: Some(1),
                spec: None,
            }),
        )
        .unwrap();
    reset_scheduler_preflight_footprint();

    let error = state
        .assert_invariants("stale-program-certificate")
        .unwrap_err();

    assert!(error.to_string().contains("references unknown template"));
    assert_eq!(
        scheduler_preflight_footprint().program_validation_entries,
        1
    );
}

#[test]
fn empty_structural_authority_skips_structural_projection_preflight() {
    let state = SchedulerState::default();
    reset_performance_footprint();

    state
        .preflight_structural_family_edits(&TransitionDelta::default(), true)
        .unwrap();

    assert_eq!(performance_footprint().structural_authority_projections, 0);
}

#[test]
fn kernel_resource_advance_uses_compiled_preflight() {
    let mut state = SchedulerState::default();
    let before_signature = state.normalized_signature();
    let before_resources = state.resources.normalized_signature();
    let before_accounting = state.accounting.clone();
    let before_trace = format!("{:?}", state.trace);
    let target = Tick::new(5).unwrap();
    let delta = TransitionDelta {
        boundary: BoundaryReason::ResourceInternal,
        diagnostic_boundaries: vec![BoundaryReason::ResourceInternal],
        time: Some(ValueChange::new(Tick::ZERO, target)),
        resource_operations: vec![state.resources.plan_advance_to(target).unwrap()],
        accounting: AccountingDelta {
            elapsed: DurationTick::new(5).unwrap(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };

    reset_scheduler_preflight_footprint();
    state.apply_kernel_planned_delta(&delta).unwrap();

    assert_eq!(
        scheduler_preflight_footprint().compiled_resource_advance_preflights,
        1,
        "the exact resource/time transaction must enter its compiled preflight"
    );
    assert_eq!(
        scheduler_preflight_footprint().generic_delta_preflights,
        0,
        "a sealed kernel resource/time transaction must not re-enter generic delta preflight"
    );
    assert_eq!(state.now, target);

    state.revert_known_applied_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before_signature);
    assert_eq!(state.resources.normalized_signature(), before_resources);
    assert_eq!(state.accounting, before_accounting);
    assert_eq!(format!("{:?}", state.trace), before_trace);
}

#[test]
fn kernel_resource_advance_rejects_inconsistent_accounting_before_mutation() {
    let mut state = SchedulerState::default();
    let before_signature = state.normalized_signature();
    let before_resources = state.resources.normalized_signature();
    let before_accounting = state.accounting.clone();
    let before_trace = format!("{:?}", state.trace);
    let target = Tick::new(5).unwrap();
    let delta = TransitionDelta {
        boundary: BoundaryReason::ResourceInternal,
        diagnostic_boundaries: vec![BoundaryReason::ResourceInternal],
        time: Some(ValueChange::new(Tick::ZERO, target)),
        resource_operations: vec![state.resources.plan_advance_to(target).unwrap()],
        accounting: AccountingDelta {
            elapsed: DurationTick::new(4).unwrap(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };

    let error = state.apply_kernel_planned_delta(&delta).unwrap_err();

    assert!(error
        .to_string()
        .contains("resource advance accounting diverges"));
    assert_eq!(state.normalized_signature(), before_signature);
    assert_eq!(state.resources.normalized_signature(), before_resources);
    assert_eq!(state.accounting, before_accounting);
    assert_eq!(format!("{:?}", state.trace), before_trace);
}

#[test]
fn noncanonical_resource_advance_falls_back_to_generic_preflight() {
    let mut state = SchedulerState::default();
    let target = Tick::new(5).unwrap();
    let delta = TransitionDelta {
        boundary: BoundaryReason::ResourceInternal,
        diagnostic_boundaries: vec![
            BoundaryReason::ResourceInternal,
            BoundaryReason::ResourceInternal,
        ],
        time: Some(ValueChange::new(Tick::ZERO, target)),
        resource_operations: vec![state.resources.plan_advance_to(target).unwrap()],
        accounting: AccountingDelta {
            elapsed: DurationTick::new(5).unwrap(),
            ..AccountingDelta::default()
        },
        ..TransitionDelta::default()
    };

    reset_scheduler_preflight_footprint();
    state.apply_kernel_planned_delta(&delta).unwrap();

    let footprint = scheduler_preflight_footprint();
    assert_eq!(footprint.compiled_resource_advance_preflights, 0);
    assert_eq!(footprint.generic_delta_preflights, 1);
}

fn insert_queued_for_setup(state: &mut SchedulerState, instance: RuntimeInstance) {
    install_instance_program_for_setup(state);
    let sequence = state.next_sequence;
    state.next_sequence = SequenceId(state.next_sequence.0.checked_add(1).unwrap());
    state.ready.0.insert(
        instance.id,
        ReadyEntry::new(instance.id, Tick::ZERO, sequence),
    );
    state.instances.0.insert(instance.id, instance);
    state.rebuild_executable_indexes_for_setup();
}

fn start_delta(
    runtime: &RuntimeInstance,
    operation: crate::engine_v2::ResourceBundleOperation,
) -> TransitionDelta {
    let allocations = operation.allocations().to_vec();
    let mut running = runtime.clone();
    running.status = InstanceStatus::Running;
    TransitionDelta {
        resource_operations: vec![operation],
        started: vec![StartedAllocation {
            instance: runtime.id,
            operation_index: 0,
        }],
        instances: vec![InstanceEdit {
            instance: runtime.id,
            before: Some(runtime.clone()),
            after: Some(running),
        }],
        ready: vec![ReadyEdit {
            instance: runtime.id,
            before: Some(ReadyEntry::new(runtime.id, Tick::ZERO, SequenceId(0))),
            after: None,
        }],
        running: vec![RunningEdit {
            instance: runtime.id,
            before: None,
            after: Some(RunningEntry::new(runtime.id, allocations)),
        }],
        ..TransitionDelta::default()
    }
}

fn completion_delta(
    runtime: &RuntimeInstance,
    allocations: Vec<crate::engine_v2::Allocation>,
    operation: crate::engine_v2::ResourceBundleOperation,
) -> TransitionDelta {
    let mut completed = runtime.clone();
    completed.status = InstanceStatus::Completed;
    completed.remaining_work = WorkAmount::ZERO;
    TransitionDelta {
        resource_operations: vec![operation],
        completed: vec![CompletedAllocation {
            instance: runtime.id,
            operation_index: 0,
        }],
        instances: vec![InstanceEdit {
            instance: runtime.id,
            before: Some(runtime.clone()),
            after: Some(completed),
        }],
        running: vec![RunningEdit {
            instance: runtime.id,
            before: Some(RunningEntry::new(runtime.id, allocations)),
            after: None,
        }],
        ..TransitionDelta::default()
    }
}

fn terminal_fixture(
    source: InstanceStatus,
    terminal: InstanceStatus,
) -> (SchedulerState, TransitionDelta) {
    let mut state = SchedulerState::default();
    install_instance_program_for_setup(&mut state);
    let mut runtime = instance(InstanceId(1));
    runtime.status = source;
    let mut delta = TransitionDelta::default();

    match source {
        InstanceStatus::Ready | InstanceStatus::Blocked => {
            state.instances.0.insert(runtime.id, runtime.clone());
        }
        InstanceStatus::Queued => {
            insert_queued_for_setup(&mut state, runtime.clone());
            delta.ready.push(ReadyEdit {
                instance: runtime.id,
                before: state.ready.0.get(&runtime.id).cloned(),
                after: None,
            });
        }
        InstanceStatus::Running => {
            state.instances.0.insert(runtime.id, runtime.clone());
            state
                .resources
                .insert_capacity(ResourceId(1), CapacityVector::new(1, 0, 0, 0, 0))
                .unwrap();
            let allocations = state
                .resources
                .admit_atomic(
                    runtime.id,
                    &[ResourceDemand::new(
                        ResourceId(1),
                        CapacityVector::new(1, 0, 0, 0, 0),
                    )],
                    state.now,
                )
                .unwrap();
            state.insert_running_for_setup(RunningEntry::new(runtime.id, allocations.clone()));
            let completion = ScheduledEvent::new(
                Tick::new(5).unwrap(),
                state.next_sequence,
                EventPayload::Complete(runtime.id),
            );
            state.events.push(completion.clone());
            state.next_sequence = SequenceId(state.next_sequence.0.checked_add(1).unwrap());
            let operation = state
                .resources
                .plan_cancel_atomic(runtime.id, &allocations, state.now)
                .unwrap();
            delta.resource_operations.push(operation);
            delta.consumed.push(completion);
            delta.running.push(RunningEdit {
                instance: runtime.id,
                before: Some(RunningEntry::new(runtime.id, allocations)),
                after: None,
            });
        }
        _ => unreachable!("fixture source must be live"),
    }
    state.rebuild_executable_indexes_for_setup();
    let mut after = runtime.clone();
    after.status = terminal;
    delta.instances.push(InstanceEdit {
        instance: runtime.id,
        before: Some(runtime),
        after: Some(after),
    });
    (state, delta)
}

#[test]
fn every_live_status_terminalizes_with_exact_cleanup_and_replay_identity() {
    for source in [
        InstanceStatus::Ready,
        InstanceStatus::Queued,
        InstanceStatus::Blocked,
        InstanceStatus::Running,
    ] {
        for terminal in [InstanceStatus::Cancelled, InstanceStatus::Failed] {
            let (mut state, delta) = terminal_fixture(source, terminal);
            let before = state.normalized_signature();

            state.apply_delta(&delta).unwrap();
            let runtime = &state.instances.0[&InstanceId(1)];
            assert_eq!(runtime.status, terminal, "{source:?} -> {terminal:?}");
            assert_eq!(runtime.remaining_work, WorkAmount::new(5));
            assert!(!state.ready.0.contains_key(&runtime.id));
            assert!(!state.running.0.contains_key(&runtime.id));
            assert!(!state.instance_bindings.contains_key(&runtime.id));
            assert!(state.events.completion_keys(runtime.id).is_none());
            assert_eq!(state.resources.allocation_count(), 0);
            assert!(!state
                .instance_frontiers
                .live_by_job
                .get(&JobId(7))
                .is_some_and(|instances| instances.contains(&runtime.id)));
            assert!(!state
                .instance_frontiers
                .materialized_ready_by_job
                .get(&JobId(7))
                .is_some_and(|instances| instances.contains(&runtime.id)));
            state.assert_invariants("terminal-fixture").unwrap();

            state.revert_delta(&delta).unwrap();
            assert_eq!(state.normalized_signature(), before);
            state.validate_executable_indexes().unwrap();
        }
    }
}

#[test]
fn scheduler_state_model_is_the_facade_type_and_preserves_populated_signatures() {
    let mut canonical = crate::engine_v2::scheduler::state::model::SchedulerState::default();
    insert_queued_for_setup(&mut canonical, queued_instance(InstanceId(1)));

    let mut facade: SchedulerState = canonical;
    let before = facade.normalized_signature();
    let delta = TransitionDelta {
        boundary: BoundaryReason::PolicyDecision,
        ..TransitionDelta::default()
    };

    facade.apply_delta(&delta).unwrap();
    facade.revert_delta(&delta).unwrap();

    assert_eq!(facade.normalized_signature(), before);
    facade.validate_executable_indexes().unwrap();
}

#[test]
fn malformed_and_duplicate_terminalization_is_failure_atomic() {
    let (mut state, valid) = terminal_fixture(InstanceStatus::Ready, InstanceStatus::Cancelled);
    let mut work_rewrite = valid.clone();
    work_rewrite.instances[0]
        .after
        .as_mut()
        .unwrap()
        .remaining_work = WorkAmount::new(4);
    let initial = state.normalized_signature();
    assert!(state.apply_delta(&work_rewrite).is_err());
    assert_eq!(state.normalized_signature(), initial);

    state.apply_delta(&valid).unwrap();
    for (status, work) in [
        (InstanceStatus::Ready, WorkAmount::new(5)),
        (InstanceStatus::Failed, WorkAmount::new(5)),
        (InstanceStatus::Cancelled, WorkAmount::new(5)),
    ] {
        let before = state.instances.0[&InstanceId(1)].clone();
        let mut after = before.clone();
        after.status = status;
        after.remaining_work = work;
        let malformed = TransitionDelta {
            instances: vec![InstanceEdit {
                instance: before.id,
                before: Some(before),
                after: Some(after),
            }],
            ..TransitionDelta::default()
        };
        let signature = state.normalized_signature();
        assert!(
            state.apply_delta(&malformed).is_err(),
            "{status:?} {work:?}"
        );
        assert_eq!(state.normalized_signature(), signature);
    }
}

#[test]
fn applying_and_reverting_delta_restores_complete_normalized_signature() {
    let mut state = SchedulerState::default();
    install_instance_program_for_setup(&mut state);
    let before = state.normalized_signature();
    let scheduler_choice_authority = state.scheduler_choice_frontier_authority();
    let scheduler_choice_generation = state.scheduler_choice_frontier_generation();
    let delta = TransitionDelta {
        boundary: BoundaryReason::ExternalArrival,
        sequence: Some(ValueChange::new(SequenceId(0), SequenceId(1))),
        scheduled: vec![ScheduledEvent::new(
            Tick::ZERO,
            SequenceId(0),
            EventPayload::Arrive(JobId(7)),
        )],
        instances: vec![InstanceEdit {
            instance: InstanceId(1),
            before: None,
            after: Some(instance(InstanceId(1))),
        }],
        ..TransitionDelta::default()
    };

    state.apply_delta(&delta).unwrap();
    state.validate_executable_indexes().unwrap();
    assert_eq!(
        state.instances.0.get(&InstanceId(1)),
        Some(&instance(InstanceId(1)))
    );
    assert_eq!(state.events.peek(), delta.scheduled.first());

    state.revert_delta(&delta).unwrap();
    state.validate_executable_indexes().unwrap();
    assert_eq!(state.normalized_signature(), before);
    assert!(state.scheduler_choice_frontier_matches(
        &scheduler_choice_authority,
        scheduler_choice_generation
    ));

    state.apply_delta(&delta).unwrap();
    state.validate_executable_indexes().unwrap();
    state.revert_delta(&delta).unwrap();
    state.validate_executable_indexes().unwrap();
    assert_eq!(state.normalized_signature(), before);
    assert!(state.scheduler_choice_frontier_matches(
        &scheduler_choice_authority,
        scheduler_choice_generation
    ));
}

#[test]
fn reverting_composed_delta_restores_scheduler_choice_authority_generation() {
    let mut state = SchedulerState::default();
    let before = state.normalized_signature();
    let diagnostics_before = state.diagnostics_signature();
    let authority = state.scheduler_choice_frontier_authority();
    let generation = state.scheduler_choice_frontier_generation();
    let mut composed = TransitionDelta {
        boundary: BoundaryReason::ExternalArrival,
        ..TransitionDelta::default()
    };
    let second = TransitionDelta {
        boundary: BoundaryReason::PolicyDecision,
        ..TransitionDelta::default()
    };

    state.apply_delta(&composed).unwrap();
    state.apply_delta(&second).unwrap();
    composed.merge(second).unwrap();

    assert_eq!(state.scheduler_choice_frontier_generation(), generation + 2);
    state.revert_known_applied_delta(&composed).unwrap();
    assert_eq!(state.normalized_signature(), before);
    assert_eq!(state.diagnostics_signature(), diagnostics_before);
    assert!(state.scheduler_choice_frontier_matches(&authority, generation));
}

#[test]
fn canonical_commit_funnel_updates_every_executable_index_on_replay() {
    let mut state = SchedulerState::default();
    state
        .program
        .insert(
            TemplateId(3),
            NodeTemplate::Operation(
                OperationTemplate::new("indexed-op", WorkAmount::new(5)).with_scheduling(
                    OperationScheduling {
                        demands: vec![ResourceDemand::new(
                            ResourceId(9),
                            CapacityVector::new(1, 0, 0, 0, 0),
                        )],
                        ..OperationScheduling::default()
                    },
                ),
            ),
        )
        .unwrap();
    state.program.set_root(JobId(7), TemplateId(3)).unwrap();
    let runtime = queued_instance(InstanceId(1));
    let key = OwnershipKey::new(JobId(7), ResourceId(9));
    let ownership = OwnershipRecord {
        key: key.clone(),
        owner_instance: runtime.id,
        acquire_template: TemplateId(4),
        service_templates: vec![TemplateId(5)],
        release_template: TemplateId(6),
        template: OwnershipTemplate::DqcMultiprogrammed {
            device: ResourceId(9),
            qubits: 1,
        },
        allocations: Vec::new(),
        public_lane: LaneId(0),
        service_queues: BTreeMap::new(),
    };
    let delta = TransitionDelta {
        instances: vec![InstanceEdit {
            instance: runtime.id,
            before: None,
            after: Some(runtime.clone()),
        }],
        ready: vec![ReadyEdit {
            instance: runtime.id,
            before: None,
            after: Some(ReadyEntry::new(runtime.id, Tick::ZERO, SequenceId(0))),
        }],
        ownerships: vec![OwnershipEdit {
            key,
            before: None,
            after: Some(ownership),
        }],
        ..TransitionDelta::default()
    };

    for applying in [true, false, true, false] {
        state.commit_delta(&delta, applying, false);
        state.validate_executable_indexes().unwrap();
    }
    assert!(state.instances.0.is_empty());
    assert!(state.ready.0.is_empty());
    assert!(state.ownerships.0.is_empty());
}
