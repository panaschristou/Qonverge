mod backpressure;
mod contention;
mod faults;
mod fixtures;
mod streaming;

use crate::engine_v2::foundation::performance_instrumentation::{
    performance_footprint, reset_performance_footprint,
};
use crate::{
    engine_v2::qec::params::{derive_code_stats, NativeQECConfigFallback, QecJobParams},
    engine_v2::{
        BufferOverflowPolicy, CapacityVector, CompletedAllocation, DecodeWindowStatus,
        DecoderWarmState, DurationTick, InstanceEdit, InstanceId, InstanceStatus, JobId, Kernel,
        LaneId, LogicalOpId, QecBufferTokenRole, QecPhase, QecProcessEdit, QecProcessTemplate,
        QecProfile, QecStore, QecTransitionKind, QecWindowState, QecWindowStreamId,
        ResourceCatalog, ResourceDemand, ResourceId, RouteDemand, RouteEndpointId, RunningEdit,
        RunningEntry, RuntimeInstance, SchedulerState, TemplateId, Tick, TokenId, TransitionDelta,
        WindowBoundaryPolicy, WindowPolicy, WorkAmount,
    },
};

use fixtures::{calibrated_config, dqc_round_program, qec_job};

pub(super) fn runtime_observation_fixture(
) -> (crate::api::NativeConfig, Vec<crate::api::NativeJobSpec>) {
    let mut config = calibrated_config(7);
    config.runtime.scheduler.execution = "microstep".to_string();
    config.runtime.qec.neural_model_params_m = 5.0;
    config.runtime.qec.fluid_max_rho = 0.9;
    (config, vec![qec_job(41), qec_job(42)])
}

#[test]
fn calibrated_profile_adapter_matches_existing_equations_exactly() {
    let config = calibrated_config(7);
    let job = qec_job(41);
    let binding = fixtures::qec_binding();
    let profile = QecProfile::from_native(&config, &job, binding).unwrap();

    let fallback = NativeQECConfigFallback::from_native_config(&config);
    let legacy = QecJobParams::from_job(&job, &fallback);
    let (family, distance, data_qubits, checks) = derive_code_stats(13, &fallback);

    assert_eq!(
        profile.timing.decode_first,
        DurationTick::from_seconds(legacy.decode_first_s).unwrap()
    );
    assert_eq!(
        profile.timing.decode_steady,
        DurationTick::from_seconds(legacy.decode_steady_s).unwrap()
    );
    assert_eq!(
        profile.timing.syndrome_transfer,
        DurationTick::from_seconds(2.0e-6 + legacy.syndrome_bytes as f64 / 32_000_000_000.0)
            .unwrap()
    );
    assert_eq!(
        profile.timing.feedback_transfer,
        DurationTick::from_seconds(2.5e-6 + legacy.feedback_bytes as f64 / 28_000_000_000.0)
            .unwrap()
    );
    assert_eq!(profile.syndrome_bytes, legacy.syndrome_bytes as u64);
    assert_eq!(profile.feedback_bytes, legacy.feedback_bytes as u64);
    assert_eq!(profile.code.family, family);
    assert_eq!(profile.code.distance, distance as u64);
    assert_eq!(profile.code.data_qubits, data_qubits as u64);
    assert_eq!(profile.code.checks, checks as u64);
}

#[test]
fn calibrated_profile_applies_deterministic_grounding_exactly() {
    let base_config = calibrated_config(7);
    let job = qec_job(41);
    let binding = fixtures::qec_binding();
    let base = QecProfile::from_native(&base_config, &job, binding.clone()).unwrap();
    let mut grounded_config = base_config;
    grounded_config.metadata.insert(
        "grounding".to_string(),
        serde_json::json!({
            "enabled": true,
            "seed": 23,
            "link_profile_by_stage": {
                "QEC_SYNDROME_TX": "deterministic_link",
                "QEC_FEEDBACK_TX": "deterministic_link"
            },
            "link_profiles": {
                "deterministic_link": {
                    "jitter_fraction": 0.0,
                    "tail_probability": 0.0,
                    "retry_probability": 0.0,
                    "registration_overhead_s": 1.0e-6
                }
            },
            "machine_profile_by_stage": {
                "QEC_DECODE": "deterministic_machine"
            },
            "machine_profiles": {
                "deterministic_machine": {
                    "model_kind": "fixed_multiplier",
                    "duration_multiplier": 2.0,
                    "additive_delay_s": 3.0e-6
                }
            },
            "fault_profile_by_stage": {
                "QEC_CTRL_APPLY": "deterministic_fault"
            },
            "fault_profiles": {
                "deterministic_fault": {
                    "hazard_probability": 1.0,
                    "default_action": "retry",
                    "fault_delay_s": 4.0e-6
                }
            }
        }),
    );

    let grounded = QecProfile::from_native(&grounded_config, &job, binding.clone()).unwrap();
    let replay = QecProfile::from_native(&grounded_config, &job, binding).unwrap();
    let link_overhead = DurationTick::from_seconds(1.0e-6).unwrap();
    let decode_additive = DurationTick::from_seconds(3.0e-6).unwrap();
    let fault_delay = DurationTick::from_seconds(4.0e-6).unwrap();

    assert_eq!(grounded, replay);
    assert_eq!(grounded.timing.readout, base.timing.readout);
    assert_eq!(
        grounded.timing.syndrome_transfer,
        base.timing
            .syndrome_transfer
            .checked_add(link_overhead)
            .unwrap()
    );
    assert_eq!(
        grounded.timing.feedback_transfer,
        base.timing
            .feedback_transfer
            .checked_add(link_overhead)
            .unwrap()
    );
    assert_eq!(
        grounded.timing.decode_first,
        DurationTick::new(base.timing.decode_first.raw() * 2)
            .unwrap()
            .checked_add(decode_additive)
            .unwrap()
    );
    assert_eq!(
        grounded.timing.decode_steady,
        DurationTick::new(base.timing.decode_steady.raw() * 2)
            .unwrap()
            .checked_add(decode_additive)
            .unwrap()
    );
    assert_eq!(
        grounded.timing.apply,
        base.timing.apply.checked_add(fault_delay).unwrap()
    );
}

#[test]
fn qec_store_owns_reversible_counter_state_and_scheduler_signature() {
    let (program, process) = fixtures::lower_process(2);
    let qec = QecStore::from_program(&program).unwrap();
    let mut state = SchedulerState {
        program,
        qec,
        ..SchedulerState::default()
    };
    let initial_signature = state.normalized_signature();
    assert!(state.qec.state(JobId(7)).is_none());
    let identity = phase_identity(process.readout, 0, 0, 1);
    let edit = state
        .qec
        .plan_phase_completion(&state.program, &identity)
        .unwrap()
        .unwrap();

    commit_qec(&mut state.qec, &state.program, &edit);
    assert_eq!(state.qec.state(JobId(7)).unwrap().produced, 1);
    assert_eq!(state.qec.state(JobId(7)).unwrap().process, process.root);
    assert_ne!(state.normalized_signature(), initial_signature);

    revert_qec(&mut state.qec, &state.program, &edit);
    assert!(state.qec.state(JobId(7)).is_none());
    assert_eq!(state.normalized_signature(), initial_signature);
}

#[test]
fn empty_qec_edit_preflight_does_not_project_resident_state() {
    let (program, process) = fixtures::lower_process(2);
    let mut qec = QecStore::from_program(&program).unwrap();
    complete_phase(&mut qec, &program, process.readout, 0, 0, 1);

    reset_performance_footprint();

    qec.preflight_edits(&program, &[], true).unwrap();
    qec.preflight_buffer_token_edits(&program, &[], true)
        .unwrap();
    assert_eq!(
        qec.projected_buffer_allocation_count(&program, &[], true)
            .unwrap(),
        qec.buffer_allocation_count()
    );

    let footprint = performance_footprint();
    assert_eq!(footprint.qec_process_projections, 0);
    assert_eq!(footprint.qec_buffer_projections, 0);
}

#[test]
fn qec_process_edit_owns_the_exact_window_state_reversibly() {
    let (program, process) = fixtures::lower_process(2);
    let mut qec = QecStore::from_program(&program).unwrap();
    complete_phase(&mut qec, &program, process.readout, 0, 0, 1);
    let before = qec.clone();
    reset_performance_footprint();
    let transfer = qec
        .plan_phase_completion(
            &program,
            &phase_identity(process.syndrome_transfer, 0, 0, 2),
        )
        .unwrap()
        .unwrap();
    reset_performance_footprint();
    qec.preflight_edits(&program, std::slice::from_ref(&transfer), true)
        .unwrap();
    let footprint = performance_footprint();
    assert_eq!(footprint.qec_process_projections, 0);
    assert_eq!(footprint.qec_window_validations, 2);
    assert_eq!(footprint.qec_window_atomic_clones, 0);

    commit_qec(&mut qec, &program, &transfer);
    let state = qec.state(process.job).unwrap();
    assert_eq!(state.window().transferred(), 1);
    assert_eq!(state.window().active_window_count(), 1);
    let before_state = before.state(process.job).unwrap();
    assert_eq!(before_state.window().transferred(), 0);
    assert_eq!(before_state.window().active_window_count(), 0);

    revert_qec(&mut qec, &program, &transfer);
    assert_eq!(qec, before);
}

#[test]
#[ignore = "release-only QEC process snapshot allocation guard"]
fn qec_process_snapshots_share_unchanged_dynamic_history() {
    const SNAPSHOTS: usize = 1_024;

    let (program, process) = fixtures::lower_process(8);
    let mut qec = QecStore::from_program(&program).unwrap();
    complete_phase(&mut qec, &program, process.readout, 0, 0, 1);
    complete_phase(&mut qec, &program, process.syndrome_transfer, 0, 0, 2);
    let state = qec.state(process.job).unwrap();
    assert_eq!(state.window().transferred(), 1);
    assert_eq!(state.window().active_window_count(), 1);
    let before = crate::test_allocator::snapshot();

    for _ in 0..SNAPSHOTS {
        std::hint::black_box(state.clone());
    }

    let allocation = crate::test_allocator::snapshot().delta_since(before);
    assert_eq!(
        allocation.allocation_calls, 0,
        "unchanged QEC process snapshots must share dynamic history: {allocation:?}"
    );
    assert_eq!(
        allocation.allocated_bytes, 0,
        "unchanged QEC process snapshots must not copy dynamic history: {allocation:?}"
    );
}

#[test]
fn qec_store_owns_persistent_buffer_allocations_reversibly() {
    let (program, process) = fixtures::lower_process(2);
    let mut qec = QecStore::from_program(&program).unwrap();
    let buffer = ResourceId(40);
    let token = TokenId(9);
    let producer = phase_identity(process.syndrome_transfer, 0, 0, 2);
    let mut resources = ResourceCatalog::new();
    resources
        .insert_buffer(buffer, 2, BufferOverflowPolicy::Backpressure)
        .unwrap();
    let allocation = resources
        .admit_atomic(
            InstanceId(producer.instance),
            &[ResourceDemand::new(buffer, CapacityVector::ZERO).with_token(token)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);

    let edit = qec
        .plan_buffer_token_handoff(&program, &producer, token, allocation.clone())
        .unwrap();
    reset_performance_footprint();
    qec.preflight_buffer_token_edits(&program, std::slice::from_ref(&edit), true)
        .unwrap();
    assert_eq!(
        qec.projected_buffer_allocation_count(&program, std::slice::from_ref(&edit), true)
            .unwrap(),
        1
    );
    assert_eq!(performance_footprint().qec_buffer_projections, 0);
    qec.commit_buffer_token_preflighted(std::slice::from_ref(&edit), true);

    let owned = qec.buffer_token(edit.key()).unwrap();
    assert_eq!(owned.role(), QecBufferTokenRole::SyndromeRound(0));
    assert_eq!(owned.allocation(), &allocation);
    assert_eq!(qec.buffer_allocation_count(), 1);

    qec.preflight_buffer_token_edits(&program, std::slice::from_ref(&edit), false)
        .unwrap();
    qec.commit_buffer_token_preflighted(std::slice::from_ref(&edit), false);
    assert!(qec.buffer_token(edit.key()).is_none());
    assert_eq!(qec.buffer_allocation_count(), 0);
}

#[test]
fn qec_buffer_allocation_clock_rebind_uses_resource_authority_atomically() {
    let (program, process) = fixtures::lower_process(2);
    let mut qec = QecStore::from_program(&program).unwrap();
    let buffer = ResourceId(40);
    let token = TokenId(9);
    let producer = phase_identity(process.syndrome_transfer, 0, 0, 2);
    let mut resources = ResourceCatalog::new();
    resources
        .insert_buffer(buffer, 2, BufferOverflowPolicy::Backpressure)
        .unwrap();
    let allocation = resources
        .admit_atomic(
            InstanceId(producer.instance),
            &[ResourceDemand::new(buffer, CapacityVector::ZERO).with_token(token)],
            Tick::ZERO,
        )
        .unwrap()
        .remove(0);
    let edit = qec
        .plan_buffer_token_handoff(&program, &producer, token, allocation.clone())
        .unwrap();
    qec.preflight_buffer_token_edits(&program, std::slice::from_ref(&edit), true)
        .unwrap();
    qec.commit_buffer_token_preflighted(std::slice::from_ref(&edit), true);

    let before_rejected_rebind = qec.clone();
    let mut conflicting_authority = allocation.clone();
    conflicting_authority.resource = ResourceId(41);
    assert!(
        qec.synchronize_buffer_allocation_clocks(|id| {
            (id == conflicting_authority.id).then(|| conflicting_authority.clone())
        })
        .is_err(),
        "resource authority may change only the mirrored allocation clock"
    );
    assert_eq!(
        qec, before_rejected_rebind,
        "a rejected resource-authority rebind must be failure atomic"
    );

    let mut projected_authority = allocation;
    projected_authority.started_at = Tick::new(7).unwrap();
    qec.synchronize_buffer_allocation_clocks(|id| {
        (id == projected_authority.id).then(|| projected_authority.clone())
    })
    .unwrap();
    assert_eq!(
        qec.buffer_token(edit.key())
            .unwrap()
            .allocation()
            .started_at,
        Tick::new(7).unwrap()
    );
}

#[test]
fn single_buffer_edit_preflight_avoids_projection_at_arbitrary_resident_cardinality() {
    let (program, process) = fixtures::lower_process(3);
    let mut qec = QecStore::from_program(&program).unwrap();
    let buffer = ResourceId(40);
    let mut resources = ResourceCatalog::new();
    resources
        .insert_buffer(buffer, 3, BufferOverflowPolicy::Backpressure)
        .unwrap();
    let mut edits = Vec::new();

    for iteration in 0..3 {
        let producer = phase_identity(process.syndrome_transfer, iteration, 0, iteration + 10);
        let token = TokenId(iteration + 1);
        let allocation = resources
            .admit_atomic(
                InstanceId(producer.instance),
                &[ResourceDemand::new(buffer, CapacityVector::ZERO).with_token(token)],
                Tick::ZERO,
            )
            .unwrap()
            .remove(0);
        let edit = qec
            .plan_buffer_token_handoff(&program, &producer, token, allocation)
            .unwrap();
        qec.preflight_buffer_token_edits(&program, std::slice::from_ref(&edit), true)
            .unwrap();
        qec.commit_buffer_token_preflighted(std::slice::from_ref(&edit), true);
        edits.push(edit);
    }

    let final_edit = edits.last().unwrap();
    reset_performance_footprint();
    qec.preflight_buffer_token_edits(&program, std::slice::from_ref(final_edit), false)
        .unwrap();
    assert_eq!(
        qec.projected_buffer_allocation_count(&program, std::slice::from_ref(final_edit), false,)
            .unwrap(),
        2
    );
    assert_eq!(performance_footprint().qec_buffer_projections, 0);
    qec.commit_buffer_token_preflighted(std::slice::from_ref(final_edit), false);
    assert_eq!(qec.buffer_allocation_count(), 2);
}

#[test]
fn scheduler_delta_hands_buffer_allocation_from_producer_to_qec_store() {
    let (mut state, process) = fixtures::configured_state(2);
    let readout = phase_identity(process.readout, 0, 0, 1);
    let readout_edit = state
        .qec
        .plan_phase_completion(&state.program, &readout)
        .unwrap()
        .unwrap();
    commit_qec(&mut state.qec, &state.program, &readout_edit);

    let buffer = ResourceId(40);
    let token = TokenId(9);
    state
        .resources
        .insert_buffer(buffer, 2, BufferOverflowPolicy::Backpressure)
        .unwrap();
    let producer = phase_identity(process.syndrome_transfer, 0, 0, 2);
    let route = state
        .resources
        .route_resource(
            process.profile.binding.controller,
            process.profile.binding.decoder,
        )
        .unwrap();
    let allocations = state
        .resources
        .admit_atomic(
            InstanceId(producer.instance),
            &[
                ResourceDemand::new(route, CapacityVector::ZERO).with_route(
                    RouteDemand::new(
                        RouteEndpointId(process.profile.binding.controller.0),
                        RouteEndpointId(process.profile.binding.decoder.0),
                    )
                    .with_transfer(
                        process.profile.syndrome_bytes,
                        crate::engine_v2::RoutePolicy::ShortestPathLatency,
                    )
                    .with_duration_override(Some(process.profile.timing.syndrome_transfer)),
                ),
                ResourceDemand::new(buffer, CapacityVector::ZERO).with_token(token),
            ],
            Tick::ZERO,
        )
        .unwrap();
    let route_allocation = allocations
        .iter()
        .find(|allocation| allocation.resource == route)
        .unwrap()
        .clone();
    let buffer_allocation = allocations
        .iter()
        .find(|allocation| allocation.resource == buffer)
        .unwrap()
        .clone();
    let runtime = RuntimeInstance {
        id: InstanceId(producer.instance),
        identity: producer.clone(),
        template: producer.template,
        status: InstanceStatus::Running,
        remaining_work: WorkAmount::new(u128::from(process.profile.syndrome_bytes)),
    };
    state.instances.0.insert(runtime.id, runtime.clone());
    state.insert_running_for_setup(RunningEntry::new(runtime.id, allocations.clone()));
    let completion_at = state.resources.next_internal_boundary(state.now).unwrap();
    state.advance_to(completion_at).unwrap();
    state.rebuild_executable_indexes_for_setup();
    let before = state.normalized_signature();

    let completion = state
        .resources
        .plan_complete_atomic(runtime.id, &[route_allocation], state.now)
        .unwrap();
    let token_handoff = state
        .qec
        .plan_buffer_token_handoff(&state.program, &producer, token, buffer_allocation.clone())
        .unwrap();
    let process_edit = state
        .qec
        .plan_phase_completion(&state.program, &producer)
        .unwrap()
        .unwrap();
    let mut completed = runtime.clone();
    completed.status = InstanceStatus::Completed;
    completed.remaining_work = WorkAmount::ZERO;
    let delta = TransitionDelta {
        resource_operations: vec![completion],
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
        qec_processes: vec![process_edit],
        qec_buffer_tokens: vec![token_handoff],
        ..TransitionDelta::default()
    };

    state.apply_delta(&delta).unwrap();
    assert_eq!(state.running_allocation_count(), 0);
    assert_eq!(state.qec.buffer_allocation_count(), 1);
    assert_eq!(state.resources.allocation_count(), 1);
    assert_eq!(
        state
            .qec
            .buffer_token_for_allocation(buffer_allocation.id)
            .unwrap()
            .allocation(),
        &buffer_allocation
    );

    state.revert_delta(&delta).unwrap();
    assert_eq!(state.normalized_signature(), before);
}

#[test]
fn global_kernel_executes_the_complete_qec_transducer() {
    let (mut state, process) = fixtures::kernel_state(1);
    let mut transitions = Vec::new();
    for _ in 0..64 {
        if Kernel::peek_next_boundary(&state).is_none() {
            break;
        }
        let delta = Kernel::step(&mut state).unwrap();
        transitions.extend(
            delta
                .qec_processes
                .iter()
                .map(|edit| (edit.phase, edit.transition)),
        );
    }

    assert_eq!(
        transitions,
        vec![
            (QecPhase::Readout, QecTransitionKind::Completion),
            (QecPhase::SyndromeTransfer, QecTransitionKind::Completion,),
            (QecPhase::Decode, QecTransitionKind::Admission),
            (QecPhase::Decode, QecTransitionKind::Completion),
            (QecPhase::FeedbackTransfer, QecTransitionKind::Completion,),
            (QecPhase::Apply, QecTransitionKind::Completion),
            (QecPhase::Commit, QecTransitionKind::Completion),
        ]
    );
    let qec = state.qec.state(process.job).unwrap();
    assert_eq!(
        (
            qec.produced,
            qec.transferred,
            qec.admitted,
            qec.decoded,
            qec.feedback_transferred,
            qec.applied,
            qec.committed,
        ),
        (1, 1, 1, 1, 1, 1, 1)
    );
    assert_eq!(state.resources.allocation_count(), 0);
    assert!(qec.window().is_terminal());
    assert!(Kernel::peek_next_boundary(&state).is_none());
}

#[test]
fn qec_store_rejects_out_of_order_phase_completion() {
    let (program, process) = fixtures::lower_process(1);
    let state = SchedulerState {
        qec: QecStore::from_program(&program).unwrap(),
        program,
        ..SchedulerState::default()
    };
    let identity = phase_identity(process.decode, 0, 0, 1);

    let error = state
        .qec
        .plan_phase_completion(&state.program, &identity)
        .unwrap_err();
    assert!(error.to_string().contains("QEC phase order"));
}

#[test]
fn program_owns_registered_qec_process_authority() {
    let (program, process) = fixtures::lower_process(3);

    assert_eq!(program.qec_process(process.root), Some(&process));
    assert_eq!(
        program.qec_phase(process.decode),
        Some((process.root, QecPhase::Decode))
    );
    program.validate().unwrap();
}

#[test]
fn decode_admission_and_completion_advance_distinct_frontiers() {
    let (program, process) = fixtures::lower_process(2);
    let mut qec = QecStore::from_program(&program).unwrap();
    complete_phase(&mut qec, &program, process.readout, 0, 0, 1);
    complete_phase(&mut qec, &program, process.syndrome_transfer, 0, 0, 2);

    let decode = phase_identity(process.decode, 0, 0, 3);
    let admission = qec
        .plan_phase_admission(&program, &decode, Some(LaneId(0)))
        .unwrap()
        .unwrap();
    assert_eq!(admission.transition, QecTransitionKind::Admission);
    assert_eq!(admission.after.as_ref().unwrap().admitted, 1);
    assert_eq!(admission.after.as_ref().unwrap().decoded, 0);
    assert_eq!(
        admission.after.as_ref().unwrap().warm_state,
        DecoderWarmState::Warm
    );
    commit_qec(&mut qec, &program, &admission);

    let completion = qec
        .plan_phase_completion(&program, &decode)
        .unwrap()
        .unwrap();
    assert_eq!(completion.transition, QecTransitionKind::Completion);
    assert_eq!(completion.after.as_ref().unwrap().admitted, 1);
    assert_eq!(completion.after.as_ref().unwrap().decoded, 1);
}

#[test]
fn full_logical_identity_allows_only_completion_local_retry_attempts() {
    let (program, process) = fixtures::lower_process(2);
    let mut qec = QecStore::from_program(&program).unwrap();
    complete_phase(&mut qec, &program, process.readout, 0, 0, 1);

    let local_retry = phase_identity(process.syndrome_transfer, 0, 1, 2);
    let completion = qec
        .plan_phase_completion(&program, &local_retry)
        .unwrap()
        .unwrap();
    assert_eq!(completion.identity.attempt, 1);
    assert_eq!(completion.after.as_ref().unwrap().attempt, 0);
    commit_qec(&mut qec, &program, &completion);

    let wrong_attempt = phase_identity(process.decode, 0, 1, 3);
    let error = qec
        .plan_phase_admission(&program, &wrong_attempt, Some(LaneId(0)))
        .unwrap_err();
    assert!(error.to_string().contains("attempt"));
}

#[test]
fn merged_deltas_preserve_the_complete_qec_edit_chain() {
    let (program, process) = fixtures::lower_process(2);
    let mut projected = QecStore::from_program(&program).unwrap();
    let readout = projected
        .plan_phase_completion(&program, &phase_identity(process.readout, 0, 0, 1))
        .unwrap()
        .unwrap();
    commit_qec(&mut projected, &program, &readout);
    let transfer = projected
        .plan_phase_completion(
            &program,
            &phase_identity(process.syndrome_transfer, 0, 0, 2),
        )
        .unwrap()
        .unwrap();

    let mut merged = TransitionDelta {
        qec_processes: vec![readout],
        ..TransitionDelta::default()
    };
    merged
        .merge(TransitionDelta {
            qec_processes: vec![transfer],
            ..TransitionDelta::default()
        })
        .unwrap();

    assert_eq!(merged.qec_processes.len(), 2);
    let mut replay = QecStore::from_program(&program).unwrap();
    reset_performance_footprint();
    replay
        .preflight_edits(&program, &merged.qec_processes, true)
        .unwrap();
    assert_eq!(performance_footprint().qec_process_projections, 0);
    replay.commit_preflighted(&merged.qec_processes, true);
    let state = replay.state(JobId(7)).unwrap();
    assert_eq!((state.produced, state.transferred), (1, 1));
}

#[test]
fn interleaved_qec_job_chains_preflight_without_projecting_the_process_store() {
    let (mut program, dqc_round) = dqc_round_program();
    let second_dqc_round = TemplateId(2);
    program
        .insert(
            second_dqc_round,
            program.template(dqc_round).unwrap().clone(),
        )
        .unwrap();
    let mut next_template = 3;
    let first = QecProcessTemplate::lower_into(
        &mut program,
        &mut next_template,
        JobId(7),
        dqc_round,
        fixtures::profile(2),
    )
    .unwrap();
    let second = QecProcessTemplate::lower_into(
        &mut program,
        &mut next_template,
        JobId(8),
        second_dqc_round,
        fixtures::profile(2),
    )
    .unwrap();
    program.set_root(first.job, first.root).unwrap();
    program.set_root(second.job, second.root).unwrap();

    let mut projected = QecStore::from_program(&program).unwrap();
    let first_readout = projected
        .plan_phase_completion(
            &program,
            &LogicalOpId::new(first.job, first.readout, 0, 0, 0, 1),
        )
        .unwrap()
        .unwrap();
    commit_qec(&mut projected, &program, &first_readout);
    let second_readout = projected
        .plan_phase_completion(
            &program,
            &LogicalOpId::new(second.job, second.readout, 0, 0, 0, 2),
        )
        .unwrap()
        .unwrap();
    commit_qec(&mut projected, &program, &second_readout);
    let first_transfer = projected
        .plan_phase_completion(
            &program,
            &LogicalOpId::new(first.job, first.syndrome_transfer, 0, 0, 0, 3),
        )
        .unwrap()
        .unwrap();
    let edits = [first_readout, second_readout, first_transfer];

    let mut replay = QecStore::from_program(&program).unwrap();
    reset_performance_footprint();
    replay.preflight_edits(&program, &edits, true).unwrap();
    assert_eq!(performance_footprint().qec_process_projections, 0);
    replay.commit_preflighted(&edits, true);
    assert_eq!(
        replay
            .state(first.job)
            .map(|state| (state.produced, state.transferred)),
        Some((1, 1))
    );
    assert_eq!(
        replay
            .state(second.job)
            .map(|state| (state.produced, state.transferred)),
        Some((1, 0))
    );

    replay.preflight_edits(&program, &edits, false).unwrap();
    replay.commit_preflighted(&edits, false);
    assert!(replay.state(first.job).is_none());
    assert!(replay.state(second.job).is_none());
}

#[test]
fn qec_process_template_lookup_owns_one_lane_aware_decode_phase() {
    let (_, process) = fixtures::lower_process(3);
    assert_eq!(
        process.phase_for_template(process.decode),
        Some(QecPhase::Decode)
    );
    assert_ne!(process.decode, TemplateId(0));
}

#[test]
fn qec_process_validation_rejects_phase_contract_drift() {
    let (mut program, process) = fixtures::lower_process(3);
    let wrong_readout = program.template(process.apply).unwrap().clone();
    program.replace(process.readout, wrong_readout).unwrap();

    let error = process.validate(&program).unwrap_err();
    assert!(error.to_string().contains("QEC phase contract"));
}

#[test]
fn qec_lowering_rejects_collisions_without_partial_mutation() {
    let (mut program, dqc_round) = dqc_round_program();
    let collision = program.template(dqc_round).unwrap().clone();
    program.insert(TemplateId(4), collision).unwrap();
    let before = program.clone();
    let mut next_template = 2;

    assert!(QecProcessTemplate::lower_into(
        &mut program,
        &mut next_template,
        JobId(7),
        dqc_round,
        fixtures::profile(3),
    )
    .is_err());
    assert_eq!(program, before);
    assert_eq!(next_template, 2);
}

#[test]
fn overlapping_window_membership_and_partial_final_window_are_exact() {
    let stream = qec_window_stream();
    let policy = WindowPolicy::new(4, 2, 0).unwrap();

    assert_eq!(policy.window_count(8).unwrap(), 4);
    assert_eq!(policy.windows_for_round(2, 8).unwrap(), vec![0, 1]);
    let tail = policy.decode_window(stream, 3, 8).unwrap().unwrap();
    assert_eq!(
        (tail.input_first_round, tail.input_end_round_exclusive),
        (6, 8)
    );
    assert_eq!(
        (tail.output_first_round, tail.output_end_round_exclusive),
        (6, 8)
    );
    assert!(tail.syndrome_tokens.is_empty());
    assert_eq!(tail.status, DecodeWindowStatus::Collecting);

    let strict = policy.with_boundary(WindowBoundaryPolicy::RequireFullFinal);
    assert!(strict.validate_for(8).is_err());
    assert!(WindowPolicy::new(4, 4, 0)
        .unwrap()
        .with_boundary(WindowBoundaryPolicy::RequireFullFinal)
        .validate_for(8)
        .is_ok());
}

#[test]
fn finite_syndrome_buffer_applies_exact_backpressure_without_mutation() {
    let resource = ResourceId(41);
    let mut resources = ResourceCatalog::new();
    resources
        .insert_buffer(resource, 3, BufferOverflowPolicy::Backpressure)
        .unwrap();
    let mut allocations = Vec::new();
    for round in 0..3 {
        allocations.push(
            resources
                .admit_atomic(
                    InstanceId(round + 1),
                    &[ResourceDemand::new(resource, CapacityVector::ZERO)
                        .with_token(TokenId(round))],
                    Tick::ZERO,
                )
                .unwrap()
                .remove(0),
        );
    }
    let before = resources.normalized_signature();
    assert!(resources
        .admit_atomic(
            InstanceId(4),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(3))],
            Tick::ZERO,
        )
        .is_err());
    assert_eq!(resources.normalized_signature(), before);

    resources.complete(allocations[0].id, Tick::ZERO).unwrap();
    assert!(resources
        .admit_atomic(
            InstanceId(4),
            &[ResourceDemand::new(resource, CapacityVector::ZERO).with_token(TokenId(3))],
            Tick::ZERO,
        )
        .is_ok());
}

#[test]
fn decoder_lanes_allow_concurrent_windows_while_later_rounds_arrive() {
    let policy = WindowPolicy::new(2, 1, 0).unwrap();
    let mut state = QecWindowState::new(qec_window_stream(), 5, policy).unwrap();
    for round in 0..4 {
        state.transfer_round(TokenId(round)).unwrap();
    }

    let first = state.admit_next_window(LaneId(0)).unwrap().unwrap();
    let second = state.admit_next_window(LaneId(1)).unwrap().unwrap();
    assert_eq!((first.key.generation, second.key.generation), (0, 1));
    assert_eq!(state.active_decoder_count(), 2);
    assert_eq!(state.transferred(), 4);
    assert!(state.transferred() < state.total_rounds());
    assert!(state.admit_next_window(LaneId(0)).is_err());
}

#[test]
fn out_of_order_decoder_completion_advances_only_the_contiguous_frontier() {
    let policy = WindowPolicy::new(1, 1, 0).unwrap();
    let mut state = QecWindowState::new(qec_window_stream(), 3, policy).unwrap();
    for round in 0..2 {
        state.transfer_round(TokenId(round)).unwrap();
    }
    let first = state.admit_next_window(LaneId(0)).unwrap().unwrap();
    let second = state.admit_next_window(LaneId(1)).unwrap().unwrap();

    state.complete_decode(second.key, LaneId(1)).unwrap();
    assert_eq!(state.decoded(), 0);
    state.complete_decode(first.key, LaneId(0)).unwrap();
    assert_eq!(state.decoded(), 2);
}

#[test]
fn overlapping_feedback_retires_after_the_window_owned_output_span() {
    let policy = WindowPolicy::new(4, 2, 0).unwrap();
    let mut state = QecWindowState::new(qec_window_stream(), 8, policy).unwrap();
    for round in 0..4 {
        state.transfer_round(TokenId(round)).unwrap();
    }
    let admission = state.admit_next_window(LaneId(0)).unwrap().unwrap();
    state.complete_decode(admission.key, LaneId(0)).unwrap();
    state
        .complete_feedback(admission.key, TokenId(100))
        .unwrap();

    assert!(state.apply_next_round().unwrap().is_some());
    let applied = state.apply_next_round().unwrap().unwrap();
    assert_eq!(applied.released_feedback, Some(TokenId(100)));
    assert_eq!(state.feedback_token_count(), 0);
}

#[test]
fn invalid_token_and_feedback_transitions_outrank_full_buffer_backpressure() {
    let policy = WindowPolicy::new(1, 1, 0).unwrap();
    let mut state = QecWindowState::new(qec_window_stream(), 2, policy).unwrap();
    state.transfer_round(TokenId(0)).unwrap();

    let before_duplicate = state.clone();
    assert!(state.transfer_round(TokenId(0)).is_err());
    assert_eq!(state, before_duplicate);

    let admission = state.admit_next_window(LaneId(0)).unwrap().unwrap();
    state.complete_decode(admission.key, LaneId(0)).unwrap();
    state.complete_feedback(admission.key, TokenId(10)).unwrap();
    let before_feedback = state.clone();
    assert!(state.complete_feedback(admission.key, TokenId(11)).is_err());
    assert_eq!(state, before_feedback);
}

#[test]
fn billion_round_window_state_is_lazy_at_construction() {
    let policy = WindowPolicy::new(64, 32, 3).unwrap();
    let state = QecWindowState::new(qec_window_stream(), 1_000_000_000, policy).unwrap();

    assert_eq!(state.active_window_count(), 0);
    assert_eq!(state.syndrome_token_count(), 0);
    assert_eq!(state.feedback_token_count(), 0);
    assert_eq!(state.active_decoder_count(), 0);
}

#[test]
fn delayed_commit_holds_the_live_tail_and_final_drain_commits_every_round() {
    let policy = WindowPolicy::new(1, 1, 2).unwrap();
    let mut state = QecWindowState::new(qec_window_stream(), 6, policy).unwrap();

    for round in 0..6 {
        state.transfer_round(TokenId(round)).unwrap();
        let admission = state.admit_next_window(LaneId(0)).unwrap().unwrap();
        state.complete_decode(admission.key, LaneId(0)).unwrap();
        state
            .complete_feedback(admission.key, TokenId(100 + round))
            .unwrap();
        assert!(state.apply_next_round().unwrap().is_some());
        while state.commit_next_round().unwrap() {}
        if round < 5 {
            assert_eq!(state.committed(), state.applied().saturating_sub(2));
        }
    }

    while state.commit_next_round().unwrap() {}
    assert_eq!(state.committed(), 6);
    assert!(state.is_terminal());
}

fn qec_window_stream() -> QecWindowStreamId {
    QecWindowStreamId::new(JobId(7), TemplateId(99), 0)
}

fn phase_identity(
    template: TemplateId,
    iteration: u64,
    attempt: u32,
    instance: u64,
) -> LogicalOpId {
    LogicalOpId::new(JobId(7), template, iteration, 0, attempt, instance)
}

fn complete_phase(
    qec: &mut QecStore,
    program: &crate::engine_v2::Program,
    template: TemplateId,
    iteration: u64,
    attempt: u32,
    instance: u64,
) {
    let edit = qec
        .plan_phase_completion(
            program,
            &phase_identity(template, iteration, attempt, instance),
        )
        .unwrap()
        .unwrap();
    commit_qec(qec, program, &edit);
}

fn commit_qec(qec: &mut QecStore, program: &crate::engine_v2::Program, edit: &QecProcessEdit) {
    qec.preflight_edits(program, std::slice::from_ref(edit), true)
        .unwrap();
    qec.commit_preflighted(std::slice::from_ref(edit), true);
}

fn revert_qec(qec: &mut QecStore, program: &crate::engine_v2::Program, edit: &QecProcessEdit) {
    qec.preflight_edits(program, std::slice::from_ref(edit), false)
        .unwrap();
    qec.commit_preflighted(std::slice::from_ref(edit), false);
}
