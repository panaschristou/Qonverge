use crate::engine_v2::scheduler::{
    kernel::{
        set_compact_qec_admission_authority_control_for_test, ReusableKernelExecution,
        SegmentedBoundaryJournal,
    },
    state::{reset_scheduler_preflight_footprint, scheduler_preflight_footprint},
};
use crate::engine_v2::{
    DurationTick, JobId, Kernel, LaneId, LogicalOpId, NodeTemplate, PolicyKind, QecBufferBinding,
    QecBufferTokenRole, QecPhase, QecProcessTemplate, QecProfile, QecStore, QecTransitionKind,
    ResourceId, TemplateId, Tick, TraceSink, WindowPolicy,
};

use super::fixtures;

#[test]
fn one_round_process_is_three_concurrent_bounded_streams() {
    let (program, process) = fixtures::lower_process(1);

    assert_stream_topology(&program, &process);
    assert_window(
        &program,
        process.producer_stream,
        process.producer_round,
        1,
        1,
    );
    assert_window(
        &program,
        process.decoder_stream,
        process.decoder_window,
        1,
        1,
    );
    assert_window(&program, process.apply_stream, process.apply_round, 1, 1);
    process.validate(&program).unwrap();
}

#[test]
fn large_process_keeps_constant_ir_and_exact_bounded_stream_counts() {
    let (small_program, _small) = fixtures::lower_process(2);
    let (large_program, large) = fixtures::lower_process(1_000_000);

    assert_eq!(
        small_program.template_count(),
        large_program.template_count()
    );
    assert_stream_topology(&large_program, &large);
    assert_window(
        &large_program,
        large.producer_stream,
        large.producer_round,
        1_000_000,
        1,
    );
    assert_window(
        &large_program,
        large.decoder_stream,
        large.decoder_window,
        1_000_000,
        1,
    );
    assert_window(
        &large_program,
        large.apply_stream,
        large.apply_round,
        1_000_000,
        1,
    );
    large.validate(&large_program).unwrap();
}

#[test]
fn overlap_parallelism_and_delayed_commit_set_exact_live_bounds() {
    let mut profile = fixtures::profile(7);
    profile.window = WindowPolicy::new(3, 2, 2).unwrap();
    profile.parallel_windows = 3;
    let (program, process) = lower_profile(profile);

    assert_stream_topology(&program, &process);
    assert_window(
        &program,
        process.producer_stream,
        process.producer_round,
        7,
        1,
    );
    assert_window(
        &program,
        process.decoder_stream,
        process.decoder_window,
        4,
        3,
    );
    assert_window(&program, process.apply_stream, process.apply_round, 7, 3);
    process.validate(&program).unwrap();
}

#[test]
fn phase_readiness_and_transitions_follow_exact_stream_generations() {
    let (program, process) = fixtures::lower_process(2);
    let mut qec = QecStore::from_program(&program).unwrap();
    let readout_0 = identity(process.readout, 0, 1);
    let readout_1 = identity(process.readout, 1, 2);
    let syndrome_0 = identity(process.syndrome_transfer, 0, 3);
    let syndrome_1 = identity(process.syndrome_transfer, 1, 4);
    let decode_0 = identity(process.decode, 0, 5);
    let decode_1 = identity(process.decode, 1, 6);
    let feedback_0 = identity(process.feedback_transfer, 0, 7);
    let feedback_1 = identity(process.feedback_transfer, 1, 8);

    assert!(qec.phase_ready(&program, &readout_0).unwrap());
    assert!(!qec.phase_ready(&program, &readout_1).unwrap());
    complete(&mut qec, &program, &readout_0);
    assert!(qec.phase_ready(&program, &syndrome_0).unwrap());
    complete(&mut qec, &program, &syndrome_0);
    assert!(qec.phase_ready(&program, &decode_0).unwrap());
    assert!(!qec.phase_ready(&program, &decode_1).unwrap());

    complete(&mut qec, &program, &readout_1);
    complete(&mut qec, &program, &syndrome_1);
    assert!(qec.phase_ready(&program, &decode_0).unwrap());
    assert!(qec.phase_ready(&program, &decode_1).unwrap());

    admit(&mut qec, &program, &decode_1, LaneId(1));
    assert_eq!(qec.state(process.job).unwrap().admitted, 0);
    assert!(!qec.phase_ready(&program, &decode_1).unwrap());
    admit(&mut qec, &program, &decode_0, LaneId(0));
    assert_eq!(qec.state(process.job).unwrap().admitted, 2);

    complete(&mut qec, &program, &decode_1);
    assert_eq!(qec.state(process.job).unwrap().decoded, 0);
    assert!(qec.phase_ready(&program, &feedback_1).unwrap());
    assert!(!qec.phase_ready(&program, &feedback_0).unwrap());
    complete(&mut qec, &program, &feedback_1);
    assert_eq!(qec.state(process.job).unwrap().feedback_transferred, 0);

    complete(&mut qec, &program, &decode_0);
    assert_eq!(qec.state(process.job).unwrap().decoded, 2);
    assert!(qec.phase_ready(&program, &feedback_0).unwrap());
    complete(&mut qec, &program, &feedback_0);
    assert_eq!(qec.state(process.job).unwrap().feedback_transferred, 2);

    let apply_0 = identity(process.apply, 0, 9);
    let apply_1 = identity(process.apply, 1, 10);
    let commit_0 = identity(process.commit, 0, 11);
    assert!(qec.phase_ready(&program, &apply_0).unwrap());
    assert!(!qec.phase_ready(&program, &apply_1).unwrap());
    complete(&mut qec, &program, &apply_0);
    assert!(qec.phase_ready(&program, &commit_0).unwrap());
}

#[test]
fn global_kernel_overlaps_ready_windows_across_decoder_lanes() {
    let mut profile = fixtures::profile(3);
    profile.parallel_windows = 2;
    profile.timing.decode_first = DurationTick::new(100_000_000_000).unwrap();
    profile.timing.decode_steady = DurationTick::new(80_000_000_000).unwrap();
    let (mut state, process) = fixtures::kernel_state_with_profile(profile, 2);
    let mut admissions = Vec::new();
    let mut completions = Vec::new();

    for _ in 0..256 {
        if Kernel::peek_next_boundary(&state).is_none() {
            break;
        }
        let delta = Kernel::step(&mut state).unwrap();
        for edit in &delta.qec_processes {
            if edit.phase != QecPhase::Decode {
                continue;
            }
            match edit.transition {
                QecTransitionKind::Admission => admissions.push((
                    edit.identity.iteration,
                    edit.decoder_lane.unwrap(),
                    state.now,
                )),
                QecTransitionKind::Completion => {
                    completions.push((edit.identity.iteration, state.now));
                }
                QecTransitionKind::Retry => {
                    panic!("zero-fault streaming profile unexpectedly retried")
                }
            }
        }
    }

    assert_eq!(admissions.len(), 3);
    assert_eq!(completions.len(), 3);
    assert_eq!(admissions[0].0, 0);
    assert_eq!(admissions[1].0, 1);
    assert!(
        admissions[1].2 < completions[0].1,
        "decoder windows did not overlap: admissions={admissions:?}, completions={completions:?}"
    );
    assert_ne!(
        admissions[0].1, admissions[1].1,
        "overlapping windows reused one lane: admissions={admissions:?}"
    );
    assert_eq!(state.qec.state(process.job).unwrap().committed, 3);
    assert!(state.now > Tick::ZERO);
    assert!(Kernel::peek_next_boundary(&state).is_none());
}

#[test]
fn global_kernel_pays_decode_cold_start_once_per_lane() {
    let cold = DurationTick::new(100_000_000_000).unwrap();
    let warm = DurationTick::new(10_000_000_000).unwrap();
    let mut profile = fixtures::profile(3);
    profile.parallel_windows = 2;
    profile.timing.decode_first = cold;
    profile.timing.decode_steady = warm;
    let (mut state, process) = fixtures::kernel_state_with_profile(profile, 2);
    let mut starts = [None; 3];
    let mut services = [None; 3];

    for _ in 0..256 {
        if Kernel::peek_next_boundary(&state).is_none() {
            break;
        }
        let delta = Kernel::step(&mut state).unwrap();
        for edit in &delta.qec_processes {
            if edit.phase != QecPhase::Decode {
                continue;
            }
            let generation = usize::try_from(edit.identity.iteration).unwrap();
            match edit.transition {
                QecTransitionKind::Admission => {
                    starts[generation] = Some((edit.decoder_lane.unwrap(), state.now));
                }
                QecTransitionKind::Completion => {
                    let (lane, started_at) = starts[generation].unwrap();
                    services[generation] =
                        Some((lane, state.now.checked_duration_since(started_at).unwrap()));
                }
                QecTransitionKind::Retry => {
                    panic!("zero-fault streaming profile unexpectedly retried")
                }
            }
        }
    }

    assert_eq!(services[0].unwrap().1, cold);
    assert_eq!(services[1].unwrap().1, cold);
    assert_ne!(services[0].unwrap().0, services[1].unwrap().0);
    assert_eq!(services[2].unwrap().0, services[0].unwrap().0);
    assert_eq!(services[2].unwrap().1, warm);
    assert_eq!(state.qec.state(process.job).unwrap().committed, 3);
}

#[test]
fn work_conserving_kernel_holds_and_releases_exact_bounded_qec_buffer_tokens() {
    let mut profile = fixtures::profile(3);
    profile.binding.syndrome_buffer = Some(QecBufferBinding::new(ResourceId(4), 1));
    profile.binding.feedback_buffer = Some(QecBufferBinding::new(ResourceId(5), 1));
    profile.timing.decode_first = DurationTick::new(100).unwrap();
    profile.timing.decode_steady = DurationTick::new(100).unwrap();
    let (mut state, process) = fixtures::kernel_state_with_profile(profile, 1);
    state.policy.kind = PolicyKind::Hoba;
    let mut created = 0;
    let mut released = 0;
    let mut created_by_role = [0; 2];
    let mut released_by_role = [0; 2];
    let mut completed_by_phase = [0; 6];
    let mut buffer_claims = 0;
    let mut maximum_owned = 0;

    for _ in 0..512 {
        if Kernel::peek_next_boundary(&state).is_none() {
            break;
        }
        let delta = Kernel::step(&mut state).unwrap();
        for edit in &delta.qec_processes {
            if edit.transition == QecTransitionKind::Completion {
                completed_by_phase[phase_index(edit.phase)] += 1;
            }
        }
        buffer_claims += delta
            .resource_operations
            .iter()
            .filter(|operation| operation.is_buffer_claim())
            .count();
        for edit in &delta.qec_buffer_tokens {
            match (edit.before(), edit.after()) {
                (None, Some(token)) => {
                    created += 1;
                    created_by_role[role_index(token.role())] += 1;
                }
                (Some(token), None) => {
                    released += 1;
                    released_by_role[role_index(token.role())] += 1;
                }
                _ => panic!("QEC buffer ownership edit was not a create or release"),
            }
        }
        maximum_owned = maximum_owned.max(state.qec.buffer_allocation_count());
        assert!(state.qec.buffer_allocation_count() <= 2);
    }

    assert_eq!(completed_by_phase, [3; 6]);
    assert_eq!(buffer_claims, 6);
    assert_eq!((created, created_by_role), (6, [3, 3]));
    assert_eq!((released, released_by_role), (6, [3, 3]));
    assert!(maximum_owned > 0);
    assert_eq!(state.qec.buffer_allocation_count(), 0);
    assert_eq!(state.resources.allocation_count(), 0);
    assert_eq!(state.qec.state(process.job).unwrap().committed, 3);
    assert!(Kernel::peek_next_boundary(&state).is_none());
}

#[test]
fn segmented_qec_admissions_use_authoritative_compact_transactions() {
    let mut profile = fixtures::profile(3);
    profile.binding.syndrome_buffer = Some(QecBufferBinding::new(ResourceId(4), 1));
    profile.binding.feedback_buffer = Some(QecBufferBinding::new(ResourceId(5), 1));
    let (mut compact, process) = fixtures::kernel_state_with_profile(profile, 1);
    let mut canonical = compact.snapshot_fork_for_test();

    let mut execution = ReusableKernelExecution::default();
    let mut journal = SegmentedBoundaryJournal::default();
    let mut qec_admission_boundaries = 0;
    reset_scheduler_preflight_footprint();
    for _ in 0..512 {
        let Some(boundary) = Kernel::peek_next_boundary(&compact) else {
            break;
        };
        assert_eq!(Kernel::peek_next_boundary(&canonical), Some(boundary));
        let canonical_delta =
            Kernel::apply_boundary_forced_scalar_for_test(&mut canonical, boundary).unwrap();
        Kernel::apply_boundary_segmented_reusing(
            &mut compact,
            boundary,
            &mut execution,
            &mut journal,
        )
        .unwrap();
        if canonical_delta
            .qec_processes
            .iter()
            .any(|edit| edit.transition == QecTransitionKind::Admission)
        {
            qec_admission_boundaries += 1;
            let compact_delta = journal.merged_for_test(&compact).unwrap_or_else(|error| {
                panic!(
                    "failed to materialize boundary {boundary:?}; segments={}, \
                     compact completions={:?}, compact QEC admissions={:?}, \
                     canonical instances={:?}, canonical running={:?}: {error}",
                    journal.segment_count_for_test(),
                    journal.compact_completion_segment_indices_for_test(),
                    journal.compact_qec_admission_segment_indices_for_test(),
                    canonical_delta.instances,
                    canonical_delta.running,
                )
            });
            assert_eq!(
                compact_delta, canonical_delta,
                "the compact QEC transaction changed the canonical public delta"
            );
        }
        canonical.seal_committed_transition();
        compact.seal_committed_transition();
    }

    assert!(Kernel::peek_next_boundary(&canonical).is_none());
    assert!(Kernel::peek_next_boundary(&compact).is_none());
    assert!(qec_admission_boundaries > 0);
    assert_eq!(
        compact.qec.state(process.job).unwrap().committed,
        3,
        "the compact path must execute every QEC phase"
    );
    assert!(
        scheduler_preflight_footprint().compact_scalar_admission_qec_commits > 0,
        "QEC admissions must no longer rebuild a rich TransitionDelta"
    );
    let footprint = scheduler_preflight_footprint();
    assert_eq!(
        footprint.compact_scalar_admission_qec_generic_recomputations, 0,
        "compact QEC admissions must not recompute a transition already certified by the canonical planner"
    );
    assert_eq!(
        footprint.compact_scalar_admission_qec_authority_hits,
        footprint.compact_scalar_admission_qec_commits,
        "every compact QEC admission must consume its exact planner-issued authority"
    );
    assert_eq!(
        footprint.compact_scalar_admission_eager_instance_endpoint_clones, 0,
        "authoritative compact admissions must not clone generic runtime endpoints before selection"
    );
    assert_eq!(
        footprint.compact_scalar_admission_eager_allocation_bundle_clones, 0,
        "authoritative compact admissions must not clone a generic allocation bundle before selection"
    );
    assert_eq!(
        footprint.compact_scalar_admission_eager_structural_binding_projections, 0,
        "authoritative compact admissions must not materialize generic structural provenance before selection"
    );
    assert_eq!(
        compact.normalized_signature(),
        canonical.normalized_signature()
    );
    assert_eq!(
        compact.resources.normalized_signature(),
        canonical.resources.normalized_signature()
    );
    assert_eq!(compact.accounting, canonical.accounting);
    assert_eq!(
        compact.trace.expand_range(Tick::ZERO..Tick::MAX).unwrap(),
        canonical.trace.expand_range(Tick::ZERO..Tick::MAX).unwrap()
    );
    compact.validate_executable_indexes().unwrap();
}

#[test]
fn segmented_qec_completions_consume_planner_issued_proof_authority() {
    let mut profile = fixtures::profile(3);
    profile.binding.syndrome_buffer = Some(QecBufferBinding::new(ResourceId(4), 1));
    profile.binding.feedback_buffer = Some(QecBufferBinding::new(ResourceId(5), 1));
    let (mut state, _) = fixtures::kernel_state_with_profile(profile, 1);
    let mut execution = ReusableKernelExecution::default();
    let mut journal = SegmentedBoundaryJournal::default();

    reset_scheduler_preflight_footprint();
    for _ in 0..512 {
        let Some(boundary) = Kernel::peek_next_boundary(&state) else {
            break;
        };
        Kernel::apply_boundary_segmented_reusing(
            &mut state,
            boundary,
            &mut execution,
            &mut journal,
        )
        .unwrap();
        state.seal_committed_transition();
    }

    let footprint = scheduler_preflight_footprint();
    assert!(
        footprint.prepared_completion_qec_process_edits > 0,
        "the fixture must exercise sealed QEC completions"
    );
    assert_eq!(
        footprint.prepared_completion_qec_generic_recomputations, 0,
        "sealed QEC completions must not recompute a transition already certified by the canonical planner"
    );
    assert_eq!(
        footprint.prepared_completion_qec_authority_hits,
        footprint.prepared_completion_qec_process_edits,
        "every sealed QEC completion edit must consume its exact planner-issued authority"
    );
}

#[test]
fn qec_admission_authority_control_preserves_generic_validation_and_semantics() {
    let mut profile = fixtures::profile(3);
    profile.binding.syndrome_buffer = Some(QecBufferBinding::new(ResourceId(4), 1));
    profile.binding.feedback_buffer = Some(QecBufferBinding::new(ResourceId(5), 1));
    let (mut candidate, _) = fixtures::kernel_state_with_profile(profile, 1);
    let mut control = candidate.snapshot_fork_for_test();

    set_compact_qec_admission_authority_control_for_test(true);
    reset_scheduler_preflight_footprint();
    let mut control_execution = ReusableKernelExecution::default();
    let mut control_journal = SegmentedBoundaryJournal::default();
    for _ in 0..512 {
        let Some(boundary) = Kernel::peek_next_boundary(&control) else {
            break;
        };
        Kernel::apply_boundary_segmented_reusing(
            &mut control,
            boundary,
            &mut control_execution,
            &mut control_journal,
        )
        .unwrap();
        control.seal_committed_transition();
    }
    let control_footprint = scheduler_preflight_footprint();
    set_compact_qec_admission_authority_control_for_test(false);

    reset_scheduler_preflight_footprint();
    let mut candidate_execution = ReusableKernelExecution::default();
    let mut candidate_journal = SegmentedBoundaryJournal::default();
    for _ in 0..512 {
        let Some(boundary) = Kernel::peek_next_boundary(&candidate) else {
            break;
        };
        Kernel::apply_boundary_segmented_reusing(
            &mut candidate,
            boundary,
            &mut candidate_execution,
            &mut candidate_journal,
        )
        .unwrap();
        candidate.seal_committed_transition();
    }
    let candidate_footprint = scheduler_preflight_footprint();

    assert!(control_footprint.compact_scalar_admission_qec_commits > 0);
    assert_eq!(
        control_footprint.compact_scalar_admission_qec_generic_recomputations,
        control_footprint.compact_scalar_admission_qec_commits
    );
    assert_eq!(
        control_footprint.compact_scalar_admission_qec_authority_hits, 0,
        "the control must execute the original generic validator"
    );
    assert_eq!(
        candidate_footprint.compact_scalar_admission_qec_generic_recomputations,
        0
    );
    assert_eq!(
        candidate_footprint.compact_scalar_admission_qec_authority_hits,
        candidate_footprint.compact_scalar_admission_qec_commits
    );
    assert_eq!(
        candidate.normalized_signature(),
        control.normalized_signature()
    );
    assert_eq!(
        candidate.resources.normalized_signature(),
        control.resources.normalized_signature()
    );
    assert_eq!(candidate.accounting, control.accounting);
    assert_eq!(
        candidate.trace.expand_range(Tick::ZERO..Tick::MAX).unwrap(),
        control.trace.expand_range(Tick::ZERO..Tick::MAX).unwrap()
    );
    candidate.validate_executable_indexes().unwrap();
    control.validate_executable_indexes().unwrap();
}

#[test]
fn qec_completion_authority_control_preserves_generic_validation_and_semantics() {
    let mut profile = fixtures::profile(3);
    profile.binding.syndrome_buffer = Some(QecBufferBinding::new(ResourceId(4), 1));
    profile.binding.feedback_buffer = Some(QecBufferBinding::new(ResourceId(5), 1));
    let (mut candidate, _) = fixtures::kernel_state_with_profile(profile, 1);
    let mut control = candidate.snapshot_fork_for_test();

    ReusableKernelExecution::set_qec_completion_authority_control_for_test(true);
    reset_scheduler_preflight_footprint();
    let mut control_execution = ReusableKernelExecution::default();
    let mut control_journal = SegmentedBoundaryJournal::default();
    for _ in 0..512 {
        let Some(boundary) = Kernel::peek_next_boundary(&control) else {
            break;
        };
        Kernel::apply_boundary_segmented_reusing(
            &mut control,
            boundary,
            &mut control_execution,
            &mut control_journal,
        )
        .unwrap();
        control.seal_committed_transition();
    }
    let control_footprint = scheduler_preflight_footprint();
    ReusableKernelExecution::set_qec_completion_authority_control_for_test(false);

    reset_scheduler_preflight_footprint();
    let mut candidate_execution = ReusableKernelExecution::default();
    let mut candidate_journal = SegmentedBoundaryJournal::default();
    for _ in 0..512 {
        let Some(boundary) = Kernel::peek_next_boundary(&candidate) else {
            break;
        };
        Kernel::apply_boundary_segmented_reusing(
            &mut candidate,
            boundary,
            &mut candidate_execution,
            &mut candidate_journal,
        )
        .unwrap();
        candidate.seal_committed_transition();
    }
    let candidate_footprint = scheduler_preflight_footprint();

    assert!(control_footprint.prepared_completion_qec_process_edits > 0);
    assert_eq!(
        control_footprint.prepared_completion_qec_generic_recomputations,
        control_footprint.prepared_completion_qec_process_edits
    );
    assert_eq!(
        control_footprint.prepared_completion_qec_authority_hits, 0,
        "the control must execute the original generic validator"
    );
    assert_eq!(
        candidate_footprint.prepared_completion_qec_generic_recomputations,
        0
    );
    assert_eq!(
        candidate_footprint.prepared_completion_qec_authority_hits,
        candidate_footprint.prepared_completion_qec_process_edits
    );
    assert_eq!(
        candidate.normalized_signature(),
        control.normalized_signature()
    );
    assert_eq!(
        candidate.resources.normalized_signature(),
        control.resources.normalized_signature()
    );
    assert_eq!(candidate.accounting, control.accounting);
    assert_eq!(
        candidate.trace.expand_range(Tick::ZERO..Tick::MAX).unwrap(),
        control.trace.expand_range(Tick::ZERO..Tick::MAX).unwrap()
    );
    candidate.validate_executable_indexes().unwrap();
    control.validate_executable_indexes().unwrap();
}

#[test]
fn compact_qec_admission_rolls_back_every_domain_after_a_later_failure() {
    let mut profile = fixtures::profile(3);
    profile.binding.syndrome_buffer = Some(QecBufferBinding::new(ResourceId(4), 1));
    profile.binding.feedback_buffer = Some(QecBufferBinding::new(ResourceId(5), 1));
    let (mut origin, _) = fixtures::kernel_state_with_profile(profile, 1);

    for _ in 0..512 {
        let boundary = Kernel::peek_next_boundary(&origin)
            .expect("the QEC rollback fixture ended before a compact admission");
        let mut successful = origin.snapshot_fork_for_test();
        let mut successful_execution = ReusableKernelExecution::default();
        let mut successful_journal = SegmentedBoundaryJournal::default();
        Kernel::apply_boundary_segmented_reusing(
            &mut successful,
            boundary,
            &mut successful_execution,
            &mut successful_journal,
        )
        .unwrap();

        let failure_segment = successful_journal
            .compact_qec_admission_segment_indices_for_test()
            .into_iter()
            .map(|index| index + 1)
            .find(|index| *index < successful_journal.segment_count_for_test());
        let Some(failure_segment) = failure_segment else {
            successful.seal_committed_transition();
            origin = successful;
            continue;
        };

        origin.validate_executable_indexes().unwrap();
        let now_before = origin.now;
        let next_instance_before = origin.next_instance;
        let next_sequence_before = origin.next_sequence;
        let next_queue_sequence_before = origin.next_queue_sequence;
        let topology_epoch_before = origin.topology_epoch;
        let scheduler_before = origin.normalized_signature();
        let resources_before = origin.resources.normalized_signature();
        let diagnostics_before = origin.diagnostics_signature();
        let accounting_before = origin.accounting.clone();
        let trace_before = origin.trace.expand_range(Tick::ZERO..Tick::MAX).unwrap();
        let checkpoints_before = origin.trace.test_checkpoint_shape();
        let mut execution = ReusableKernelExecution::default();
        let mut journal = SegmentedBoundaryJournal::default();
        journal.fail_before_segment_for_test(Some(failure_segment));

        let error = match Kernel::apply_boundary_segmented_reusing(
            &mut origin,
            boundary,
            &mut execution,
            &mut journal,
        ) {
            Ok(_) => panic!("the injected failure unexpectedly committed the later segment"),
            Err(error) => error,
        };

        assert!(
            error.to_string().contains(&format!(
                "injected failure before segment {failure_segment}"
            )),
            "{error}"
        );
        assert_eq!(
            origin.now, now_before,
            "boundary {boundary:?}, failure segment {failure_segment}: {error}"
        );
        assert_eq!(
            origin.next_instance, next_instance_before,
            "boundary {boundary:?}, failure segment {failure_segment}: {error}"
        );
        assert_eq!(
            origin.next_sequence, next_sequence_before,
            "boundary {boundary:?}, failure segment {failure_segment}: {error}"
        );
        assert_eq!(
            origin.next_queue_sequence, next_queue_sequence_before,
            "boundary {boundary:?}, failure segment {failure_segment}: {error}"
        );
        assert_eq!(
            origin.topology_epoch, topology_epoch_before,
            "boundary {boundary:?}, failure segment {failure_segment}: {error}"
        );
        assert_eq!(origin.normalized_signature(), scheduler_before);
        assert_eq!(origin.resources.normalized_signature(), resources_before);
        assert_eq!(origin.diagnostics_signature(), diagnostics_before);
        assert_eq!(origin.accounting, accounting_before);
        assert_eq!(
            origin.trace.expand_range(Tick::ZERO..Tick::MAX).unwrap(),
            trace_before
        );
        assert_eq!(origin.trace.test_checkpoint_shape(), checkpoints_before);
        origin.validate_executable_indexes().unwrap();
        return;
    }

    panic!("the QEC rollback fixture produced no compact admission before a later segment");
}

#[test]
fn compact_completion_rolls_back_every_domain_after_a_later_failure() {
    let mut profile = fixtures::profile(3);
    profile.binding.syndrome_buffer = Some(QecBufferBinding::new(ResourceId(4), 1));
    profile.binding.feedback_buffer = Some(QecBufferBinding::new(ResourceId(5), 1));
    let (mut origin, _) = fixtures::kernel_state_with_profile(profile, 1);

    for _ in 0..512 {
        let boundary = Kernel::peek_next_boundary(&origin)
            .expect("the QEC rollback fixture ended before a compact completion");
        let mut successful = origin.snapshot_fork_for_test();
        let mut successful_execution = ReusableKernelExecution::default();
        let mut successful_journal = SegmentedBoundaryJournal::default();
        Kernel::apply_boundary_segmented_reusing(
            &mut successful,
            boundary,
            &mut successful_execution,
            &mut successful_journal,
        )
        .unwrap();

        let failure_segment = successful_journal
            .compact_completion_segment_indices_for_test()
            .into_iter()
            .map(|index| index + 1)
            .find(|index| *index < successful_journal.segment_count_for_test());
        let Some(failure_segment) = failure_segment else {
            successful.seal_committed_transition();
            origin = successful;
            continue;
        };

        origin.validate_executable_indexes().unwrap();
        let scheduler_before = origin.normalized_signature();
        let resources_before = origin.resources.normalized_signature();
        let diagnostics_before = origin.diagnostics_signature();
        let accounting_before = origin.accounting.clone();
        let trace_before = origin.trace.expand_range(Tick::ZERO..Tick::MAX).unwrap();
        let checkpoints_before = origin.trace.test_checkpoint_shape();
        let mut execution = ReusableKernelExecution::default();
        let mut journal = SegmentedBoundaryJournal::default();
        journal.fail_before_segment_for_test(Some(failure_segment));

        let error = match Kernel::apply_boundary_segmented_reusing(
            &mut origin,
            boundary,
            &mut execution,
            &mut journal,
        ) {
            Ok(_) => panic!("the injected failure unexpectedly committed the later segment"),
            Err(error) => error,
        };

        assert!(
            error.to_string().contains(&format!(
                "injected failure before segment {failure_segment}"
            )),
            "{error}"
        );
        assert_eq!(origin.normalized_signature(), scheduler_before);
        assert_eq!(origin.resources.normalized_signature(), resources_before);
        assert_eq!(origin.diagnostics_signature(), diagnostics_before);
        assert_eq!(origin.accounting, accounting_before);
        assert_eq!(
            origin.trace.expand_range(Tick::ZERO..Tick::MAX).unwrap(),
            trace_before
        );
        assert_eq!(origin.trace.test_checkpoint_shape(), checkpoints_before);
        origin.validate_executable_indexes().unwrap();
        return;
    }

    panic!("the QEC rollback fixture produced no compact completion before a later segment");
}

fn role_index(role: QecBufferTokenRole) -> usize {
    match role {
        QecBufferTokenRole::SyndromeRound(_) => 0,
        QecBufferTokenRole::FeedbackWindow(_) => 1,
    }
}

fn phase_index(phase: QecPhase) -> usize {
    match phase {
        QecPhase::Readout => 0,
        QecPhase::SyndromeTransfer => 1,
        QecPhase::Decode => 2,
        QecPhase::FeedbackTransfer => 3,
        QecPhase::Apply => 4,
        QecPhase::Commit => 5,
    }
}

fn lower_profile(profile: QecProfile) -> (crate::engine_v2::Program, QecProcessTemplate) {
    let (mut program, dqc_round) = fixtures::dqc_round_program();
    let mut next_template = 2;
    let process = QecProcessTemplate::lower_into(
        &mut program,
        &mut next_template,
        JobId(7),
        dqc_round,
        profile,
    )
    .unwrap();
    program.set_root(JobId(7), process.root).unwrap();
    (program, process)
}

fn assert_stream_topology(program: &crate::engine_v2::Program, process: &QecProcessTemplate) {
    let NodeTemplate::Retry(root) = program.template(process.root).unwrap() else {
        panic!("QEC root must own an exact retry boundary");
    };
    assert_eq!(root.body, process.segment);
    assert!(root.max_attempts >= 1);

    let NodeTemplate::Fork(segment) = program.template(process.segment).unwrap() else {
        panic!("QEC retry segment must fork its three concurrent streams");
    };
    assert_eq!(
        segment.children,
        vec![
            process.producer_stream,
            process.decoder_stream,
            process.apply_stream,
        ]
    );
    assert_eq!(segment.join, process.join);

    let NodeTemplate::Join(join) = program.template(process.join).unwrap() else {
        panic!("QEC fork must terminate at a join");
    };
    assert_eq!(join.expected_children, 3);

    assert_sequence(
        program,
        process.producer_round,
        &[
            process.dqc_round,
            process.readout,
            process.syndrome_transfer,
        ],
    );
    assert_sequence(
        program,
        process.decoder_window,
        &[process.decode, process.feedback_transfer],
    );
    assert_sequence(
        program,
        process.apply_round,
        &[process.apply, process.commit],
    );
}

fn assert_sequence(
    program: &crate::engine_v2::Program,
    template: TemplateId,
    expected: &[TemplateId],
) {
    let NodeTemplate::Sequence(sequence) = program.template(template).unwrap() else {
        panic!("QEC stream body must be a sequence");
    };
    assert_eq!(sequence.children, expected);
}

fn assert_window(
    program: &crate::engine_v2::Program,
    template: TemplateId,
    body: TemplateId,
    count: u64,
    max_in_flight: u32,
) {
    let NodeTemplate::Window(window) = program.template(template).unwrap() else {
        panic!("QEC stream must be a bounded window");
    };
    assert_eq!(window.body, body);
    assert_eq!(window.count, count);
    assert_eq!(window.max_in_flight, max_in_flight);
}

fn identity(template: TemplateId, iteration: u64, instance: u64) -> LogicalOpId {
    LogicalOpId::new(JobId(7), template, iteration, 0, 0, instance)
}

fn complete(qec: &mut QecStore, program: &crate::engine_v2::Program, identity: &LogicalOpId) {
    let edit = qec
        .plan_phase_completion(program, identity)
        .unwrap()
        .unwrap();
    super::commit_qec(qec, program, &edit);
}

fn admit(
    qec: &mut QecStore,
    program: &crate::engine_v2::Program,
    identity: &LogicalOpId,
    lane: LaneId,
) {
    let edit = qec
        .plan_phase_admission(program, identity, Some(lane))
        .unwrap()
        .unwrap();
    super::commit_qec(qec, program, &edit);
}
