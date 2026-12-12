use crate::engine_v2::scheduler::kernel::{
    admission_epoch_continuation_accepts_for_test, admission_epoch_survivor_validations_for_test,
    admission_order_rebuild_footprint_for_test, candidate_projection_count_for_test,
    reset_admission_epoch_survivor_validations_for_test,
    reset_admission_order_rebuild_footprint_for_test, reset_candidate_projection_count_for_test,
    set_admission_order_continuation_control_for_test,
    set_admission_order_transition_profile_tracking_for_test, ReusableKernelExecution,
    SegmentedBoundaryJournal,
};
use crate::engine_v2::{
    InstanceId, InstanceStatus, Kernel, NodeTemplate, QecBinding, QecBufferBinding, QecProfile,
    ReadyEntry, ResourceClass, ResourceId, RuntimeInstance, SchedulerState, SequenceId, Tick,
    TraceSink, TransitionDelta, WorkAmount,
};

use super::{complete_phase, fixtures, phase_identity};

#[test]
fn qec_changed_domain_admission_epoch_matches_exact_rebuild() {
    struct ContinuationControlReset;

    impl Drop for ContinuationControlReset {
        fn drop(&mut self) {
            set_admission_order_continuation_control_for_test(false);
            set_admission_order_transition_profile_tracking_for_test(true);
        }
    }

    struct Run {
        state: SchedulerState,
        deltas: Vec<TransitionDelta>,
        footprint: [u64; 26],
        candidate_projections: u64,
        survivor_validations: u64,
    }

    fn run(control: bool) -> Run {
        set_admission_order_continuation_control_for_test(control);
        set_admission_order_transition_profile_tracking_for_test(true);
        reset_admission_order_rebuild_footprint_for_test();
        reset_candidate_projection_count_for_test();
        reset_admission_epoch_survivor_validations_for_test();
        let (mut state, _) = fixtures::kernel_state(3);
        let mut execution = ReusableKernelExecution::default();
        let mut journal = SegmentedBoundaryJournal::default();
        let mut deltas = Vec::new();
        let mut terminated = false;
        for _ in 0..4_096 {
            let Some(boundary) = Kernel::peek_next_boundary(&state) else {
                terminated = true;
                break;
            };
            let applied = Kernel::apply_boundary_segmented_reusing(
                &mut state,
                boundary,
                &mut execution,
                &mut journal,
            )
            .unwrap();
            drop(applied);
            deltas.push(journal.merged_for_test(&state).unwrap());
        }
        assert!(terminated, "finite QEC fixture did not terminate");
        state.validate_executable_indexes().unwrap();
        Run {
            state,
            deltas,
            footprint: admission_order_rebuild_footprint_for_test(),
            candidate_projections: candidate_projection_count_for_test(),
            survivor_validations: admission_epoch_survivor_validations_for_test(),
        }
    }

    let _reset = ContinuationControlReset;
    let candidate = run(false);
    let control = run(true);

    assert_eq!(candidate.deltas, control.deltas);
    assert_eq!(
        candidate.state.normalized_signature(),
        control.state.normalized_signature()
    );
    assert_eq!(
        candidate.state.resources.normalized_signature(),
        control.state.resources.normalized_signature()
    );
    assert_eq!(candidate.state.accounting, control.state.accounting);
    assert_eq!(
        candidate.state.trace.retained_records(),
        control.state.trace.retained_records()
    );
    assert!(
        candidate.footprint[24] > 0,
        "the QEC fixture must exercise certified admission-epoch continuation"
    );
    assert_eq!(candidate.footprint[25], 0);
    assert_eq!(candidate.footprint[0], 0);
    assert_eq!(control.footprint[24], 0);
    assert_eq!(control.footprint[25], candidate.footprint[23]);
    assert_eq!(control.footprint[0], candidate.footprint[23]);
    assert!(
        candidate.survivor_validations > 0,
        "QEC edits must validate their job-local ready phase set"
    );
    assert!(
        candidate.candidate_projections <= control.candidate_projections,
        "changed-domain continuation must not add candidate reprojections"
    );
}

#[test]
fn qec_changed_domain_detects_newly_eligible_gated_phase() {
    let (mut before, process) = fixtures::configured_state(3);
    let readout = phase_identity(process.readout, 0, 0, 901);
    let transfer = phase_identity(process.syndrome_transfer, 0, 0, 902);
    for (identity, sequence) in [(readout.clone(), 0), (transfer.clone(), 1)] {
        let instance = RuntimeInstance {
            id: InstanceId(identity.instance),
            template: identity.template,
            identity,
            status: InstanceStatus::Queued,
            remaining_work: WorkAmount::new(1),
        };
        before.instances.0.insert(instance.id, instance.clone());
        before.ready.0.insert(
            instance.id,
            ReadyEntry::new(instance.id, Tick::ZERO, SequenceId(sequence)),
        );
    }
    before.next_queue_sequence = SequenceId(2);
    before.rebuild_executable_indexes_for_setup();
    assert!(before.qec.phase_ready(&before.program, &readout).unwrap());
    assert!(!before.qec.phase_ready(&before.program, &transfer).unwrap());

    let remove_selected = |state: &mut SchedulerState| {
        state.ready.0.remove(&InstanceId(readout.instance));
        state
            .instances
            .0
            .get_mut(&InstanceId(readout.instance))
            .unwrap()
            .status = InstanceStatus::Completed;
        state.rebuild_executable_indexes_for_setup();
    };

    let mut unchanged = before.snapshot_fork_for_test();
    remove_selected(&mut unchanged);
    reset_admission_epoch_survivor_validations_for_test();
    assert!(
        admission_epoch_continuation_accepts_for_test(
            &before,
            &unchanged,
            InstanceId(readout.instance),
            &[process.job],
        )
        .unwrap(),
        "an unchanged gated phase must preserve the certified epoch"
    );
    assert_eq!(admission_epoch_survivor_validations_for_test(), 1);

    let mut changed = before.snapshot_fork_for_test();
    remove_selected(&mut changed);
    complete_phase(
        &mut changed.qec,
        &changed.program,
        process.readout,
        0,
        0,
        readout.instance,
    );
    assert!(changed
        .qec
        .phase_ready(&changed.program, &transfer)
        .unwrap());
    reset_admission_epoch_survivor_validations_for_test();
    assert!(
        !admission_epoch_continuation_accepts_for_test(
            &before,
            &changed,
            InstanceId(readout.instance),
            &[process.job],
        )
        .unwrap(),
        "a previously gated phase becoming eligible must force canonical reconstruction"
    );
    assert_eq!(admission_epoch_survivor_validations_for_test(), 1);
}

#[test]
fn qec_decode_class_tracks_cpu_and_gpu_binding() {
    for decoder_class in [ResourceClass::Cpu, ResourceClass::Gpu] {
        let mut profile = fixtures::profile(3);
        profile.binding = QecBinding::new(
            ResourceId(1),
            "DQC_CTRL_0",
            ResourceId(2),
            "DECODER_0",
            decoder_class,
        )
        .with_buffers(
            QecBufferBinding::new(ResourceId(4), 8),
            QecBufferBinding::new(ResourceId(5), 8),
        );
        let (program, process) = fixtures::lower_process_with_profile(profile);
        let NodeTemplate::Operation(decode) = program.template(process.decode).unwrap() else {
            panic!("QEC decode phase is not an operation")
        };

        assert_eq!(decode.scheduling.resource, decoder_class);
    }
}

#[test]
fn native_decoder_binding_validates_cpu_and_gpu_classes() {
    let gpu_config = fixtures::calibrated_config(2);
    let mut cpu_binding = fixtures::qec_binding();
    cpu_binding.decoder_class = ResourceClass::Cpu;
    assert!(
        QecProfile::from_native(&gpu_config, &fixtures::qec_job(41), cpu_binding.clone(),).is_err()
    );

    let mut cpu_config = gpu_config;
    cpu_config
        .graph
        .nodes
        .iter_mut()
        .find(|node| node.id == cpu_binding.decoder_name)
        .unwrap()
        .base = "CPU".to_string();
    let profile =
        QecProfile::from_native(&cpu_config, &fixtures::qec_job(41), cpu_binding).unwrap();
    let (program, process) = fixtures::lower_process_with_profile(profile);
    let NodeTemplate::Operation(decode) = program.template(process.decode).unwrap() else {
        panic!("QEC decode phase is not an operation")
    };
    assert_eq!(decode.scheduling.resource, ResourceClass::Cpu);
}
