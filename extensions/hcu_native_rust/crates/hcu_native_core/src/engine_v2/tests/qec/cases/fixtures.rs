use std::collections::HashMap;

use serde_json::{json, Value};

use crate::{
    api::{
        NativeConfig, NativeEdgeSpec, NativeGraphSpec, NativeJobSpec, NativeNodeSpec,
        NativePolicyConfig, NativeRuntimeConfig, NativeSimConfig, NativeStageTask,
    },
    engine_v2::{
        BufferOverflowPolicy, CandidateClass, CapacityVector, DurationTick, JobId, NodeTemplate,
        OperationScheduling, OperationTemplate, Program, QecBinding, QecBufferBinding,
        QecCodeGeometry, QecFaultPolicy, QecProcessTemplate, QecProfile, QecStore, QecTiming,
        ResourceClass, ResourceDemand, ResourceEligibility, ResourceId, RouteEndpointId, RouteLink,
        RouteLinkId, ScheduledEvent, SchedulerState, SequenceId, TemplateId, Tick, WorkAmount,
    },
};

fn map(entries: &[(&str, Value)]) -> HashMap<String, Value> {
    entries
        .iter()
        .map(|(key, value)| ((*key).to_string(), value.clone()))
        .collect()
}

fn node(id: &str, base: &str, devices: usize, memory_gb: f64, qubits: i64) -> NativeNodeSpec {
    NativeNodeSpec {
        id: id.to_string(),
        base: base.to_string(),
        num_devices: devices,
        memory_gb,
        qubits,
    }
}

pub(super) fn calibrated_config(rounds: i64) -> NativeConfig {
    let mut runtime = NativeRuntimeConfig::default();
    runtime.qec.enabled = true;
    runtime.qec.model = "full_stage".to_string();
    runtime.qec.rounds = rounds;
    runtime.qec.ctrl_readout_s = 1.25e-6;
    runtime.qec.ctrl_apply_s = 0.75e-6;
    runtime.qec.controller_scale = 1.2;
    runtime.qec.transfer_scale = 1.0;
    runtime.qec.decode_scale = 0.8;
    runtime.qec.decode_batch_syndromes = 4;
    runtime.qec.decoder = "neural_gnn".to_string();
    runtime.qec.neural_model_load_s = 4.0e-6;
    runtime.qec.calibrated_decode_intercept_s = 2.0e-6;
    runtime.qec.calibrated_decode_distance_exp = 1.1;
    runtime.qec.calibrated_decode_rounds_exp = 0.5;
    runtime.qec.calibrated_decode_batch_exp = 0.25;
    runtime.qec.calibrated_decode_physical_error_exp = 0.1;
    runtime.qec.calibrated_add_neural_model_load = true;
    runtime.qec.physical_error = 0.003;
    runtime.qec.code_family = "rotated_surface".to_string();
    runtime.qec.code_distance = 7;
    runtime.qec.syndrome_bits_per_check = 1.0;
    runtime.qec.feedback_bits_per_data_qubit = 2.0;

    NativeConfig {
        schema_version: 7,
        graph: NativeGraphSpec {
            nodes: vec![
                node("DQC_0", "DQC", 1, 0.0, 127),
                node("DQC_CTRL_0", "DQC_CTRL", 2, 8.0, 0),
                node("GPU_0", "GPU", 4, 80.0, 0),
            ],
            edges: vec![
                NativeEdgeSpec {
                    src: "DQC_CTRL_0".to_string(),
                    dst: "GPU_0".to_string(),
                    latency_s: 2.0e-6,
                    bandwidth_bps: 32_000_000_000.0,
                },
                NativeEdgeSpec {
                    src: "GPU_0".to_string(),
                    dst: "DQC_CTRL_0".to_string(),
                    latency_s: 2.5e-6,
                    bandwidth_bps: 28_000_000_000.0,
                },
            ],
        },
        sim: NativeSimConfig {
            horizon_s: 1.0,
            seed: 17,
            dqc_allocation_mode: "monolithic_exclusive".to_string(),
            dqc_partition_count: 1,
            dqc_partition_qubits: 0,
        },
        policy: NativePolicyConfig {
            name: "fifo".to_string(),
            params: HashMap::new(),
        },
        runtime,
        metadata: HashMap::new(),
    }
}

pub(super) fn qec_job(job_id: i64) -> NativeJobSpec {
    NativeJobSpec {
        job_id,
        arrive_time_s: 0.0,
        workload: "qec_acceptance".to_string(),
        tasks: vec![NativeStageTask {
            stage: "DQC".to_string(),
            device: "DQC_0".to_string(),
            duration_s: 70.0e-6,
            mem_gb: 0.0,
            qubits: 13,
            payload_bytes: 0,
            stage_id: 12,
            device_base_id: 6,
            meta: map(&[("qec_rounds", json!(7))]),
        }],
        meta: map(&[
            ("dqc_logical_qubits", json!(13)),
            ("dqc_num_circuits", json!(1)),
            ("dqc_shots", json!(1)),
            ("dqc_circuit_len_us", json!(70.0)),
        ]),
        quality_load_shedding: None,
    }
}

pub(super) fn qec_binding() -> QecBinding {
    QecBinding::new(
        ResourceId(1),
        "DQC_CTRL_0",
        ResourceId(2),
        "GPU_0",
        ResourceClass::Gpu,
    )
    .with_buffers(
        QecBufferBinding::new(ResourceId(4), 8),
        QecBufferBinding::new(ResourceId(5), 8),
    )
}

pub(super) fn profile(rounds: u64) -> QecProfile {
    QecProfile {
        source_ordinal: 0,
        rounds,
        binding: qec_binding(),
        timing: QecTiming {
            readout: DurationTick::new(10).unwrap(),
            syndrome_transfer: DurationTick::new(20).unwrap(),
            decode_first: DurationTick::new(50).unwrap(),
            decode_steady: DurationTick::new(30).unwrap(),
            feedback_transfer: DurationTick::new(25).unwrap(),
            apply: DurationTick::new(15).unwrap(),
            commit: DurationTick::ZERO,
        },
        window: crate::engine_v2::WindowPolicy::new(1, 1, 0).unwrap(),
        parallel_windows: 1,
        syndrome_bytes: 32,
        feedback_bytes: 64,
        fault_policy: QecFaultPolicy::default(),
        code: QecCodeGeometry {
            family: "surface_rotated".to_string(),
            distance: 7,
            data_qubits: 85,
            checks: 84,
        },
    }
}

pub(super) fn dqc_round_program() -> (Program, TemplateId) {
    let mut program = Program::new();
    let template = TemplateId(1);
    program
        .insert(
            template,
            NodeTemplate::Operation(
                OperationTemplate::new("DQC", WorkAmount::new(100)).with_scheduling(
                    OperationScheduling {
                        demands: vec![ResourceDemand::new(
                            ResourceId(0),
                            CapacityVector::new(0, 0, 0, 0, 13),
                        )],
                        eligibility: ResourceEligibility::Exact(ResourceId(0)),
                        duration: DurationTick::new(100).unwrap(),
                        resource: ResourceClass::Dqc,
                        class: CandidateClass::Regular,
                        task_device_workload: DurationTick::new(100).unwrap(),
                        ..OperationScheduling::default()
                    },
                ),
            ),
        )
        .unwrap();
    (program, template)
}

pub(super) fn lower_process(rounds: u64) -> (Program, QecProcessTemplate) {
    lower_process_with_profile(profile(rounds))
}

pub(super) fn lower_process_with_profile(profile: QecProfile) -> (Program, QecProcessTemplate) {
    let (mut program, dqc_round) = dqc_round_program();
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

pub(super) fn configured_state(rounds: u64) -> (SchedulerState, QecProcessTemplate) {
    configured_state_with_profile(profile(rounds), 1)
}

pub(super) fn configured_state_with_profile(
    profile: QecProfile,
    decoder_lanes: u16,
) -> (SchedulerState, QecProcessTemplate) {
    let (program, process) = lower_process_with_profile(profile);
    let qec = QecStore::from_program(&program).unwrap();
    let mut state = SchedulerState {
        program,
        qec,
        ..SchedulerState::default()
    };
    state
        .resources
        .insert_capacity(ResourceId(0), CapacityVector::new(0, 0, 0, 0, 13))
        .unwrap();
    state
        .resources
        .insert_replicated(process.profile.binding.controller, 1)
        .unwrap();
    state
        .resources
        .insert_replicated(process.profile.binding.decoder, decoder_lanes)
        .unwrap();
    for buffer in [
        process.profile.binding.syndrome_buffer,
        process.profile.binding.feedback_buffer,
    ]
    .into_iter()
    .flatten()
    {
        state
            .resources
            .insert_buffer(
                buffer.resource,
                usize::try_from(buffer.capacity_tokens).unwrap(),
                BufferOverflowPolicy::Backpressure,
            )
            .unwrap();
    }
    state
        .resources
        .insert_route(
            ResourceId(3),
            1,
            vec![
                RouteLink::new(
                    RouteLinkId(1),
                    RouteEndpointId(process.profile.binding.controller.0),
                    RouteEndpointId(process.profile.binding.decoder.0),
                    CapacityVector::new(0, 0, 0, 1024, 0),
                ),
                RouteLink::new(
                    RouteLinkId(2),
                    RouteEndpointId(process.profile.binding.decoder.0),
                    RouteEndpointId(process.profile.binding.controller.0),
                    CapacityVector::new(0, 0, 0, 1024, 0),
                ),
            ],
        )
        .unwrap();
    (state, process)
}

pub(super) fn kernel_state(rounds: u64) -> (SchedulerState, QecProcessTemplate) {
    kernel_state_with_profile(profile(rounds), 1)
}

pub(super) fn kernel_state_with_profile(
    profile: QecProfile,
    decoder_lanes: u16,
) -> (SchedulerState, QecProcessTemplate) {
    let (mut state, process) = configured_state_with_profile(profile, decoder_lanes);
    state.events.push(ScheduledEvent::new(
        Tick::ZERO,
        SequenceId(0),
        crate::engine_v2::EventPayload::Arrive(process.job),
    ));
    state.next_sequence = SequenceId(1);
    (state, process)
}
