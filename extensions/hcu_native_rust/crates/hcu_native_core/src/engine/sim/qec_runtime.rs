use super::*;
use crate::engine::qec::types::{
    CanonicalQecSegmentPlan, QecCase, QecIntervalScope, QecOpKind, QecProtectedSegment,
    QecResourceBinding, QecSegmentKey, QecTimingProfile,
};

impl Engine {
    pub(super) fn qec_is_pipelined(&self) -> bool {
        self.config.runtime.qec.enabled
            && self
                .config
                .runtime
                .qec
                .mode
                .trim()
                .eq_ignore_ascii_case("pipelined")
    }

    pub(super) fn qec_drain_priority_bonus(&self, job_id: i64, task: &NativeStageTask) -> f64 {
        if !self.qec_is_pipelined() || !Self::is_qec_drain_stage(&task.stage) {
            return 0.0;
        }
        let pending = self
            .qec_states
            .get(&job_id)
            .map(|state| state.pending)
            .unwrap_or(0);
        let over = (pending - self.config.runtime.qec.backlog_limit).max(0);
        if over > 0 {
            self.policy_param_f64("stall_weight", 10.0) * (over as f64)
        } else {
            0.0
        }
    }

    pub(super) fn qec_work_drain_priority_bonus(&self, job_id: i64, work: &QecWork) -> f64 {
        if !self.qec_is_pipelined()
            || !matches!(
                work.op,
                QecOpKind::SyndromeTx
                    | QecOpKind::Decode
                    | QecOpKind::FeedbackTx
                    | QecOpKind::CtrlApply
            )
        {
            return 0.0;
        }
        let pending = self
            .qec_states
            .get(&job_id)
            .map(|state| state.pending)
            .unwrap_or(0);
        let over = (pending - self.config.runtime.qec.backlog_limit).max(0);
        if over > 0 {
            self.policy_param_f64("stall_weight", 10.0) * (over as f64)
        } else {
            0.0
        }
    }

    pub(super) fn qec_is_full_stage(&self) -> bool {
        self.config.runtime.qec.enabled
            && self
                .config
                .runtime
                .qec
                .model
                .trim()
                .eq_ignore_ascii_case("full_stage")
    }

    pub(super) fn qec_decode_device(&self) -> String {
        if self
            .config
            .runtime
            .qec
            .compute_mode
            .trim()
            .eq_ignore_ascii_case("dedicated")
        {
            self.first_device_by_base("QEC_DEDICATED")
        } else {
            self.find_device(&self.config.runtime.qec.decode_device)
        }
        .or_else(|| self.first_device_by_base("GPU"))
        .or_else(|| self.first_device_by_base("CPU"))
        .unwrap_or_else(|| "CPU".to_string())
    }

    pub(super) fn qec_decode_device_for_ctrl(&self, ctrl: &str) -> String {
        if self
            .config
            .runtime
            .qec
            .decode_device
            .trim()
            .eq_ignore_ascii_case("DQC_CTRL")
        {
            ctrl.to_string()
        } else {
            self.qec_decode_device()
        }
    }

    pub(super) fn qec_segment_key(job_id: i64, task_idx: usize) -> String {
        QecSegmentKey::new(job_id, task_idx, 0).stable_string()
    }

    pub(super) fn qec_record_segment_start_boundary(
        &mut self,
        job_id: i64,
        task_idx: usize,
        first_round_done_s: f64,
    ) {
        self.qec_start_s
            .entry(Self::qec_segment_key(job_id, task_idx))
            .or_insert(first_round_done_s.max(0.0));
    }

    pub(super) fn qec_record_segment_final_apply_boundary(
        &mut self,
        job_id: i64,
        task_idx: usize,
        final_apply_s: f64,
    ) {
        self.qec_final_apply_s.insert(
            Self::qec_segment_key(job_id, task_idx),
            final_apply_s.max(0.0),
        );
    }

    pub(super) fn qec_ensure_state_for_exec(
        &mut self,
        job_id: i64,
        total_exec_s: f64,
        boundary: Option<(usize, f64, QecResourceBinding)>,
    ) {
        if !self.qec_is_full_stage() {
            return;
        }
        let active_exec_total = self
            .qec_job_params
            .get(&job_id)
            .map(|p| p.active_exec_total_s)
            .unwrap_or(total_exec_s.max(0.0))
            .max(0.0);
        let protected_exec_total = self.qec_protected_exec_s_for_job(job_id, active_exec_total);
        if let Some(state) = self.qec_states.get(&job_id) {
            if !state.is_drained() {
                return;
            }
        }
        if self
            .qec_states
            .get(&job_id)
            .map(|state| state.is_drained())
            .unwrap_or(false)
        {
            self.qec_states.remove(&job_id);
        }
        if self.qec_states.contains_key(&job_id) {
            return;
        }
        let rounds = self.qec_derived_rounds(protected_exec_total);
        let round_exec_s = protected_exec_total / (rounds as f64);
        self.qec_typed_path_used = true;
        self.inc_qec_debug_counter("qec_segments_seen");
        self.inc_qec_debug_counter("qec_segments_explicit");
        self.add_qec_debug_counter("qec_rounds_total", rounds as u64);
        if let Some((task_idx, segment_start_s, _)) = &boundary {
            self.qec_record_segment_start_boundary(
                job_id,
                *task_idx,
                *segment_start_s + round_exec_s,
            );
        }
        let resources = boundary
            .map(|(_, _, resources)| resources)
            .unwrap_or_else(|| QecResourceBinding {
                dqc: String::new(),
                ctrl: String::new(),
                decode: String::new(),
                syndrome_link: String::new(),
                feedback_link: String::new(),
            });
        let decode_starts_warm = self
            .qec_job_params
            .get(&job_id)
            .map(|params| {
                self.config
                    .runtime
                    .qec
                    .decoder
                    .trim()
                    .starts_with("neural_")
                    && (params.decode_first_s - params.decode_steady_s).abs() <= 1.0e-15
            })
            .unwrap_or(false);
        self.qec_states.insert(
            job_id,
            QecJobState {
                total_rounds: rounds,
                round_exec_s,
                dqc_device: resources.dqc,
                ctrl_device: resources.ctrl,
                decode_device: resources.decode,
                syndrome_link: resources.syndrome_link,
                feedback_link: resources.feedback_link,
                rounds_done: 0,
                pending: 0,
                wait_round: false,
                wait_final: false,
                decode_runs: 0,
                decode_warm: decode_starts_warm,
            },
        );
    }

    pub(super) fn qec_pipeline_idx(task_idx: usize, task: &NativeStageTask) -> usize {
        task.meta
            .get("qec_pipeline_idx")
            .and_then(|v| v.as_u64())
            .map(|v| v as usize)
            .unwrap_or(task_idx)
    }

    pub(super) fn qec_context_values(
        &self,
        job_id: i64,
        task_idx: usize,
        task: &NativeStageTask,
    ) -> (usize, String, i64) {
        let pipeline_idx = Self::qec_pipeline_idx(task_idx, task);
        let dqc_device = self
            .task_bound_device
            .get(&(job_id, task_idx))
            .cloned()
            .unwrap_or_else(|| Self::qec_dqc_device(task));
        let dqc_qubits = Self::qec_dqc_qubits(task);
        (pipeline_idx, dqc_device, dqc_qubits)
    }

    pub(super) fn qec_dqc_device(task: &NativeStageTask) -> String {
        task.meta
            .get("qec_dqc_device")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| task.device.clone())
    }

    pub(super) fn qec_dqc_qubits(task: &NativeStageTask) -> i64 {
        task.meta
            .get("qec_dqc_qubits")
            .and_then(|v| v.as_i64())
            .unwrap_or(task.qubits)
    }

    pub(super) fn qec_ctrl_device_for_pipeline(
        &self,
        job_id: i64,
        pipeline_idx: usize,
        dqc_fallback: &str,
    ) -> String {
        if let Some(job) = self.jobs_by_id.get(&job_id) {
            for idx in (pipeline_idx + 1)..job.tasks.len() {
                let t = &job.tasks[idx];
                if t.stage == "DQC_CTRL_READOUT" {
                    return t.device.clone();
                }
            }
            if let Some(ctrl) = job
                .meta
                .get("dqc_ctrl_node")
                .and_then(|value| value.as_str())
                .filter(|name| self.resources.get(*name).is_some())
            {
                return ctrl.to_string();
            }
        }
        self.first_device_by_base("DQC_CTRL")
            .unwrap_or_else(|| dqc_fallback.to_string())
    }

    pub(super) fn qec_syndrome_bytes_for_job(&self, job_id: i64) -> i64 {
        self.qec_job_params
            .get(&job_id)
            .map(|p| p.syndrome_bytes)
            .unwrap_or(self.config.runtime.qec.syndrome_bytes.max(0))
            .max(0)
    }

    pub(super) fn qec_feedback_bytes_for_job(&self, job_id: i64) -> i64 {
        self.qec_job_params
            .get(&job_id)
            .map(|p| p.feedback_bytes)
            .unwrap_or(self.config.runtime.qec.feedback_bytes.max(0))
            .max(0)
    }

    pub(super) fn qec_interval_scope_for_task(
        &self,
        job_id: i64,
        _task: &NativeStageTask,
    ) -> QecIntervalScope {
        if let Some(params) = self.qec_job_params.get(&job_id) {
            return params.interval_scope;
        }
        QecIntervalScope::from_str(&self.config.runtime.qec.interval_scope)
            .unwrap_or(QecIntervalScope::Stage)
    }

    pub(super) fn qec_canonical_protected_segment_from_binding(
        &self,
        job_id: i64,
        task_idx: usize,
        protected_s: f64,
        rounds: u64,
        round_s: f64,
        resources: QecResourceBinding,
        interval_scope: QecIntervalScope,
    ) -> QecProtectedSegment {
        let syndrome_bytes = self.qec_syndrome_bytes_for_job(job_id);
        let feedback_bytes = self.qec_feedback_bytes_for_job(job_id);
        let segment_key = QecSegmentKey::new(job_id, task_idx, 0);
        let backlog_limit = self.config.runtime.qec.backlog_limit.max(0);
        let cache_key = if self.qec_grounding_metadata().is_some() {
            Some(self.qec_grounded_timing_cache_key(
                segment_key,
                protected_s,
                rounds,
                round_s,
                &resources,
                syndrome_bytes,
                feedback_bytes,
                interval_scope,
            ))
        } else {
            None
        };
        if let Some(key) = cache_key.as_ref() {
            if let Some(timing) = self.qec_grounded_timing_cache.borrow().get(key).cloned() {
                return QecProtectedSegment {
                    key: segment_key,
                    qec_case: QecCase::infer(&resources, backlog_limit, rounds),
                    interval_scope,
                    protected_interval_s: protected_s.max(0.0),
                    rounds,
                    round_exec_s: round_s.max(0.0),
                    resources,
                    timing,
                    syndrome_bytes,
                    feedback_bytes,
                    backlog_limit,
                };
            }
        }
        let transfer_scale = self.config.runtime.qec.transfer_scale.max(0.0);
        let controller_scale = self.config.runtime.qec.controller_scale.max(0.0);
        let syndrome_tx_base_s =
            self.route_time_s(&resources.ctrl, &resources.decode, syndrome_bytes, 0.0)
                * transfer_scale;
        let feedback_tx_base_s =
            self.route_time_s(&resources.decode, &resources.ctrl, feedback_bytes, 0.0)
                * transfer_scale;
        let syndrome_tx_s = self.qec_grounded_qec_duration_s(
            segment_key,
            "QEC_SYNDROME_TX",
            &resources.syndrome_link,
            syndrome_tx_base_s,
            syndrome_bytes,
            &resources.ctrl,
            &resources.decode,
        );
        let feedback_tx_s = self.qec_grounded_qec_duration_s(
            segment_key,
            "QEC_FEEDBACK_TX",
            &resources.feedback_link,
            feedback_tx_base_s,
            feedback_bytes,
            &resources.decode,
            &resources.ctrl,
        );
        let (decode_first_base_s, decode_steady_base_s) = self.qec_decode_profile_values(job_id);
        let decode_first_s = self.qec_grounded_qec_duration_s(
            segment_key,
            "QEC_DECODE",
            &resources.decode,
            decode_first_base_s,
            0,
            &resources.decode,
            &resources.decode,
        );
        let decode_steady_s = self.qec_grounded_qec_duration_s(
            segment_key,
            "QEC_DECODE",
            &resources.decode,
            decode_steady_base_s,
            0,
            &resources.decode,
            &resources.decode,
        );
        let readout_s = self.qec_grounded_qec_duration_s(
            segment_key,
            "QEC_READOUT",
            &resources.ctrl,
            self.config.runtime.qec.ctrl_readout_s.max(0.0) * controller_scale,
            0,
            &resources.ctrl,
            &resources.ctrl,
        );
        let apply_s = self.qec_grounded_qec_duration_s(
            segment_key,
            "QEC_CTRL_APPLY",
            &resources.ctrl,
            self.config.runtime.qec.ctrl_apply_s.max(0.0) * controller_scale,
            0,
            &resources.ctrl,
            &resources.ctrl,
        );
        let timing = QecTimingProfile {
            syndrome_tx_s,
            feedback_tx_s,
            readout_s,
            apply_s,
            decode_first_s,
            decode_steady_s,
        };
        if let Some(key) = cache_key {
            self.qec_grounded_timing_cache
                .borrow_mut()
                .insert(key, timing.clone());
        }
        QecProtectedSegment {
            key: segment_key,
            qec_case: QecCase::infer(&resources, backlog_limit, rounds),
            interval_scope,
            protected_interval_s: protected_s.max(0.0),
            rounds,
            round_exec_s: round_s.max(0.0),
            resources,
            timing,
            syndrome_bytes,
            feedback_bytes,
            backlog_limit,
        }
    }

    pub(super) fn qec_canonical_segment_plan(
        &self,
        job_id: i64,
        task_idx: usize,
        task: &NativeStageTask,
        nominal_s: f64,
    ) -> CanonicalQecSegmentPlan {
        let nominal = nominal_s.max(0.0);
        let active_exec_total = self
            .qec_job_params
            .get(&job_id)
            .map(|p| p.active_exec_total_s)
            .unwrap_or(nominal)
            .max(0.0);
        let protected_s = self
            .qec_job_params
            .get(&job_id)
            .map(|p| p.protected_interval_s)
            .filter(|value| *value > 0.0)
            .unwrap_or_else(|| self.qec_protected_exec_s_for_job(job_id, active_exec_total))
            .max(0.0);
        let (pipeline_idx, dqc_device, dqc_qubits) =
            self.qec_context_values(job_id, task_idx, task);
        let rounds = self.qec_derived_rounds(protected_s).max(1) as u64;
        let round_s = if rounds > 0 {
            protected_s / (rounds as f64)
        } else {
            protected_s
        }
        .max(0.0);
        let ctrl = self.qec_ctrl_device_for_pipeline(job_id, pipeline_idx, &dqc_device);
        let decode = self.qec_decode_device_for_ctrl(&ctrl);
        let resources = QecResourceBinding {
            dqc: dqc_device.clone(),
            ctrl,
            decode: decode.clone(),
            syndrome_link: decode.clone(),
            feedback_link: decode,
        };
        let segment = self.qec_canonical_protected_segment_from_binding(
            job_id,
            pipeline_idx,
            protected_s,
            rounds,
            round_s,
            resources.clone(),
            self.qec_interval_scope_for_task(job_id, task),
        );
        CanonicalQecSegmentPlan {
            protected_s,
            rounds,
            round_s,
            pipeline_idx,
            dqc_device,
            dqc_qubits,
            resources,
            segment,
        }
    }

    fn qec_grounded_timing_cache_key(
        &self,
        segment_key: QecSegmentKey,
        protected_s: f64,
        rounds: u64,
        round_s: f64,
        resources: &QecResourceBinding,
        syndrome_bytes: i64,
        feedback_bytes: i64,
        interval_scope: QecIntervalScope,
    ) -> String {
        let decode_warm = self
            .qec_states
            .get(&segment_key.job_id)
            .map(|state| state.decode_warm)
            .unwrap_or(false);
        format!(
            "{}|scope={}|protected={:016x}|rounds={}|round={:016x}|dqc={}|ctrl={}|decode={}|synlink={}|fblink={}|synbytes={}|fbbytes={}|warm={}",
            segment_key.stable_string(),
            interval_scope.as_str(),
            protected_s.max(0.0).to_bits(),
            rounds,
            round_s.max(0.0).to_bits(),
            resources.dqc,
            resources.ctrl,
            resources.decode,
            resources.syndrome_link,
            resources.feedback_link,
            syndrome_bytes.max(0),
            feedback_bytes.max(0),
            decode_warm,
        )
    }

    pub(super) fn qec_work_for_segment_op(
        &mut self,
        segment: &QecProtectedSegment,
        dqc_qubits: i64,
        op: QecOpKind,
    ) -> QecWork {
        let device = segment.resources.resource_for(op).to_string();
        let (duration_s, payload_bytes, qubits) = match op {
            QecOpKind::Readout => (segment.timing.readout_s, 0, 0),
            QecOpKind::SyndromeTx => (segment.timing.syndrome_tx_s, segment.syndrome_bytes, 0),
            QecOpKind::Decode => (self.qec_decode_duration_for_segment(segment), 0, 0),
            QecOpKind::FeedbackTx => (segment.timing.feedback_tx_s, segment.feedback_bytes, 0),
            QecOpKind::CtrlApply => (segment.timing.apply_s, 0, 0),
            QecOpKind::DqcRound => (segment.round_exec_s, 0, dqc_qubits.max(0)),
        };
        QecWork {
            segment_key: segment.key,
            op,
            pipeline_idx: segment.key.task_id,
            dqc_device: segment.resources.dqc.clone(),
            dqc_qubits,
            device: device.clone(),
            duration_s: duration_s.max(0.0),
            mem_gb: 0.0,
            qubits,
            payload_bytes: payload_bytes.max(0),
            device_base_id: self.device_base_id_for(&device),
        }
    }

    fn qec_decode_duration_for_segment(&mut self, segment: &QecProtectedSegment) -> f64 {
        if let Some(state) = self.qec_states.get_mut(&segment.key.job_id) {
            let decode = if state.decode_warm {
                segment.timing.decode_steady_s
            } else {
                segment.timing.decode_first_s
            };
            state.decode_warm = true;
            state.decode_runs += 1;
            return decode.max(0.0);
        }
        self.inc_qec_debug_counter("qec_decode_missing_canonical_state");
        segment.timing.decode_first_s.max(0.0)
    }

    fn qec_grounding_metadata(&self) -> Option<&serde_json::Value> {
        let grounding = self.config.metadata.get("grounding")?;
        if grounding
            .get("enabled")
            .and_then(|value| value.as_bool())
            .unwrap_or(false)
        {
            Some(grounding)
        } else {
            None
        }
    }

    fn qec_grounding_seed(&self, grounding: &serde_json::Value) -> i64 {
        grounding
            .get("seed")
            .and_then(|value| value.as_i64())
            .unwrap_or(self.config.sim.seed as i64)
    }

    fn qec_grounding_profile_id_for_stage(
        grounding: &serde_json::Value,
        map_name: &str,
        stage: &str,
    ) -> Option<String> {
        grounding
            .get(map_name)
            .and_then(|value| value.as_object())
            .and_then(|map| map.get(stage))
            .and_then(|value| value.as_str())
            .map(|value| value.to_string())
    }

    fn qec_grounding_profile_id_for_resource(
        grounding: &serde_json::Value,
        map_name: &str,
        resource: &str,
    ) -> Option<String> {
        grounding
            .get(map_name)
            .and_then(|value| value.as_object())
            .and_then(|map| map.get(resource))
            .and_then(|value| value.as_str())
            .map(|value| value.to_string())
    }

    fn qec_grounding_profile(
        grounding: &serde_json::Value,
        profiles_name: &str,
        profile_id: &str,
    ) -> Option<serde_json::Value> {
        grounding
            .get(profiles_name)
            .and_then(|value| value.as_object())
            .and_then(|map| map.get(profile_id))
            .cloned()
    }

    fn qec_profile_f64(profile: &serde_json::Value, key: &str, default: f64) -> f64 {
        profile
            .get(key)
            .and_then(|value| value.as_f64())
            .filter(|value| value.is_finite())
            .unwrap_or(default)
    }

    fn qec_profile_str<'a>(profile: &'a serde_json::Value, key: &str, default: &'a str) -> &'a str {
        profile
            .get(key)
            .and_then(|value| value.as_str())
            .unwrap_or(default)
    }

    fn qec_grounding_default_link_profile_id(stage: &str, src: &str, dst: &str) -> Option<String> {
        let src_u = src.to_ascii_uppercase();
        let dst_u = dst.to_ascii_uppercase();
        if dst_u.contains("GPU") && !src_u.contains("GPU") {
            Some("gpu_pcie_h2d_literature_prior_v1".to_string())
        } else if src_u.contains("GPU") && !dst_u.contains("GPU") {
            Some("gpu_pcie_d2h_literature_prior_v1".to_string())
        } else if src_u.contains("GPU") && dst_u.contains("GPU") {
            Some("gpu_nvlink_p2p_literature_prior_v1".to_string())
        } else if matches!(stage, "SEND_QA" | "RECV_QA" | "SEND_DQC" | "RECV_DQC") {
            Some("nvqlink_callback_literature_prior_v1".to_string())
        } else {
            None
        }
    }

    fn qec_grounding_uniform(seed: i64, parts: &[String], salt: &str) -> f64 {
        let mut hash: u64 = 0xcbf29ce484222325;
        fn update(hash: &mut u64, bytes: &[u8]) {
            for byte in bytes {
                *hash ^= *byte as u64;
                *hash = hash.wrapping_mul(0x100000001b3);
            }
        }
        update(&mut hash, format!("seed={}", seed).as_bytes());
        update(&mut hash, b"|");
        for part in parts {
            update(&mut hash, part.as_bytes());
            update(&mut hash, b"|");
        }
        update(&mut hash, format!("salt={}", salt).as_bytes());
        (hash as f64) / ((u64::MAX as f64) + 1.0)
    }

    fn qec_grounded_qec_duration_s(
        &self,
        segment_key: QecSegmentKey,
        stage: &str,
        resource: &str,
        base_duration_s: f64,
        payload_bytes: i64,
        src: &str,
        dst: &str,
    ) -> f64 {
        let Some(grounding) = self.qec_grounding_metadata().cloned() else {
            return base_duration_s.max(0.0);
        };
        let seed = self.qec_grounding_seed(&grounding);
        let mut duration = base_duration_s.max(0.0);
        let parts = vec![
            format!("job={}", segment_key.job_id),
            format!("segment={}", segment_key.stable_string()),
            format!("stage={}", stage),
            format!("resource={}", resource),
            format!("src={}", src),
            format!("dst={}", dst),
            format!("payload={}", payload_bytes.max(0)),
        ];

        let link_profile_id =
            Self::qec_grounding_profile_id_for_stage(&grounding, "link_profile_by_stage", stage)
                .or_else(|| Self::qec_grounding_default_link_profile_id(stage, src, dst));
        if let Some(profile_id) = link_profile_id {
            if let Some(profile) =
                Self::qec_grounding_profile(&grounding, "link_profiles", &profile_id)
            {
                let jitter_fraction =
                    Self::qec_profile_f64(&profile, "jitter_fraction", 0.0).max(0.0);
                let normal_u = Self::qec_grounding_uniform(seed, &parts, "link_normal");
                duration += base_duration_s.max(0.0) * jitter_fraction * normal_u;

                let tail_probability =
                    Self::qec_profile_f64(&profile, "tail_probability", 0.0).clamp(0.0, 1.0);
                if Self::qec_grounding_uniform(seed, &parts, "link_tail_event") < tail_probability {
                    let exp_u = Self::qec_grounding_uniform(seed, &parts, "link_tail_size")
                        .min(1.0 - 1.0e-15);
                    let tail_cap = Self::qec_profile_f64(&profile, "tail_cap", 8.0).max(0.0);
                    let tail_multiplier =
                        Self::qec_profile_f64(&profile, "tail_multiplier", 1.0).max(0.0);
                    duration += base_duration_s.max(0.0)
                        * tail_multiplier
                        * (-(1.0 - exp_u).ln()).min(tail_cap);
                }

                let retry_probability =
                    Self::qec_profile_f64(&profile, "retry_probability", 0.0).clamp(0.0, 1.0);
                if Self::qec_grounding_uniform(seed, &parts, "link_retry") < retry_probability {
                    duration += Self::qec_profile_f64(&profile, "retry_delay_base_s", 0.0).max(0.0);
                }
                duration +=
                    Self::qec_profile_f64(&profile, "registration_overhead_s", 0.0).max(0.0);
                duration += Self::qec_profile_f64(&profile, "callback_marshal_s", 0.0).max(0.0);
                duration += Self::qec_profile_f64(&profile, "callback_unmarshal_s", 0.0).max(0.0);
            }
        }

        let machine_profile_id =
            Self::qec_grounding_profile_id_for_stage(&grounding, "machine_profile_by_stage", stage)
                .or_else(|| {
                    Self::qec_grounding_profile_id_for_resource(
                        &grounding,
                        "machine_profile_by_resource",
                        resource,
                    )
                });
        if let Some(profile_id) = machine_profile_id {
            if let Some(profile) =
                Self::qec_grounding_profile(&grounding, "machine_profiles", &profile_id)
            {
                let model =
                    Self::qec_profile_str(&profile, "model_kind", "piecewise_slowdown_interval");
                let mut multiplier = 1.0;
                let mut additive =
                    Self::qec_profile_f64(&profile, "additive_delay_s", 0.0).max(0.0);
                if model == "fixed_multiplier" {
                    multiplier =
                        Self::qec_profile_f64(&profile, "duration_multiplier", 1.0).max(0.0);
                } else if model == "metadata_only" {
                    additive = 0.0;
                } else {
                    let probability = Self::qec_profile_f64(&profile, "slowdown_probability", 0.0)
                        .clamp(0.0, 1.0);
                    if Self::qec_grounding_uniform(seed, &parts, "machine_active") < probability {
                        let strength =
                            Self::qec_profile_f64(&profile, "slowdown_strength", 0.0).max(0.0);
                        let u = Self::qec_grounding_uniform(seed, &parts, "machine_strength");
                        multiplier = 1.0 + strength * u;
                    } else {
                        additive = 0.0;
                    }
                }
                duration = duration * multiplier + additive;
            }
        }

        let fault_profile_id =
            Self::qec_grounding_profile_id_for_stage(&grounding, "fault_profile_by_stage", stage)
                .or_else(|| {
                    Self::qec_grounding_profile_id_for_resource(
                        &grounding,
                        "fault_profile_by_resource",
                        resource,
                    )
                });
        if let Some(profile_id) = fault_profile_id {
            if let Some(profile) =
                Self::qec_grounding_profile(&grounding, "fault_profiles", &profile_id)
            {
                let probability = if profile.get("hazard_probability").is_some() {
                    Self::qec_profile_f64(&profile, "hazard_probability", 0.0).clamp(0.0, 1.0)
                } else {
                    let rate_h =
                        Self::qec_profile_f64(&profile, "hazard_rate_per_resource_hour", 0.0)
                            .max(0.0);
                    1.0 - (-(rate_h / 3600.0) * duration.max(1.0e-12)).exp()
                };
                let event_salt = format!("fault:{}", profile_id);
                let action = Self::qec_profile_str(&profile, "default_action", "annotate");
                if Self::qec_grounding_uniform(seed, &parts, &event_salt) < probability
                    && action == "retry"
                {
                    duration += Self::qec_profile_f64(&profile, "fault_delay_s", 0.0).max(0.0);
                }
            }
        }

        duration.max(0.0)
    }

    pub(super) fn qec_expected_grounded_qec_duration_s(
        &self,
        stage: &str,
        resource: &str,
        base_duration_s: f64,
        _payload_bytes: i64,
        src: &str,
        dst: &str,
    ) -> f64 {
        let Some(grounding) = self.qec_grounding_metadata().cloned() else {
            return base_duration_s.max(0.0);
        };
        let mut duration = base_duration_s.max(0.0);

        let link_profile_id =
            Self::qec_grounding_profile_id_for_stage(&grounding, "link_profile_by_stage", stage)
                .or_else(|| Self::qec_grounding_default_link_profile_id(stage, src, dst));
        if let Some(profile_id) = link_profile_id {
            if let Some(profile) =
                Self::qec_grounding_profile(&grounding, "link_profiles", &profile_id)
            {
                let jitter_fraction =
                    Self::qec_profile_f64(&profile, "jitter_fraction", 0.0).max(0.0);
                duration += base_duration_s.max(0.0) * jitter_fraction * 0.5;

                let tail_probability =
                    Self::qec_profile_f64(&profile, "tail_probability", 0.0).clamp(0.0, 1.0);
                let tail_cap = Self::qec_profile_f64(&profile, "tail_cap", 8.0).max(0.0);
                let tail_multiplier =
                    Self::qec_profile_f64(&profile, "tail_multiplier", 1.0).max(0.0);
                duration += base_duration_s.max(0.0)
                    * tail_probability
                    * tail_multiplier
                    * (1.0 - (-tail_cap).exp());

                let retry_probability =
                    Self::qec_profile_f64(&profile, "retry_probability", 0.0).clamp(0.0, 1.0);
                duration += retry_probability
                    * Self::qec_profile_f64(&profile, "retry_delay_base_s", 0.0).max(0.0);
                duration +=
                    Self::qec_profile_f64(&profile, "registration_overhead_s", 0.0).max(0.0);
                duration += Self::qec_profile_f64(&profile, "callback_marshal_s", 0.0).max(0.0);
                duration += Self::qec_profile_f64(&profile, "callback_unmarshal_s", 0.0).max(0.0);
            }
        }

        let machine_profile_id =
            Self::qec_grounding_profile_id_for_stage(&grounding, "machine_profile_by_stage", stage)
                .or_else(|| {
                    Self::qec_grounding_profile_id_for_resource(
                        &grounding,
                        "machine_profile_by_resource",
                        resource,
                    )
                });
        if let Some(profile_id) = machine_profile_id {
            if let Some(profile) =
                Self::qec_grounding_profile(&grounding, "machine_profiles", &profile_id)
            {
                let model =
                    Self::qec_profile_str(&profile, "model_kind", "piecewise_slowdown_interval");
                let additive = Self::qec_profile_f64(&profile, "additive_delay_s", 0.0).max(0.0);
                if model == "fixed_multiplier" {
                    let multiplier =
                        Self::qec_profile_f64(&profile, "duration_multiplier", 1.0).max(0.0);
                    duration = duration * multiplier + additive;
                } else if model != "metadata_only" {
                    let probability = Self::qec_profile_f64(&profile, "slowdown_probability", 0.0)
                        .clamp(0.0, 1.0);
                    let strength =
                        Self::qec_profile_f64(&profile, "slowdown_strength", 0.0).max(0.0);
                    duration =
                        duration * (1.0 + probability * strength * 0.5) + probability * additive;
                }
            }
        }

        let fault_profile_id =
            Self::qec_grounding_profile_id_for_stage(&grounding, "fault_profile_by_stage", stage)
                .or_else(|| {
                    Self::qec_grounding_profile_id_for_resource(
                        &grounding,
                        "fault_profile_by_resource",
                        resource,
                    )
                });
        if let Some(profile_id) = fault_profile_id {
            if let Some(profile) =
                Self::qec_grounding_profile(&grounding, "fault_profiles", &profile_id)
            {
                let probability = if profile.get("hazard_probability").is_some() {
                    Self::qec_profile_f64(&profile, "hazard_probability", 0.0).clamp(0.0, 1.0)
                } else {
                    let rate_h =
                        Self::qec_profile_f64(&profile, "hazard_rate_per_resource_hour", 0.0)
                            .max(0.0);
                    1.0 - (-(rate_h / 3600.0) * duration.max(1.0e-12)).exp()
                };
                let action = Self::qec_profile_str(&profile, "default_action", "annotate");
                if action == "retry" {
                    duration += probability
                        * Self::qec_profile_f64(&profile, "fault_delay_s", 0.0).max(0.0);
                }
            }
        }

        duration.max(0.0)
    }

    pub(super) fn qec_record_canonical_segment_telemetry(&mut self, segment: &QecProtectedSegment) {
        self.inc_qec_debug_counter("qec_canonical_segments_seen");
        self.inc_qec_debug_counter("qec_canonical_segments_explicit");
        match segment.qec_case {
            QecCase::Shared => self.inc_qec_debug_counter("qec_canonical_case_shared"),
            QecCase::Split => self.inc_qec_debug_counter("qec_canonical_case_split"),
            QecCase::Backpressure => self.inc_qec_debug_counter("qec_canonical_case_backpressure"),
        }
        match segment.interval_scope {
            QecIntervalScope::Pub => self.inc_qec_debug_counter("qec_canonical_scope_pub"),
            QecIntervalScope::Shot => self.inc_qec_debug_counter("qec_canonical_scope_shot"),
            QecIntervalScope::PubGroup => {
                self.inc_qec_debug_counter("qec_canonical_scope_pub_group")
            }
            QecIntervalScope::Stage => self.inc_qec_debug_counter("qec_canonical_scope_stage"),
        }
        self.add_qec_debug_counter(
            "qec_canonical_syndrome_bytes_total",
            segment.syndrome_bytes.max(0) as u64,
        );
        self.add_qec_debug_counter(
            "qec_canonical_feedback_bytes_total",
            segment.feedback_bytes.max(0) as u64,
        );
    }

    pub(super) fn qec_decode_profile_values(&self, job_id: i64) -> (f64, f64) {
        let fallback = self.config.runtime.qec.decode_s.max(0.0);
        let params = self.qec_job_params.get(&job_id);
        let first_typed = params
            .map(|p| p.decode_first_s)
            .unwrap_or(fallback)
            .max(0.0);
        let steady_typed = params
            .map(|p| p.decode_steady_s)
            .unwrap_or(first_typed)
            .max(0.0);
        let warm = self
            .qec_states
            .get(&job_id)
            .map(|state| state.decode_warm)
            .unwrap_or(false);
        let first = if warm { steady_typed } else { first_typed };
        (first.max(0.0), steady_typed.max(0.0))
    }

    pub(super) fn qec_derived_rounds(&self, exec_total: f64) -> i64 {
        let mut rounds = self.config.runtime.qec.rounds;
        if rounds <= 0 {
            rounds = if self.config.runtime.qec.cycle_s > 0.0 {
                ((exec_total.max(0.0) / self.config.runtime.qec.cycle_s).ceil() as i64).max(1)
            } else {
                1
            };
        }
        rounds.max(1)
    }

    pub(super) fn qec_protected_exec_s_for_job(&self, job_id: i64, exec_total: f64) -> f64 {
        self.qec_job_params
            .get(&job_id)
            .map(|p| p.protected_interval_s)
            .filter(|value| *value > 0.0)
            .unwrap_or(exec_total.max(0.0))
            .max(0.0)
    }
}
