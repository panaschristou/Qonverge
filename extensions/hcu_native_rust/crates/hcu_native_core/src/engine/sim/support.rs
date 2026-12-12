use super::*;
use crate::engine::qec::types::QecOpKind;

impl Engine {

    pub(super) fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    pub(super) fn next_queue_seq(&mut self) -> u64 {
        self.queued_seq += 1;
        self.queued_seq
    }

    pub(super) fn record_resource_busy_until(&mut self, resource_name: &str, done_s: f64) {
        let entry = self
            .resource_busy_until_s
            .entry(resource_name.to_string())
            .or_insert(self.now);
        *entry = (*entry).max(done_s.max(self.now));
    }

    pub(in crate::engine::sim) fn queued_dispatch_duration_s(
        &mut self,
        queued: &QueuedTask,
    ) -> Result<f64, SimError> {
        if queued.batch_stage.is_some() {
            return Ok(queued.batch_duration_s.max(0.0));
        }
        if let Some(work) = queued.qec_work.as_ref() {
            return Ok(work.duration_s.max(0.0));
        }
        let task_idx = queued.task_idx.ok_or(SimError::MissingTaskIndex)?;
        let task = self.task(queued.job_id, task_idx).clone();
        if task.meta.contains_key("route_src") && task.meta.contains_key("route_dst") {
            Ok(self.tx_duration_for_binding(queued.job_id, &task, &queued.device))
        } else {
            Ok(task.duration_s.max(0.0))
        }
    }

    pub(super) fn schedule_event(
        &mut self,
        at_s: f64,
        kind: EventKind,
        job_id: i64,
        task_idx: Option<usize>,
        qec_work: Option<QecWork>,
        batch_entries: Vec<(i64, usize)>,
        resource_name: String,
    ) {
        let seq = self.next_seq();
        self.record_canonical_scheduled_event_effects(seq, at_s, kind, job_id, qec_work.as_ref());
        self.evq.push(Event {
            at_s,
            seq,
            kind,
            job_id,
            task_idx,
            qec_work,
            batch_entries,
            resource_name,
        });
    }

    fn record_canonical_scheduled_event_effects(
        &mut self,
        seq: u64,
        at_s: f64,
        kind: EventKind,
        job_id: i64,
        qec_work: Option<&QecWork>,
    ) {
        let scheduled_at_ticks = quantize_s(at_s.max(0.0)).max(0) as u64;
        self.inc_qec_debug_counter("qec_canonical_scheduled_events");
        self.add_qec_debug_counter("qec_canonical_scheduled_event_at_ticks", scheduled_at_ticks);
        match kind {
            EventKind::Arrival => {
                self.inc_qec_debug_counter("qec_canonical_scheduled_arrival_events")
            }
            EventKind::Done => self.inc_qec_debug_counter("qec_canonical_scheduled_done_events"),
            EventKind::BatchDone => {
                self.inc_qec_debug_counter("qec_canonical_scheduled_batch_done_events")
            }
            EventKind::QecDone => {
                self.inc_qec_debug_counter("qec_canonical_scheduled_qec_done_events");
                if self.qec_progress_every > 0 {
                    let count = self
                        .qec_debug_counters
                        .get("qec_canonical_scheduled_qec_done_events")
                        .copied()
                        .unwrap_or(0);
                    if count >= self.qec_progress_next {
                        let op = qec_work
                            .map(|work| work.op.stage_name())
                            .unwrap_or("QEC_UNKNOWN");
                        eprintln!(
                            "[hybridqc-qec-progress] qec_done_events={} scheduled_at_s={:.9} job_id={} op={}",
                            count,
                            at_s,
                            job_id,
                            op
                        );
                        self.qec_progress_next = self
                            .qec_progress_next
                            .saturating_add(self.qec_progress_every.max(1));
                    }
                }
                self.add_qec_debug_counter(
                    "qec_canonical_scheduled_qec_done_at_ticks",
                    scheduled_at_ticks,
                );
                let qec_signature = qec_work
                    .map(|work| {
                        Self::qec_scheduled_done_signature(seq, job_id, scheduled_at_ticks, work)
                    })
                    .unwrap_or(0);
                self.add_qec_debug_counter(
                    "qec_canonical_scheduled_qec_done_signature_sum",
                    qec_signature,
                );
                if let Some(work) = qec_work {
                    self.qec_generated_qec_event_effects
                        .push(QecGeneratedEventDescriptor {
                            seq,
                            job_id,
                            at_s,
                            work: work.clone(),
                        });
                    match work.op {
                        QecOpKind::DqcRound => {
                            self.inc_qec_debug_counter(
                                "qec_canonical_scheduled_qec_dqc_round_events",
                            );
                            self.add_qec_debug_counter(
                                "qec_canonical_scheduled_qec_dqc_round_at_ticks",
                                scheduled_at_ticks,
                            );
                            self.add_qec_debug_counter(
                                "qec_canonical_scheduled_qec_dqc_round_signature_sum",
                                qec_signature,
                            );
                        }
                        QecOpKind::Readout => {
                            self.inc_qec_debug_counter(
                                "qec_canonical_scheduled_qec_readout_events",
                            );
                            self.add_qec_debug_counter(
                                "qec_canonical_scheduled_qec_readout_at_ticks",
                                scheduled_at_ticks,
                            );
                            self.add_qec_debug_counter(
                                "qec_canonical_scheduled_qec_readout_signature_sum",
                                qec_signature,
                            );
                        }
                        QecOpKind::SyndromeTx => {
                            self.inc_qec_debug_counter(
                                "qec_canonical_scheduled_qec_syndrome_tx_events",
                            );
                            self.add_qec_debug_counter(
                                "qec_canonical_scheduled_qec_syndrome_tx_at_ticks",
                                scheduled_at_ticks,
                            );
                            self.add_qec_debug_counter(
                                "qec_canonical_scheduled_qec_syndrome_tx_signature_sum",
                                qec_signature,
                            );
                        }
                        QecOpKind::Decode => {
                            self.inc_qec_debug_counter("qec_canonical_scheduled_qec_decode_events");
                            self.add_qec_debug_counter(
                                "qec_canonical_scheduled_qec_decode_at_ticks",
                                scheduled_at_ticks,
                            );
                            self.add_qec_debug_counter(
                                "qec_canonical_scheduled_qec_decode_signature_sum",
                                qec_signature,
                            );
                        }
                        QecOpKind::FeedbackTx => {
                            self.inc_qec_debug_counter(
                                "qec_canonical_scheduled_qec_feedback_tx_events",
                            );
                            self.add_qec_debug_counter(
                                "qec_canonical_scheduled_qec_feedback_tx_at_ticks",
                                scheduled_at_ticks,
                            );
                            self.add_qec_debug_counter(
                                "qec_canonical_scheduled_qec_feedback_tx_signature_sum",
                                qec_signature,
                            );
                        }
                        QecOpKind::CtrlApply => {
                            self.inc_qec_debug_counter(
                                "qec_canonical_scheduled_qec_ctrl_apply_events",
                            );
                            self.add_qec_debug_counter(
                                "qec_canonical_scheduled_qec_ctrl_apply_at_ticks",
                                scheduled_at_ticks,
                            );
                            self.add_qec_debug_counter(
                                "qec_canonical_scheduled_qec_ctrl_apply_signature_sum",
                                qec_signature,
                            );
                        }
                    }
                }
            }
            EventKind::DispatchWake => {
                self.inc_qec_debug_counter("qec_canonical_scheduled_dispatch_wake_events")
            }
        }
    }

    pub(super) fn qec_scheduled_done_signature(
        seq: u64,
        job_id: i64,
        scheduled_at_ticks: u64,
        work: &QecWork,
    ) -> u64 {
        fn mix(mut acc: u64, value: u64) -> u64 {
            acc ^= value;
            acc.wrapping_mul(1_099_511_628_211)
        }

        let kind_code = Self::qec_kind_id(work.op) as u64;
        let duration_ticks = quantize_s(work.duration_s.max(0.0)).max(0) as u64;
        let payload_bytes = work.payload_bytes.max(0) as u64;
        let qubits = work.qubits.max(0) as u64;
        let dqc_qubits = work.dqc_qubits.max(0) as u64;
        let device_base_id = work.device_base_id.max(0) as u64;
        let mut acc = 14_695_981_039_346_656_037_u64;
        for value in [
            seq,
            job_id as u64,
            scheduled_at_ticks,
            kind_code,
            work.pipeline_idx as u64,
            duration_ticks,
            payload_bytes,
            qubits,
            dqc_qubits,
            device_base_id,
        ] {
            acc = mix(acc, value);
        }
        (acc % 1_000_000_007).max(1)
    }

    pub(super) fn next_py_random(&mut self) -> f64 {
        if self.py_random_idx < self.py_random_stream.len() {
            let out = self.py_random_stream[self.py_random_idx];
            self.py_random_idx += 1;
            out
        } else {
            0.5
        }
    }

    pub(super) fn quality_should_skip_dqc(&mut self, job_id: i64) -> bool {
        if !self.config.runtime.quality.enabled {
            return false;
        }
        let Some(job) = self.jobs_by_id.get(&job_id) else {
            return false;
        };
        let p1 = job
            .meta
            .get("qa_success_p")
            .and_then(|v| v.as_f64())
            .unwrap_or(self.config.runtime.quality.p1)
            .clamp(1e-6, 0.5);
        let reads = job
            .meta
            .get("qa_shots")
            .and_then(|v| v.as_i64())
            .unwrap_or(0)
            .max(0) as i32;
        if reads <= 0 {
            return false;
        }
        let p_success = 1.0 - (1.0 - p1).powi(reads);
        if self
            .config
            .runtime
            .quality
            .mode
            .trim()
            .eq_ignore_ascii_case("sample")
        {
            self.next_py_random() < p_success
        } else {
            p_success >= self.config.runtime.quality.threshold
        }
    }

    pub(super) fn is_dynamic_task_idx(task_idx: usize) -> bool {
        task_idx >= DYNAMIC_TASK_BASE
    }

    pub(super) fn task(&self, job_id: i64, task_idx: usize) -> &NativeStageTask {
        if Self::is_dynamic_task_idx(task_idx) {
            self.dynamic_tasks
                .get(&(job_id, task_idx))
                .expect("dynamic task must exist")
        } else {
            &self.jobs_by_id[&job_id].tasks[task_idx]
        }
    }

    pub(super) fn next_task_index(&self, job_id: i64, task_idx: usize) -> Option<usize> {
        if Self::is_dynamic_task_idx(task_idx) {
            self.dynamic_next
                .get(&(job_id, task_idx))
                .copied()
                .flatten()
        } else {
            self.jobs_by_id.get(&job_id).and_then(|j| {
                let next_idx = task_idx + 1;
                (next_idx < j.tasks.len()).then_some(next_idx)
            })
        }
    }

    pub(super) fn next_non_transport_task_index(
        &self,
        job_id: i64,
        task_idx: usize,
    ) -> Option<usize> {
        let mut cur = self.next_task_index(job_id, task_idx);
        while let Some(idx) = cur {
            let stage = self.task(job_id, idx).stage.as_str();
            if !Self::is_transport_stage(stage) {
                return Some(idx);
            }
            cur = self.next_task_index(job_id, idx);
        }
        None
    }

    pub(super) fn predicted_followup_stage_name<'a>(
        &'a self,
        job_id: i64,
        task_idx: usize,
        task: &'a NativeStageTask,
    ) -> Option<&'a str> {
        if task.stage.starts_with("QEC_") {
            if task.stage == "QEC_CTRL_APPLY" {
                let Some(state) = self.qec_states.get(&job_id) else {
                    return None;
                };
                let (pending, wait_round, wait_final) =
                    (state.pending, state.wait_round, state.wait_final);
                if wait_round {
                    if self
                        .config
                        .runtime
                        .qec
                        .mode
                        .trim()
                        .eq_ignore_ascii_case("blocking")
                    {
                        if pending <= 1 {
                            return Some("DQC");
                        }
                    } else if pending <= (self.config.runtime.qec.backlog_limit + 1) {
                        return Some("DQC");
                    }
                }
                if wait_final && pending <= 1 {
                    return self
                        .next_non_transport_task_index(job_id, task_idx)
                        .map(|idx| self.task(job_id, idx).stage.as_str());
                }
                return Some("QEC_READOUT");
            }
            return self
                .next_non_transport_task_index(job_id, task_idx)
                .map(|idx| self.task(job_id, idx).stage.as_str())
                .or_else(|| {
                    let Some(state) = self.qec_states.get(&job_id) else {
                        return None;
                    };
                    let (rounds_done, total_rounds) = (state.rounds_done, state.total_rounds);
                    if rounds_done < total_rounds {
                        Some("DQC")
                    } else {
                        None
                    }
                });
        }

        match task.stage.as_str() {
            "COMPILATION_ANALYZE" => Some("COMPILATION_ROUTE"),
            "COMPILATION_ROUTE" | "COMPILATION_IR_TX" => Some("DQC_CTRL_STAGE"),
            "CUT_SELECT" | "CUT_METADATA_TX" => Some("CUT_PREPARE"),
            "CUT_PREPARE" => Some("DQC_CTRL_STAGE"),
            "QEM_CALIBRATE" | "QEM_CALIB_TX" => Some("DQC_CTRL_STAGE"),
            "QEM_APPLY" => {
                if self.config.runtime.cutting.enabled {
                    Some("CUT_RECONSTRUCT")
                } else {
                    self.next_non_transport_task_index(job_id, task_idx)
                        .map(|idx| self.task(job_id, idx).stage.as_str())
                }
            }
            "CUT_RESULT_TX" => Some("CUT_RECONSTRUCT"),
            "CUT_RECONSTRUCT" => self
                .next_non_transport_task_index(job_id, task_idx)
                .map(|idx| self.task(job_id, idx).stage.as_str()),
            _ => self
                .next_non_transport_task_index(job_id, task_idx)
                .map(|idx| self.task(job_id, idx).stage.as_str()),
        }
    }

    pub(super) fn next_stage_name(&self, job_id: i64, task_idx: usize) -> Option<&str> {
        let task = self.task(job_id, task_idx);
        self.predicted_followup_stage_name(job_id, task_idx, task)
    }

    pub(super) fn dqc_mode(&self) -> Result<String, SimError> {
        let raw = self.config.sim.dqc_allocation_mode.trim().to_lowercase();
        let mode = match raw.as_str() {
            "exclusive" | "monolithic" | "monolithic_exclusive" => "monolithic_exclusive",
            "cohort" | "gang" | "batch_cohort" | "monolithic_cohort" => "monolithic_cohort",
            "multiprogrammed" | "multiprogramming" | "monolithic_multiprogramming" => {
                "monolithic_multiprogramming"
            }
            "partitioned" | "partitioned_exclusive" => "partitioned_exclusive",
            _ => {
                return Err(SimError::UnsupportedDqcMode(
                    self.config.sim.dqc_allocation_mode.clone(),
                ))
            }
        };
        Ok(mode.to_string())
    }

    pub(super) fn policy_params_usize(&self, key: &str, default: usize) -> usize {
        self.config
            .policy
            .params
            .get(key)
            .and_then(|v| v.as_u64())
            .map(|v| v as usize)
            .unwrap_or(default)
            .max(1)
    }

    pub(super) fn policy_param_f64(&self, key: &str, default: f64) -> f64 {
        self.config
            .policy
            .params
            .get(key)
            .and_then(|v| v.as_f64())
            .unwrap_or(default)
    }

    pub(super) fn uses_controller_batching(&self) -> bool {
        matches!(
            self.controller_batch_policy_name().as_str(),
            "timeout_batch" | "hoba" | "gmp" | "abo"
        )
    }

    pub(super) fn resource_names_for_base(&self, base: &str) -> Vec<String> {
        let mut names: Vec<String> = self
            .config
            .graph
            .nodes
            .iter()
            .filter(|n| n.base == base)
            .map(|n| n.id.clone())
            .collect();
        names.sort();
        names
    }

    pub(super) fn metadata_f64(&self, key: &str, default: f64) -> f64 {
        self.config
            .metadata
            .get(key)
            .and_then(|v| v.as_f64())
            .unwrap_or(default)
    }

    pub(super) fn find_device(&self, exact_or_base: &str) -> Option<String> {
        if exact_or_base.is_empty() {
            return None;
        }
        if self.resources.contains_key(exact_or_base) {
            return Some(exact_or_base.to_string());
        }
        self.config
            .graph
            .nodes
            .iter()
            .find(|n| n.base.eq_ignore_ascii_case(exact_or_base))
            .map(|n| n.id.clone())
    }

    pub(super) fn first_device_by_base(&self, base: &str) -> Option<String> {
        self.config
            .graph
            .nodes
            .iter()
            .find(|n| n.base.eq_ignore_ascii_case(base))
            .map(|n| n.id.clone())
    }

    pub(super) fn is_bindable_base_name(name: &str) -> bool {
        matches!(
            name,
            "QA_CTRL" | "DQC_CTRL" | "CPU" | "GPU" | "QA" | "DQC" | "QEC_DEDICATED"
        )
    }

    pub(super) fn resolve_route_endpoint(
        &mut self,
        job_id: i64,
        endpoint: &str,
        current_base: &str,
        current_device: &str,
    ) -> String {
        if endpoint.is_empty() {
            return endpoint.to_string();
        }
        if Self::is_bindable_base_name(endpoint) {
            if endpoint == current_base {
                return current_device.to_string();
            }
            return self.choose_binding_for_base(job_id, endpoint);
        }
        endpoint.to_string()
    }

    pub(super) fn tx_duration_for_binding(
        &mut self,
        job_id: i64,
        task: &NativeStageTask,
        current_device: &str,
    ) -> f64 {
        let Some(src_raw) = Self::meta_str(task, "route_src") else {
            return task.duration_s.max(0.0);
        };
        let Some(dst_raw) = Self::meta_str(task, "route_dst") else {
            return task.duration_s.max(0.0);
        };
        let current_base = self.task_base(task);
        let src = self.resolve_route_endpoint(job_id, &src_raw, &current_base, current_device);
        let dst = self.resolve_route_endpoint(job_id, &dst_raw, &current_base, current_device);
        self.route_time_s(&src, &dst, task.payload_bytes, task.duration_s)
    }

    pub(super) fn batch_fits(&self, res: &ResourceState) -> bool {
        res.devices_in_use < res.spec.num_devices.max(1)
    }

    pub(super) fn policy_name(&self) -> String {
        self.config.policy.name.trim().to_lowercase()
    }

    pub(super) fn controller_batch_policy_name(&self) -> String {
        let policy = self.policy_name();
        if policy == "max_pressure" {
            return self
                .config
                .policy
                .params
                .get("batching")
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_lowercase())
                .filter(|s| !s.is_empty() && s != "none")
                .map(|s| {
                    if s == "timeout" {
                        "timeout_batch".to_string()
                    } else {
                        s
                    }
                })
                .unwrap_or_else(|| "timeout_batch".to_string());
        }
        policy
    }

    pub(super) fn dispatch_policy_kind(name: &str) -> PolicyKind {
        match name.trim().to_ascii_lowercase().as_str() {
            "fifo" | "" => PolicyKind::Fifo,
            "hoba" => PolicyKind::Hoba,
            "abo" => PolicyKind::Abo,
            "max_pressure" | "max-pressure" | "maxpressure" => PolicyKind::MaxPressure,
            "gmp" => PolicyKind::Gmp,
            "timeout_batch" | "timeout-batch" | "timeoutbatch" => PolicyKind::TimeoutBatch,
            _ => PolicyKind::Unknown,
        }
    }

    pub(super) fn dense_resource_id_for_device(&self, resource: &str) -> DenseResourceId {
        self.resources
            .id(resource)
            .and_then(|idx| self.dense_resource_ids.get(idx).copied())
            .or_else(|| self.dense_resource_by_name.get(resource).copied())
            .unwrap_or_else(|| Self::dense_resource_id_for_name(resource))
    }

    pub(super) fn policy_param_pairs(&self) -> Vec<(String, String)> {
        let mut pairs: Vec<(String, String)> = self
            .config
            .policy
            .params
            .iter()
            .map(|(key, value)| (key.clone(), value.to_string()))
            .collect();
        pairs.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
        pairs
    }

    pub(super) fn stable_name_hash(name: &str) -> u32 {
        let mut hash = 2_166_136_261_u32;
        for byte in name.as_bytes() {
            hash ^= *byte as u32;
            hash = hash.wrapping_mul(16_777_619);
        }
        hash
    }

    pub(super) fn stable_stage_id(stage: &str) -> u16 {
        let raw = Self::stable_name_hash(stage) & 0xffff;
        raw.max(1) as u16
    }

    pub(super) fn dense_resource_id_for_name(resource: &str) -> DenseResourceId {
        DenseResourceId(Self::stable_name_hash(resource))
    }

    pub(super) fn qec_kind_id(kind: QecOpKind) -> u8 {
        match kind {
            QecOpKind::DqcRound => 1,
            QecOpKind::Readout => 2,
            QecOpKind::SyndromeTx => 3,
            QecOpKind::Decode => 4,
            QecOpKind::FeedbackTx => 5,
            QecOpKind::CtrlApply => 6,
        }
    }

    pub(super) fn queued_head_signature(
        &self,
        res: &ResourceState,
        queued: &QueuedTask,
    ) -> QueueHeadSignature {
        let resource = self.dense_resource_id_for_device(&res.spec.id);
        let (task_idx, stage_id, qec_kind) = if let Some(work) = queued.qec_work.as_ref() {
            (
                queued.task_idx.unwrap_or(work.pipeline_idx) as i32,
                Self::stable_stage_id(work.op.stage_name()),
                Self::qec_kind_id(work.op),
            )
        } else if let Some(task_idx) = queued.task_idx {
            let stage = self.task(queued.job_id, task_idx).stage.as_str();
            (task_idx as i32, Self::stable_stage_id(stage), 0)
        } else {
            (
                -1,
                Self::stable_stage_id(queued.batch_stage.as_deref().unwrap_or("BATCH")),
                0,
            )
        };
        QueueHeadSignature {
            resource,
            job_id: queued.job_id,
            task_idx,
            stage_id,
            qec_kind,
            sequence: queued.seq,
        }
    }

    pub(super) fn queued_policy_candidate_signal(
        &self,
        res: &ResourceState,
        queued: &QueuedTask,
    ) -> PolicyCandidateSignal {
        let mut duration_s = 0.0;
        let mut base = queued.device.clone();
        let mut next_base: Option<String> = None;
        if let Some(work) = queued.qec_work.as_ref() {
            duration_s = work.duration_s.max(0.0);
            base = self.qec_work_base_name(work);
            next_base = self.qec_work_next_base_name(queued.job_id, work);
        } else if let Some(task_idx) = queued.task_idx {
            let task = self.task(queued.job_id, task_idx);
            duration_s = task.duration_s.max(0.0);
            base = self.task_base(task);
            next_base = self.next_stage_base(queued.job_id, task_idx);
        }
        let feeds_qa = matches!(next_base.as_deref(), Some("QA") | Some("QA_CTRL"));
        let feeds_dqc = matches!(next_base.as_deref(), Some("DQC") | Some("DQC_CTRL"));
        PolicyCandidateSignal {
            head: self.queued_head_signature(res, queued),
            age_ticks: quantize_s((self.now - queued.enqueued_at).max(0.0)),
            duration_ticks: quantize_s(duration_s),
            task_workload_ticks: quantize_s(self.base_workload(&base)),
            next_workload_ticks: quantize_s(
                next_base
                    .as_deref()
                    .map(|b| self.base_workload(b))
                    .unwrap_or(0.0),
            ),
            feeds_qa,
            feeds_dqc,
            qa_backlog: self.queue_plus_running_base("QA").min(u16::MAX as usize) as u16,
            dqc_backlog: self.queue_plus_running_base("DQC").min(u16::MAX as usize) as u16,
        }
    }

    pub(super) fn policy_signature_for_choice(
        &self,
        res: &ResourceState,
        selected_idx: usize,
    ) -> Result<Option<PolicyDecisionSignature>, SimError> {
        let policy = Self::dispatch_policy_kind(&self.config.policy.name);
        if policy == PolicyKind::Unknown {
            return Ok(None);
        }
        let mut candidates = Vec::new();
        let mut selected_candidate = None;
        for (idx, queued) in res.queue.iter().enumerate() {
            if !self.fits(res, queued)? {
                continue;
            }
            if idx == selected_idx {
                selected_candidate = Some(candidates.len());
            }
            candidates.push(self.queued_policy_candidate_signal(res, queued));
        }
        if candidates.is_empty() {
            return Ok(None);
        }
        let params = self.policy_param_pairs();
        Ok(Some(PolicyDecisionSignature::from_candidates(
            policy,
            self.dense_resource_id_for_device(&res.spec.id),
            selected_candidate,
            &candidates,
            res.devices_in_use.min(u16::MAX as usize) as u16,
            &params,
        )))
    }

    pub(super) fn task_meta_i64(task: &NativeStageTask, key: &str, default: i64) -> i64 {
        task.meta
            .get(key)
            .and_then(|v| v.as_i64())
            .unwrap_or(default)
    }

    pub(super) fn task_meta_f64(task: &NativeStageTask, key: &str, default: f64) -> f64 {
        task.meta
            .get(key)
            .and_then(|v| v.as_f64())
            .unwrap_or(default)
    }
}
