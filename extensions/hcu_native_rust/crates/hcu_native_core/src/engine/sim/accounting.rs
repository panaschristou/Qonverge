use super::*;
use crate::engine::qec::QecOpKind;

pub(super) struct CanonicalReservationCommit {
    pub(super) resource_name: String,
    pub(super) stage: ExactStageSignature,
    pub(super) stage_name: String,
    pub(super) job_id: i64,
    pub(super) task_idx: Option<usize>,
    pub(super) seq: u64,
    pub(super) enqueued_at_s: f64,
    pub(super) start_s: f64,
    pub(super) duration_s: f64,
    pub(super) capacity_lane: usize,
    pub(super) demand: f64,
    pub(super) queue_area_s: f64,
}

pub(super) struct CanonicalResourceReservation {
    pub(super) capacity_lane: usize,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct CanonicalReservationWindow {
    pub(super) start_s: f64,
    pub(super) done_s: f64,
    pub(super) wait_s: f64,
}

impl Engine {
    fn canonical_trace_stage_signature(stage: &ExactStageSignature) -> (&'static str, String) {
        match stage {
            ExactStageSignature::Stage(name) => ("stage", format!("stage:{name}")),
            ExactStageSignature::Qec(label) => ("qec", format!("qec:{label:?}")),
            ExactStageSignature::Batch(name) => ("batch", format!("batch:{name}")),
        }
    }

    pub(super) fn inc_qec_debug_counter(&mut self, name: &'static str) {
        let entry = self.qec_debug_counters.entry(name.to_string()).or_insert(0);
        *entry = entry.saturating_add(1);
    }

    pub(super) fn add_qec_debug_counter(&mut self, name: &'static str, value: u64) {
        if value == 0 {
            return;
        }
        let entry = self.qec_debug_counters.entry(name.to_string()).or_insert(0);
        *entry = entry.saturating_add(value);
    }

    pub(super) fn canonical_reservation_window(
        enqueued_at_s: f64,
        resource_available_s: f64,
        duration_s: f64,
    ) -> CanonicalReservationWindow {
        let enqueued_ticks = quantize_s(enqueued_at_s.max(0.0)) as i128;
        let resource_available_ticks = quantize_s(resource_available_s.max(0.0)) as i128;
        let duration_ticks = quantize_s(duration_s.max(0.0)) as i128;
        let start_ticks = enqueued_ticks.max(resource_available_ticks).max(0);
        let done_ticks = start_ticks.saturating_add(duration_ticks.max(0));
        let start_s = (start_ticks as f64) / 1.0e12;
        let done_s = (done_ticks as f64) / 1.0e12;
        let wait_ticks = start_ticks.saturating_sub(enqueued_ticks).max(0);
        CanonicalReservationWindow {
            start_s,
            done_s,
            wait_s: (wait_ticks as f64) / 1.0e12,
        }
    }

    pub(super) fn advance_time(&mut self, to_s: f64) {
        let to_s = to_s.max(0.0);
        if to_s <= self.queue_area_last_t {
            self.now = self.now.max(self.queue_area_last_t);
            return;
        }
        let dt = to_s - self.queue_area_last_t;
        for (idx, (name, res)) in self.resources.iter().enumerate() {
            let area_s = dt * (res.queue.len() as f64);
            *self.queue_area.entry(name.clone()).or_insert(0.0) += area_s;
            if let Some(area) = self.dense_queue_area.get_mut(idx) {
                *area += area_s;
            }
            if area_s > 0.0 && self.reservation_trace_memory_retained() {
                self.qec_queue_area_metric_effects
                    .push(QecQueueAreaMetricEffect {
                        resource_name: name.clone(),
                        area_s,
                    });
            }
        }
        let mut active_bases: HashSet<String> = HashSet::new();
        for res in self.resources.values() {
            if res.devices_in_use > 0 {
                active_bases.insert(res.spec.base.clone());
            }
        }
        for base in active_bases {
            *self.busy_wall_by_base.entry(base.clone()).or_insert(0.0) += dt;
            if self.reservation_trace_memory_retained() {
                self.qec_busy_wall_metric_effects
                    .push(QecBusyWallMetricEffect {
                        base_name: base,
                        busy_wall_s: dt,
                    });
            }
        }
        self.queue_area_last_t = to_s;
        self.now = to_s;
    }

    fn ticks_to_seconds(ticks: i128) -> f64 {
        (ticks.max(0) as f64) / 1.0e12
    }

    pub(super) fn add_stage_service_ticks(&mut self, stage_name: &str, ticks: i128) {
        if ticks <= 0 {
            return;
        }
        let entry = self
            .stage_service_time_ticks
            .entry(stage_name.to_string())
            .or_insert(0);
        *entry = entry.saturating_add(ticks);
        self.stage_service_time_s
            .insert(stage_name.to_string(), Self::ticks_to_seconds(*entry));
    }

    pub(super) fn add_stage_service(&mut self, stage_name: &str, service_s: f64) {
        self.add_stage_service_ticks(stage_name, quantize_s(service_s.max(0.0)) as i128);
    }

    pub(super) fn add_stage_wait_ticks(&mut self, stage_name: &str, ticks: i128) {
        if ticks <= 0 {
            return;
        }
        let entry = self
            .stage_wait_time_ticks
            .entry(stage_name.to_string())
            .or_insert(0);
        *entry = entry.saturating_add(ticks);
        self.stage_wait_time_s
            .insert(stage_name.to_string(), Self::ticks_to_seconds(*entry));
    }

    pub(super) fn add_stage_wait(&mut self, stage_name: &str, wait_s: f64) {
        self.add_stage_wait_ticks(stage_name, quantize_s(wait_s.max(0.0)) as i128);
    }

    pub(super) fn add_device_busy(&mut self, resource_name: &str, busy_s: f64) {
        self.add_device_busy_ticks(resource_name, quantize_s(busy_s.max(0.0)) as i128);
    }

    pub(super) fn add_device_busy_ticks(&mut self, resource_name: &str, ticks: i128) {
        if ticks <= 0 {
            return;
        }
        let entry = self
            .device_busy_ticks
            .entry(resource_name.to_string())
            .or_insert(0);
        *entry = entry.saturating_add(ticks);
        self.device_busy_s
            .insert(resource_name.to_string(), Self::ticks_to_seconds(*entry));
        if let Some(idx) = self.resources.id(resource_name) {
            if let Some(value) = self.dense_device_busy_ticks.get_mut(idx) {
                *value = value.saturating_add(ticks);
                if let Some(seconds) = self.dense_device_busy_s.get_mut(idx) {
                    *seconds = Self::ticks_to_seconds(*value);
                }
            }
        }
    }

    pub(super) fn add_resource_queue_area(&mut self, resource_name: &str, area_s: f64) {
        let area_s = area_s.max(0.0);
        *self
            .queue_area
            .entry(resource_name.to_string())
            .or_insert(0.0) += area_s;
        if let Some(idx) = self.resources.id(resource_name) {
            if let Some(value) = self.dense_queue_area.get_mut(idx) {
                *value += area_s;
            }
            if area_s > 0.0 && self.reservation_trace_memory_retained() {
                self.qec_queue_area_metric_effects
                    .push(QecQueueAreaMetricEffect {
                        resource_name: resource_name.to_string(),
                        area_s,
                    });
            }
        }
    }

    pub(super) fn canonical_reserve_resource_capacity(
        &mut self,
        job_id: i64,
        resource_name: &str,
        base_kind: BaseKind,
        mem_gb: f64,
        qubits: i64,
    ) -> Result<CanonicalResourceReservation, SimError> {
        let Some(res) = self.resources.get(resource_name) else {
            return Err(SimError::UnknownDevice {
                device: resource_name.to_string(),
                job_id,
            });
        };
        let capacity_lane = res.devices_in_use;
        let effective_mem_gb = Self::effective_mem_gb_for(res, mem_gb);
        let res = self
            .resources
            .get_mut(resource_name)
            .expect("resource exists after immutable lookup");
        res.devices_in_use += 1;
        if base_kind == BaseKind::Qa && res.spec.qubits > 0 && qubits > 0 {
            res.qubits_in_use += qubits.max(0);
        } else if base_kind != BaseKind::Dqc {
            res.memory_in_use_gb += effective_mem_gb;
        }
        Ok(CanonicalResourceReservation { capacity_lane })
    }

    pub(super) fn canonical_release_resource_capacity(
        &mut self,
        resource_name: &str,
        base_kind: BaseKind,
        mem_gb: f64,
        qubits: i64,
    ) {
        let Some(res) = self.resources.get(resource_name) else {
            return;
        };
        let effective_mem_gb = Self::effective_mem_gb_for(res, mem_gb);
        let res = self
            .resources
            .get_mut(resource_name)
            .expect("resource exists after immutable lookup");
        if res.devices_in_use > 0 {
            res.devices_in_use -= 1;
        }
        if base_kind == BaseKind::Qa && res.spec.qubits > 0 && qubits > 0 {
            res.qubits_in_use = (res.qubits_in_use - qubits.max(0)).max(0);
        } else if base_kind != BaseKind::Dqc {
            res.memory_in_use_gb = (res.memory_in_use_gb - effective_mem_gb).max(0.0);
        }
    }

    pub(super) fn add_nonnegative_tick_counter(&mut self, name: &'static str, value_s: f64) {
        let ticks = quantize_s(value_s.max(0.0));
        if ticks > 0 {
            self.add_qec_debug_counter(name, ticks as u64);
        }
    }

    fn record_continuation_stage_timing_debug(
        &mut self,
        stage_name: &str,
        enqueued_at_s: f64,
        start_s: f64,
        wait_s: f64,
    ) {
        match stage_name {
            "DQC_CTRL_STAGE" => {
                self.inc_qec_debug_counter("debug_dqc_ctrl_stage_commit_count");
                self.add_nonnegative_tick_counter(
                    "debug_dqc_ctrl_stage_enqueue_ticks",
                    enqueued_at_s,
                );
                self.add_nonnegative_tick_counter("debug_dqc_ctrl_stage_start_ticks", start_s);
                self.add_nonnegative_tick_counter("debug_dqc_ctrl_stage_wait_ticks", wait_s);
            }
            "DQC_CTRL_READOUT" => {
                self.inc_qec_debug_counter("debug_dqc_ctrl_readout_commit_count");
                self.add_nonnegative_tick_counter(
                    "debug_dqc_ctrl_readout_enqueue_ticks",
                    enqueued_at_s,
                );
                self.add_nonnegative_tick_counter("debug_dqc_ctrl_readout_start_ticks", start_s);
                self.add_nonnegative_tick_counter("debug_dqc_ctrl_readout_wait_ticks", wait_s);
            }
            "MID" => {
                self.inc_qec_debug_counter("debug_mid_commit_count");
                self.add_nonnegative_tick_counter("debug_mid_enqueue_ticks", enqueued_at_s);
                self.add_nonnegative_tick_counter("debug_mid_start_ticks", start_s);
                self.add_nonnegative_tick_counter("debug_mid_wait_ticks", wait_s);
            }
            _ => {}
        }
    }

    fn record_qec_stage_wait_debug(&mut self, stage_name: &str, wait_s: f64) {
        match stage_name {
            "QEC_READOUT" => {
                self.add_nonnegative_tick_counter("debug_explicit_qec_readout_wait_ticks", wait_s)
            }
            "QEC_SYNDROME_TX" => {
                self.add_nonnegative_tick_counter("debug_explicit_qec_syndrome_wait_ticks", wait_s)
            }
            "QEC_DECODE" => {
                self.add_nonnegative_tick_counter("debug_explicit_qec_decode_wait_ticks", wait_s)
            }
            "QEC_FEEDBACK_TX" => {
                self.add_nonnegative_tick_counter("debug_explicit_qec_feedback_wait_ticks", wait_s)
            }
            "QEC_CTRL_APPLY" => {
                self.add_nonnegative_tick_counter("debug_explicit_qec_apply_wait_ticks", wait_s)
            }
            _ => {}
        }
    }

    pub(super) fn commit_canonical_reservation(
        &mut self,
        commit: CanonicalReservationCommit,
    ) -> f64 {
        self.inc_qec_debug_counter("canonical_reservation_commits");
        let qec_owned_reservation =
            matches!(&commit.stage, ExactStageSignature::Qec(_)) || commit.stage_name == "DQC";
        if qec_owned_reservation {
            self.inc_qec_debug_counter("qec_canonical_reservation_commits");
        }
        let duration_s = commit.duration_s.max(0.0);
        let window =
            Self::canonical_reservation_window(commit.enqueued_at_s, commit.start_s, duration_s);
        let start_s = window.start_s;
        let done_s = window.done_s;
        let wait_s = window.wait_s;
        let busy_s = duration_s * commit.demand.max(0.0);
        self.record_continuation_stage_timing_debug(
            &commit.stage_name,
            commit.enqueued_at_s,
            start_s,
            wait_s,
        );
        if commit.stage_name == "DQC_CTRL_STAGE"
            && matches!(commit.job_id, 0 | 1)
            && commit.task_idx == Some(9)
        {
            let prefix = format!("debug_dqc_ctrl_stage_job{}_task9", commit.job_id);
            self.qec_debug_counters.insert(
                format!("{prefix}_enqueue_ps"),
                (commit.enqueued_at_s.max(0.0) * 1e12).round() as u64,
            );
            self.qec_debug_counters.insert(
                format!("{prefix}_start_ps"),
                (start_s.max(0.0) * 1e12).round() as u64,
            );
            self.qec_debug_counters.insert(
                format!("{prefix}_done_ps"),
                (done_s.max(0.0) * 1e12).round() as u64,
            );
            self.qec_debug_counters.insert(
                format!("{prefix}_wait_ps"),
                (wait_s.max(0.0) * 1e12).round() as u64,
            );
        }
        self.record_qec_stage_wait_debug(&commit.stage_name, wait_s);
        *self
            .stage_count
            .entry(commit.stage_name.clone())
            .or_insert(0) += 1;
        self.add_stage_service(&commit.stage_name, duration_s);
        self.add_stage_wait(&commit.stage_name, wait_s);
        self.add_device_busy(&commit.resource_name, busy_s);
        if commit.queue_area_s > 0.0 {
            self.add_resource_queue_area(&commit.resource_name, commit.queue_area_s);
        }
        if !qec_owned_reservation {
            let entry = self
                .normal_resource_busy_until_s
                .entry(commit.resource_name.clone())
                .or_insert(0.0);
            *entry = (*entry).max(done_s);
        }
        if self.reservation_trace_enabled() {
            let (source, stage_signature) = Self::canonical_trace_stage_signature(&commit.stage);
            let commit_idx = self.next_reservation_trace_commit_idx();
            self.record_reservation_trace_row(NativeReservationTraceRow {
                commit_idx,
                source: source.to_string(),
                stage_signature,
                resource: commit.resource_name.clone(),
                stage: commit.stage_name.clone(),
                job_id: commit.job_id,
                task_idx: commit.task_idx,
                seq: commit.seq,
                enqueued_s: commit.enqueued_at_s.max(0.0),
                start_s,
                done_s,
                wait_s,
                duration_s,
                lane: commit.capacity_lane,
                demand: commit.demand.max(0.0),
                queue_area_s: commit.queue_area_s.max(0.0),
            });
        }
        self.record_resource_busy_until(&commit.resource_name, done_s);
        done_s
    }

    pub(super) fn qec_calendar_label_for_op(op: QecOpKind) -> CalendarLabel {
        match op {
            QecOpKind::DqcRound => CalendarLabel::QecDqcRound,
            QecOpKind::Readout => CalendarLabel::QecReadout,
            QecOpKind::SyndromeTx => CalendarLabel::QecSyndromeTx,
            QecOpKind::Decode => CalendarLabel::QecDecode,
            QecOpKind::FeedbackTx => CalendarLabel::QecFeedbackTx,
            QecOpKind::CtrlApply => CalendarLabel::QecApply,
        }
    }

    pub(super) fn stage_subroutine(stage: &str) -> Option<&'static str> {
        if stage.starts_with("COMPILATION_") {
            Some("compilation")
        } else if stage.starts_with("QEM_") {
            Some("qem")
        } else if stage.starts_with("CUT_") {
            Some("cutting")
        } else if stage.starts_with("QEC_") {
            Some("qec")
        } else {
            None
        }
    }

    pub(super) fn is_tx_stage(stage: &str) -> bool {
        stage.ends_with("_TX")
    }

    pub(super) fn is_transport_stage(stage: &str) -> bool {
        stage.ends_with("_TX") || stage.starts_with("SEND_") || stage.starts_with("RECV_")
    }

    pub(super) fn is_qec_drain_stage(stage: &str) -> bool {
        matches!(
            stage,
            "QEC_SYNDROME_TX" | "QEC_DECODE" | "QEC_FEEDBACK_TX" | "QEC_CTRL_APPLY"
        )
    }

    pub(super) fn subroutine_refresh_memory_peak(&mut self, name: &str) {
        let cur_compute = *self
            .subroutine_compute_memory_inflight_gb
            .get(name)
            .unwrap_or(&0.0);
        let cur_buf = *self
            .subroutine_buffer_inflight_bytes
            .get(name)
            .unwrap_or(&0) as f64
            / 1e9;
        let cur = cur_compute + cur_buf;
        let peak = self
            .subroutine_memory_peak_gb
            .entry(name.to_string())
            .or_insert(0.0);
        *peak = peak.max(cur);
    }

    pub(super) fn subroutine_add_compute_mem_gb(&mut self, name: &str, mem_gb: f64) {
        if mem_gb <= 0.0 {
            return;
        }
        let cur = self
            .subroutine_compute_memory_inflight_gb
            .entry(name.to_string())
            .or_insert(0.0);
        *cur += mem_gb;
        self.subroutine_refresh_memory_peak(name);
    }

    pub(super) fn subroutine_remove_compute_mem_gb(&mut self, name: &str, mem_gb: f64) {
        if mem_gb <= 0.0 {
            return;
        }
        let cur = self
            .subroutine_compute_memory_inflight_gb
            .entry(name.to_string())
            .or_insert(0.0);
        *cur = (*cur - mem_gb).max(0.0);
        self.subroutine_refresh_memory_peak(name);
    }

    pub(super) fn subroutine_add_buffer_bytes(&mut self, name: &str, bytes_payload: i64) {
        if bytes_payload <= 0 {
            return;
        }
        let cur = self
            .subroutine_buffer_inflight_bytes
            .entry(name.to_string())
            .or_insert(0);
        *cur += bytes_payload;
        let peak = self
            .subroutine_buffer_peak_bytes
            .entry(name.to_string())
            .or_insert(0);
        *peak = (*peak).max(*cur);
        self.subroutine_refresh_memory_peak(name);
    }

    pub(super) fn subroutine_remove_buffer_bytes(&mut self, name: &str, bytes_payload: i64) {
        if bytes_payload <= 0 {
            return;
        }
        let cur = self
            .subroutine_buffer_inflight_bytes
            .entry(name.to_string())
            .or_insert(0);
        *cur = (*cur - bytes_payload).max(0);
        self.subroutine_refresh_memory_peak(name);
    }

    pub(super) fn on_task_start_side_effects(&mut self, task: &NativeStageTask) {
        if let Some(name) = Self::stage_subroutine(&task.stage) {
            self.subroutine_add_compute_mem_gb(name, task.mem_gb.max(0.0));
            if Self::is_tx_stage(&task.stage) {
                self.subroutine_add_buffer_bytes(name, task.payload_bytes.max(0));
            }
        }
    }

    pub(super) fn on_task_finish_side_effects(&mut self, task: &NativeStageTask) {
        if let Some(name) = Self::stage_subroutine(&task.stage) {
            self.subroutine_remove_compute_mem_gb(name, task.mem_gb.max(0.0));
            if Self::is_tx_stage(&task.stage) {
                self.subroutine_remove_buffer_bytes(name, task.payload_bytes.max(0));
            }
        }
    }
}
