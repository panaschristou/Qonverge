use super::*;

impl Engine {
    fn canonical_summary_time_s(value: f64) -> f64 {
        (quantize_s(value.max(0.0)) as f64) / 1.0e12
    }

    fn canonical_aggregate_metric_s(value: f64) -> f64 {
        (value.max(0.0) * 1.0e8).round() / 1.0e8
    }

    fn canonicalize_aggregate_metric_map(map: HashMap<String, f64>) -> HashMap<String, f64> {
        map.into_iter()
            .map(|(key, value)| (key, Self::canonical_aggregate_metric_s(value)))
            .collect()
    }

    fn canonicalize_reservation_trace_metric_maps(&mut self) {
        let mut rows = self.reservation_trace.clone();
        rows.sort_by(|left, right| {
            left.start_s
                .total_cmp(&right.start_s)
                .then_with(|| left.done_s.total_cmp(&right.done_s))
                .then_with(|| left.resource.cmp(&right.resource))
                .then_with(|| left.lane.cmp(&right.lane))
                .then_with(|| left.job_id.cmp(&right.job_id))
                .then_with(|| {
                    left.task_idx
                        .unwrap_or(usize::MAX)
                        .cmp(&right.task_idx.unwrap_or(usize::MAX))
                })
                .then_with(|| left.stage.cmp(&right.stage))
                .then_with(|| left.source.cmp(&right.source))
        });
        let mut stage_count = HashMap::new();
        let mut stage_service_ticks: HashMap<String, i128> = HashMap::new();
        let mut stage_wait_ticks: HashMap<String, i128> = HashMap::new();
        let mut device_busy_ticks: HashMap<String, i128> = HashMap::new();
        for row in rows {
            let duration_ticks = quantize_s(row.duration_s.max(0.0)) as i128;
            let wait_ticks = quantize_s(row.wait_s.max(0.0)) as i128;
            let duration_s = (duration_ticks as f64) / 1.0e12;
            let busy_ticks = quantize_s(duration_s * row.demand.max(0.0)) as i128;
            *stage_count.entry(row.stage.clone()).or_insert(0) += 1;
            *stage_service_ticks.entry(row.stage.clone()).or_insert(0) += duration_ticks;
            *stage_wait_ticks.entry(row.stage).or_insert(0) += wait_ticks;
            *device_busy_ticks.entry(row.resource).or_insert(0) += busy_ticks;
        }
        for effect in self
            .qec_reservation_metric_effects
            .iter()
            .filter(|effect| !effect.trace_backed)
        {
            if effect.count == 0 {
                continue;
            }
            *stage_count.entry(effect.stage_name.clone()).or_insert(0) += effect.count;
            *stage_service_ticks
                .entry(effect.stage_name.clone())
                .or_insert(0) += quantize_s(effect.service_s.max(0.0)) as i128;
            *stage_wait_ticks
                .entry(effect.stage_name.clone())
                .or_insert(0) += quantize_s(effect.wait_s.max(0.0)) as i128;
            *device_busy_ticks
                .entry(effect.resource_name.clone())
                .or_insert(0) += quantize_s(effect.busy_s.max(0.0)) as i128;
        }
        let stage_service_time_s = stage_service_ticks
            .iter()
            .map(|(stage, ticks)| (stage.clone(), ((*ticks).max(0) as f64) / 1.0e12))
            .collect();
        let stage_wait_time_s = stage_wait_ticks
            .iter()
            .map(|(stage, ticks)| (stage.clone(), ((*ticks).max(0) as f64) / 1.0e12))
            .collect();
        let device_busy_s = device_busy_ticks
            .iter()
            .map(|(resource, ticks)| (resource.clone(), ((*ticks).max(0) as f64) / 1.0e12))
            .collect();
        self.stage_count = stage_count;
        self.stage_service_time_s = stage_service_time_s;
        self.stage_wait_time_s = stage_wait_time_s;
        self.device_busy_s = device_busy_s;
        self.stage_service_time_ticks = stage_service_ticks;
        self.stage_wait_time_ticks = stage_wait_ticks;
        self.device_busy_ticks = device_busy_ticks;
        self.dense_device_busy_ticks = vec![0; self.resources.names.len()];
        self.dense_device_busy_s = vec![0.0; self.resources.names.len()];
        for (idx, name) in self.resources.names.iter().enumerate() {
            let ticks = self.device_busy_ticks.get(name).copied().unwrap_or(0);
            self.dense_device_busy_ticks[idx] = ticks;
            self.dense_device_busy_s[idx] = (ticks.max(0) as f64) / 1.0e12;
        }
    }

    pub(super) fn handle_canonical_event_payload(&mut self, ev: Event) -> Result<(), SimError> {
        self.advance_time(ev.at_s);
        match ev.kind {
            EventKind::Arrival => {
                self.job_start_s.entry(ev.job_id).or_insert(self.now);
                self.enqueue_task(ev.job_id, ev.task_idx.unwrap_or(0))?;
            }
            EventKind::Done => {
                let task_idx = ev.task_idx.ok_or(SimError::MissingTaskIndex)?;
                self.handle_done(ev.job_id, task_idx)?;
            }
            EventKind::BatchDone => {
                self.handle_batch_done(&ev.batch_entries, &ev.resource_name)?;
            }
            EventKind::QecDone => {
                let qec_work = ev.qec_work.expect("QEC done event must carry typed work");
                self.handle_qec_work_done(ev.job_id, qec_work)?;
            }
            EventKind::DispatchWake => {
                if !ev.resource_name.is_empty() {
                    self.resource_dispatch_wake_scheduled_until_s
                        .remove(&ev.resource_name);
                }
            }
        }
        Ok(())
    }

    pub(super) fn execute_canonical_post_payload_dispatch(&mut self) -> Result<(), SimError> {
        self.dispatch_all()?;
        #[cfg(debug_assertions)]
        self.assert_canonical_invariants("after_dispatch")?;
        Ok(())
    }

    pub(super) fn execute_canonical_event_transition(&mut self, ev: Event) -> Result<(), SimError> {
        self.current_event_seq = ev.seq;
        self.handle_canonical_event_payload(ev)?;
        #[cfg(debug_assertions)]
        self.assert_canonical_invariants("after_event")?;
        self.execute_canonical_post_payload_dispatch()
    }

    pub(super) fn run(mut self) -> Result<NativeSummary, SimError> {
        for idx in 0..self.jobs.len() {
            let job_id = self.jobs[idx].job_id;
            let arrive_time_s = self.jobs[idx].arrive_time_s.max(0.0);
            self.schedule_event(
                arrive_time_s,
                EventKind::Arrival,
                job_id,
                Some(0),
                None,
                Vec::new(),
                String::new(),
            );
        }
        while !self.evq.is_empty() {
            let ev = self.evq.pop_next().expect("event queue checked non-empty");
            self.execute_canonical_event_transition(ev)?;
        }
        self.flush_reservation_trace_sink()?;
        if self.reservation_trace_memory_retained() {
            self.canonicalize_reservation_trace_metric_maps();
        }

        let job_end_s: HashMap<String, f64> = self
            .job_end_s
            .iter()
            .map(|(job_id, end_s)| (job_id.to_string(), Self::canonical_summary_time_s(*end_s)))
            .collect();
        let raw_total_time_s = job_end_s.values().copied().fold(0.0_f64, f64::max);
        let mut total_time_s = raw_total_time_s;
        self.qec_debug_counters.insert(
            "qec_start_key_count".to_string(),
            self.qec_start_s.len() as u64,
        );
        self.qec_debug_counters.insert(
            "qec_final_apply_key_count".to_string(),
            self.qec_final_apply_s.len() as u64,
        );
        let qec_start_s = self
            .qec_start_s
            .iter()
            .map(|(key, value)| (key.clone(), Self::canonical_summary_time_s(*value)))
            .collect();
        let qec_final_apply_s = self
            .qec_final_apply_s
            .iter()
            .map(|(key, value)| (key.clone(), Self::canonical_summary_time_s(*value)))
            .collect();
        let jobs_completed = self.logical_completed_jobs.len();
        let mut makespans: Vec<f64> = self
            .job_end_s
            .iter()
            .filter_map(|(jid, end_s)| {
                self.job_start_s
                    .get(jid)
                    .map(|start_s| (end_s - start_s).max(0.0))
            })
            .collect();
        makespans.sort_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
        let q = |p: f64| -> f64 {
            if makespans.is_empty() {
                0.0
            } else {
                let idx = ((p.clamp(0.0, 1.0)) * ((makespans.len() - 1) as f64)).floor() as usize;
                makespans[idx]
            }
        };
        let makespan_mean_s = if makespans.is_empty() {
            0.0
        } else {
            makespans.iter().sum::<f64>() / (makespans.len() as f64)
        };
        let mut capacity_by_base: HashMap<String, f64> = HashMap::new();
        let mut util_num_by_base: HashMap<String, f64> = HashMap::new();
        let mut avg_q_by_base: HashMap<String, f64> = HashMap::new();
        for node in &self.config.graph.nodes {
            let base = node.base.clone();
            let cap = if base == "CPU" || base == "GPU" {
                node.memory_gb.max(0.0)
            } else if base == "QA" || base == "DQC" {
                (node.qubits.max(0)) as f64
            } else {
                (node.num_devices.max(1)) as f64
            };
            *capacity_by_base.entry(base.clone()).or_insert(0.0) += cap;
            *util_num_by_base.entry(base.clone()).or_insert(0.0) +=
                self.device_busy_s.get(&node.id).copied().unwrap_or(0.0);
            *avg_q_by_base.entry(base).or_insert(0.0) +=
                self.queue_area.get(&node.id).copied().unwrap_or(0.0);
        }
        let mut qec_fluid_conservation_floor_s = 0.0_f64;
        if self.qec_uses_stage_queue_fluid() {
            if let Some(busy) = util_num_by_base.get("QEC_DEDICATED").copied() {
                let cap = capacity_by_base
                    .get("QEC_DEDICATED")
                    .copied()
                    .unwrap_or(1.0)
                    .max(1.0);
                qec_fluid_conservation_floor_s = (busy / cap).max(0.0);
                total_time_s = total_time_s.max(qec_fluid_conservation_floor_s);
            }
        }
        let throughput = if total_time_s > 0.0 {
            jobs_completed as f64 / total_time_s
        } else {
            0.0
        };
        let mut busy_by_base: HashMap<String, f64> = HashMap::new();
        let mut util_cap_by_base: HashMap<String, f64> = HashMap::new();
        for (base, busy) in &util_num_by_base {
            let cap = capacity_by_base.get(base).copied().unwrap_or(0.0);
            let util = if total_time_s > 0.0 && cap > 0.0 {
                *busy / (total_time_s * cap)
            } else {
                0.0
            };
            busy_by_base.insert(base.clone(), *busy);
            util_cap_by_base.insert(base.clone(), util);
        }
        let mut util_by_base: HashMap<String, f64> = HashMap::new();
        if total_time_s > 0.0 {
            for (base, busy_wall) in &self.busy_wall_by_base {
                util_by_base.insert(base.clone(), busy_wall / total_time_s);
            }
        }
        if total_time_s > 0.0 {
            let mut group_counts: HashMap<String, usize> = HashMap::new();
            for node in &self.config.graph.nodes {
                *group_counts.entry(node.base.clone()).or_insert(0) += 1;
            }
            for (base, v) in avg_q_by_base.iter_mut() {
                *v /= total_time_s;
                let denom = group_counts.get(base).copied().unwrap_or(1).max(1) as f64;
                *v /= denom;
            }
        } else {
            avg_q_by_base.clear();
        }
        let mut subroutine_service_time_s: HashMap<String, f64> = HashMap::new();
        let mut subroutine_wait_time_s: HashMap<String, f64> = HashMap::new();
        for (stage, t) in &self.stage_service_time_s {
            if let Some(name) = Self::stage_subroutine(stage) {
                *subroutine_service_time_s
                    .entry(name.to_string())
                    .or_insert(0.0) += *t;
            }
        }
        for (stage, t) in &self.stage_wait_time_s {
            if let Some(name) = Self::stage_subroutine(stage) {
                *subroutine_wait_time_s
                    .entry(name.to_string())
                    .or_insert(0.0) += *t;
            }
        }
        let orch_stages = [
            "SEND_QA",
            "RECV_QA",
            "SEND_DQC",
            "RECV_DQC",
            "QA_CTRL_PROGRAM",
            "QA_CTRL_READOUT",
            "DQC_CTRL_STAGE",
            "DQC_CTRL_READOUT",
            "QA_BATCH",
            "DQC_BATCH",
            "QEC_READOUT",
            "QEC_SYNDROME_TX",
            "QEC_FEEDBACK_TX",
            "QEC_CTRL_APPLY",
            "COMPILATION_ANALYZE",
            "COMPILATION_ROUTE",
            "COMPILATION_IR_TX",
            "CUT_SELECT",
            "CUT_METADATA_TX",
            "CUT_PREPARE",
            "CUT_RESULT_TX",
            "CUT_RECONSTRUCT",
            "QEM_CALIBRATE",
            "QEM_CALIB_TX",
            "QEM_APPLY",
        ];
        let orchestration_service_time_s: f64 = orch_stages
            .iter()
            .map(|st| self.stage_service_time_s.get(*st).copied().unwrap_or(0.0))
            .sum();
        let orchestration_wait_time_s: f64 = orch_stages
            .iter()
            .map(|st| self.stage_wait_time_s.get(*st).copied().unwrap_or(0.0))
            .sum();
        let orchestration_time_s = orchestration_service_time_s + orchestration_wait_time_s;
        if self.qec_is_fluid() {
            let fluid_service = self.qec_fluid_service_equiv_s.values().sum::<f64>();
            *subroutine_service_time_s
                .entry("qec".to_string())
                .or_insert(0.0) += fluid_service;
            *subroutine_wait_time_s
                .entry("qec".to_string())
                .or_insert(0.0) += self.qec_fluid_stall_overhead_s;
        }
        let qec_stage_service_names = [
            "QEC_READOUT",
            "QEC_SYNDROME_TX",
            "QEC_DECODE",
            "QEC_FEEDBACK_TX",
            "QEC_CTRL_APPLY",
        ];
        let qec_stage_bottleneck_service = qec_stage_service_names
            .iter()
            .filter_map(|st| self.stage_service_time_s.get(*st).map(|v| (*st, *v)))
            .max_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(Ordering::Equal))
            .map(|(st, _)| st.to_string())
            .unwrap_or_default();
        let qec_stage_bottleneck_wait = qec_stage_service_names
            .iter()
            .filter_map(|st| self.stage_wait_time_s.get(*st).map(|v| (*st, *v)))
            .max_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(Ordering::Equal))
            .map(|(st, _)| st.to_string())
            .unwrap_or_default();
        let mut notes = vec![
            "phase_8_native_skeleton".to_string(),
            "event_driven_pre_normalized_tasks".to_string(),
            "route_aware_transfers".to_string(),
            "controller_batch_events".to_string(),
            format!("dqc_mode={}", self.dqc_mode()?),
            format!("policy={}", self.config.policy.name),
            format!(
                "compilation={}",
                if self.config.runtime.compilation.enabled {
                    1
                } else {
                    0
                }
            ),
            format!(
                "qem={}",
                if self.config.runtime.qem.enabled {
                    1
                } else {
                    0
                }
            ),
            format!(
                "cutting={}",
                if self.config.runtime.cutting.enabled {
                    1
                } else {
                    0
                }
            ),
            format!(
                "qec={}",
                if self.config.runtime.qec.enabled {
                    1
                } else {
                    0
                }
            ),
            format!(
                "arrival={}",
                if self.config.runtime.arrival.mode.is_empty() {
                    "static".to_string()
                } else {
                    self.config.runtime.arrival.mode.clone()
                }
            ),
            format!(
                "quality={}",
                if self.config.runtime.quality.enabled {
                    1
                } else {
                    0
                }
            ),
            format!(
                "planning={}",
                if self.config.runtime.planning.enabled {
                    1
                } else {
                    0
                }
            ),
        ];
        let qec_model = self.config.runtime.qec.model.trim().to_ascii_lowercase();
        if matches!(
            qec_model.as_str(),
            "fluid_dynamic"
                | "fluid_precomputed"
                | "fluid_stage_queue"
                | "fluid_chunked_stage_queue"
                | "fluid_chunked_stage_queue_poplog"
                | "fluid_chunked_stage_queue_tail"
                | "fluid_chunked_stage_queue_poplog_tail"
                | "fluid_chunked_stage_queue_lightcap"
                | "fluid_shared_resource_slack"
                | "fluid_auto_stage_queue"
        ) {
            notes.push("experimental_qec_fluid_model_non_claim".to_string());
            self.inc_qec_debug_counter("experimental_qec_fluid_model_non_claim");
        }
        if qec_fluid_conservation_floor_s > raw_total_time_s {
            notes.push("qec_fluid_resource_conservation_floor".to_string());
            self.qec_debug_counters.insert(
                "qec_fluid_conservation_floor_ticks".to_string(),
                (qec_fluid_conservation_floor_s * 1.0e12).round().max(0.0) as u64,
            );
        }
        if matches!(
            qec_model.as_str(),
            "windowed_qec" | "predictive_windowed_qec"
        ) {
            notes.push("experimental_qec_windowed_model_non_claim".to_string());
            self.inc_qec_debug_counter("experimental_qec_windowed_model_non_claim");
        }
        if self.qec_typed_path_used {
            notes.push("typed_full_stage_qec".to_string());
        }
        if self.qec_policy_signature_used {
            notes.push("policy_decision_signatures".to_string());
        }
        if self.dense_engine_resource_ids_used {
            notes.push("dense_engine_resource_ids".to_string());
        }
        if self.dense_metric_arrays_used {
            notes.push("dense_metric_arrays".to_string());
        }
        if self.qec_dense_resource_ids_used {
            notes.push("dense_qec_resource_ids".to_string());
        }
        if self.qec_typed_profiles_used {
            notes.push("typed_qec_profiles".to_string());
        }
        if self.qec_typed_queue_events_used {
            notes.push("typed_qec_queue_events".to_string());
        }
        if self.qec_typed_buffers_used || self.qec_buffer_peak_bytes > 0 {
            notes.push("typed_qec_buffers".to_string());
        }
        match self.reservation_trace_mode {
            ReservationTraceMode::Off => {}
            ReservationTraceMode::Memory => {}
            ReservationTraceMode::Streaming => {
                notes.push("reservation_trace_streamed".to_string());
                notes.push(format!(
                    "reservation_trace_stream_rows={}",
                    self.reservation_trace_total_rows
                ));
                notes.push(format!(
                    "reservation_trace_stream_shards={}",
                    self.reservation_trace_stream_shard_idx
                ));
                if let Some(dir) = &self.reservation_trace_stream_dir {
                    notes.push(format!("reservation_trace_stream_dir={}", dir.display()));
                }
            }
            ReservationTraceMode::Sampled => {
                notes.push("reservation_trace_sampled".to_string());
                notes.push(format!(
                    "reservation_trace_sample_rows={}",
                    self.reservation_trace_sample_rows
                ));
                notes.push(format!(
                    "reservation_trace_total_rows={}",
                    self.reservation_trace_total_rows
                ));
            }
            ReservationTraceMode::Digest => {
                notes.push("reservation_trace_digest".to_string());
                notes.push(format!(
                    "reservation_trace_total_rows={}",
                    self.reservation_trace_total_rows
                ));
            }
        }
        if self.reservation_trace_mode != ReservationTraceMode::Memory {
            notes.push("reservation_trace_omitted".to_string());
        }

        let reservation_trace_metadata = self.reservation_trace_metadata();
        Ok(NativeSummary {
            engine: "rust_skeleton".to_string(),
            schema_version: self.config.schema_version,
            jobs_submitted: self.original_job_count,
            jobs_completed,
            job_end_s,
            qec_start_s,
            qec_final_apply_s,
            total_time_s,
            throughput_jobs_per_s: throughput,
            policy: self.config.policy.name.clone(),
            makespan_mean_s,
            makespan_p50_s: q(0.50),
            makespan_p95_s: q(0.95),
            makespan_p99_s: q(0.99),
            notes,
            stage_count: self.stage_count,
            stage_service_time_s: Self::canonicalize_aggregate_metric_map(
                self.stage_service_time_s,
            ),
            stage_wait_time_s: Self::canonicalize_aggregate_metric_map(self.stage_wait_time_s),
            batch_count: self.batch_count,
            device_busy_s: Self::canonicalize_aggregate_metric_map(self.device_busy_s),
            busy_by_base: Self::canonicalize_aggregate_metric_map(busy_by_base),
            util_by_base,
            util_cap_by_base,
            avg_q_by_base,
            subroutine_service_time_s,
            subroutine_wait_time_s,
            orchestration_time_s,
            qec_stage_bottleneck_service,
            qec_stage_bottleneck_wait,
            qec_fluid_stall_overhead_s: self.qec_fluid_stall_overhead_s,
            qec_fluid_rounds_total: self.qec_fluid_rounds_total,
            qec_fluid_service_equiv_s: self.qec_fluid_service_equiv_s,
            qec_fluid_rho: self.qec_fluid_rho,
            qec_fluid_rho_peak: self.qec_fluid_rho_peak,
            qec_fluid_active_dqc_peak: self.qec_fluid_active_dqc_peak,
            subroutine_memory_peak_gb: self.subroutine_memory_peak_gb,
            subroutine_buffer_peak_bytes: self.subroutine_buffer_peak_bytes,
            qec_debug_counters: self.qec_debug_counters,
            reservation_trace_metadata,
            reservation_trace: self.reservation_trace,
        })
    }
}
