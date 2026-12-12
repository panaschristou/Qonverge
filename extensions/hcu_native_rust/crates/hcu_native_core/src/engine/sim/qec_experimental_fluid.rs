use super::*;
use std::collections::HashSet;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum QecStageQueueRetentionVariant {
    Saturated,
    PopulationLog,
    TailBoost,
    PopulationLogTail,
    LightLoadCap,
}

impl Engine {
    pub(super) fn qec_is_fluid(&self) -> bool {
        self.config.runtime.qec.enabled
            && matches!(
                self.config.runtime.qec.model.trim().to_lowercase().as_str(),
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
            )
    }

    pub(super) fn qec_uses_dynamic_fluid(&self) -> bool {
        self.config.runtime.qec.enabled
            && self
                .config
                .runtime
                .qec
                .model
                .trim()
                .eq_ignore_ascii_case("fluid_dynamic")
    }

    pub(super) fn qec_uses_stage_queue_fluid(&self) -> bool {
        self.config.runtime.qec.enabled
            && matches!(
                self.config
                    .runtime
                    .qec
                    .model
                    .trim()
                    .to_ascii_lowercase()
                    .as_str(),
                "fluid_stage_queue"
                    | "fluid_chunked_stage_queue"
                    | "fluid_chunked_stage_queue_poplog"
                    | "fluid_chunked_stage_queue_tail"
                    | "fluid_chunked_stage_queue_poplog_tail"
                    | "fluid_chunked_stage_queue_lightcap"
                    | "fluid_shared_resource_slack"
                    | "fluid_auto_stage_queue"
            )
    }

    fn qec_uses_chunked_stage_queue_fluid(&self) -> bool {
        self.config.runtime.qec.enabled
            && matches!(
                self.config
                    .runtime
                    .qec
                    .model
                    .trim()
                    .to_ascii_lowercase()
                    .as_str(),
                "fluid_chunked_stage_queue"
                    | "fluid_chunked_stage_queue_poplog"
                    | "fluid_chunked_stage_queue_tail"
                    | "fluid_chunked_stage_queue_poplog_tail"
                    | "fluid_chunked_stage_queue_lightcap"
                    | "fluid_shared_resource_slack"
                    | "fluid_auto_stage_queue"
            )
    }

    fn qec_uses_shared_resource_slack_fluid(&self) -> bool {
        self.config.runtime.qec.enabled
            && self
                .config
                .runtime
                .qec
                .model
                .trim()
                .eq_ignore_ascii_case("fluid_shared_resource_slack")
    }

    fn qec_uses_auto_stage_queue_fluid(&self) -> bool {
        self.config.runtime.qec.enabled
            && self
                .config
                .runtime
                .qec
                .model
                .trim()
                .eq_ignore_ascii_case("fluid_auto_stage_queue")
    }

    fn qec_stage_queue_retention_variant(&self) -> QecStageQueueRetentionVariant {
        match self
            .config
            .runtime
            .qec
            .model
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "fluid_chunked_stage_queue" => QecStageQueueRetentionVariant::LightLoadCap,
            "fluid_chunked_stage_queue_poplog" => QecStageQueueRetentionVariant::PopulationLog,
            "fluid_chunked_stage_queue_tail" => QecStageQueueRetentionVariant::TailBoost,
            "fluid_chunked_stage_queue_poplog_tail" => {
                QecStageQueueRetentionVariant::PopulationLogTail
            }
            "fluid_chunked_stage_queue_lightcap" => QecStageQueueRetentionVariant::LightLoadCap,
            "fluid_shared_resource_slack" => QecStageQueueRetentionVariant::LightLoadCap,
            "fluid_auto_stage_queue" => QecStageQueueRetentionVariant::LightLoadCap,
            _ => QecStageQueueRetentionVariant::Saturated,
        }
    }

    fn qec_stage_queue_light_shared_resource_slack(decode_base: &str, demands: &QecDemand) -> bool {
        if !matches!(decode_base, "CPU" | "GPU") {
            return false;
        }
        let endpoint_s = demands.syndrome_link.max(0.0) + demands.feedback_link.max(0.0);
        if endpoint_s <= 0.0 {
            return false;
        }
        demands.decode.max(0.0) <= 0.5 * endpoint_s
    }

    fn qec_stage_queue_heavy_shared_tail_s(
        decode_base: &str,
        qec_service_s: f64,
        decode_s: f64,
        syndrome_link_s: f64,
        feedback_link_s: f64,
        dqc_population_pressure: f64,
    ) -> f64 {
        if !matches!(decode_base, "CPU" | "GPU") {
            return 0.0;
        }
        let endpoint_s = syndrome_link_s.max(0.0) + feedback_link_s.max(0.0);
        if endpoint_s <= 0.0 || decode_s.max(0.0) <= 0.5 * endpoint_s {
            return 0.0;
        }
        let service = qec_service_s.max(0.0);
        if service <= 0.0 {
            return 0.0;
        }
        let population = dqc_population_pressure.max(1.0);
        let population_fraction = (population - 1.0).max(0.0) / population;
        if population_fraction <= 0.0 {
            return 0.0;
        }
        let decode = decode_s.max(0.0);
        let decode_fraction = decode / (decode + endpoint_s).max(1e-12);
        let decode_weight = if decode_base == "GPU" { 0.28 } else { 0.10 };
        let coefficient = 0.08 + decode_weight * decode_fraction;
        (0.40 * service).min(coefficient * service * population_fraction)
    }

    fn qec_stage_queue_light_single_shared_tail_s(
        decode_base: &str,
        decode_s: f64,
        syndrome_link_s: f64,
        feedback_link_s: f64,
        dqc_population_pressure: f64,
    ) -> f64 {
        if !matches!(decode_base, "CPU" | "GPU") {
            return 0.0;
        }
        if dqc_population_pressure.max(1.0) > 1.0 {
            return 0.0;
        }
        let endpoint_s = syndrome_link_s.max(0.0) + feedback_link_s.max(0.0);
        if endpoint_s <= 0.0 || decode_s.max(0.0) > 0.5 * endpoint_s {
            return 0.0;
        }
        0.10 * endpoint_s
    }

    fn qec_stage_queue_stage_capacities(
        &self,
        decode_dev: &str,
        demands: &QecDemand,
    ) -> (f64, f64, f64, f64, f64) {
        let ctrl_capacity = self.qec_fluid_capacity("ctrl").max(1.0);
        let decode_capacity = self.qec_fluid_capacity("decode").max(1.0);
        let decode_base = self
            .resources
            .get(decode_dev)
            .map(|r| r.spec.base.as_str())
            .unwrap_or(decode_dev);
        let mut syndrome_capacity = self.qec_fluid_capacity("syndrome_link").max(1.0);
        let mut feedback_capacity = self.qec_fluid_capacity("feedback_link").max(1.0);
        let mut decode_endpoint_coupling =
            self.qec_stage_queue_decode_endpoint_coupling(decode_dev, demands);
        let use_shared_slack = self.qec_uses_shared_resource_slack_fluid()
            || (self.qec_uses_auto_stage_queue_fluid()
                && Self::qec_stage_queue_light_shared_resource_slack(decode_base, demands));
        if use_shared_slack && matches!(decode_base, "CPU" | "GPU") {
            syndrome_capacity = decode_capacity;
            feedback_capacity = decode_capacity;
            decode_endpoint_coupling = 0.0;
        } else if decode_base == "DQC_CTRL" {
            syndrome_capacity = ctrl_capacity;
            feedback_capacity = ctrl_capacity;
            decode_endpoint_coupling = 0.0;
        }
        (
            ctrl_capacity,
            syndrome_capacity,
            decode_capacity,
            feedback_capacity,
            decode_endpoint_coupling.clamp(0.0, 1.0),
        )
    }

    fn qec_stage_queue_completion_s(
        rounds: i64,
        cycle_s: f64,
        readout_s: f64,
        syndrome_tx_s: f64,
        decode_s: f64,
        feedback_tx_s: f64,
        apply_s: f64,
        ctrl_capacity: f64,
        syndrome_link_capacity: f64,
        decode_capacity: f64,
        feedback_link_capacity: f64,
        backlog_limit: i64,
        decode_endpoint_coupling: f64,
    ) -> f64 {
        let r = rounds.max(0);
        if r <= 0 {
            return 0.0;
        }
        let ctrl_cap = ctrl_capacity.max(1.0);
        let syndrome_cap = syndrome_link_capacity.max(1.0);
        let decode_cap = decode_capacity.max(1.0);
        let feedback_cap = feedback_link_capacity.max(1.0);
        let stages = [
            readout_s.max(0.0) / ctrl_cap,
            syndrome_tx_s.max(0.0) / syndrome_cap,
            decode_s.max(0.0) / decode_cap,
            feedback_tx_s.max(0.0) / feedback_cap,
            apply_s.max(0.0) / ctrl_cap,
        ];
        let _ = backlog_limit;
        let first_round_latency: f64 = stages.iter().copied().sum();
        let bottleneck_spacing = if decode_endpoint_coupling > 0.0 {
            let ctrl_lane = stages[0] + stages[4];
            let decode_endpoint_uncoupled = stages[1].max(stages[2]).max(stages[3]);
            let decode_endpoint_sum = stages[1] + stages[2] + stages[3];
            let coupling = decode_endpoint_coupling.clamp(0.0, 1.0);
            let decode_endpoint_lane = decode_endpoint_uncoupled
                + coupling * (decode_endpoint_sum - decode_endpoint_uncoupled);
            cycle_s.max(1e-12).max(ctrl_lane).max(decode_endpoint_lane)
        } else {
            stages.iter().copied().fold(cycle_s.max(1e-12), f64::max)
        };
        cycle_s.max(1e-12) + first_round_latency + ((r - 1) as f64) * bottleneck_spacing
    }

    fn qec_record_stage_queue_aggregate_load(
        &mut self,
        job_id: i64,
        rounds: f64,
        demands: &QecDemand,
    ) {
        if rounds <= 0.0 {
            return;
        }
        let ctrl = self
            .first_device_by_base("DQC_CTRL")
            .unwrap_or_else(|| "DQC_CTRL".to_string());
        let decode_dev = self.qec_decode_device();

        let readout_s = self.qec_fluid_ctrl_readout_s().max(0.0) * rounds;
        let apply_s = self.qec_fluid_ctrl_apply_s().max(0.0) * rounds;
        let syndrome_s = demands.syndrome_link.max(0.0) * rounds;
        let decode_s = demands.decode.max(0.0) * rounds;
        let feedback_s = demands.feedback_link.max(0.0) * rounds;
        let stage_counts = rounds.round().max(0.0) as usize;

        for (stage, service_s) in [
            ("QEC_READOUT", readout_s),
            ("QEC_CTRL_APPLY", apply_s),
            ("QEC_SYNDROME_TX", syndrome_s),
            ("QEC_DECODE", decode_s),
            ("QEC_FEEDBACK_TX", feedback_s),
        ] {
            if service_s > 0.0 {
                self.add_stage_service(stage, service_s);
                let entry = self.stage_count.entry(stage.to_string()).or_insert(0);
                *entry = entry.saturating_add(stage_counts);
            }
        }

        self.add_device_busy(&ctrl, readout_s + apply_s);
        self.add_device_busy(&decode_dev, syndrome_s + decode_s + feedback_s);
        self.add_qec_debug_counter("qec_fluid_stage_queue_aggregate_segments", 1);
        self.add_qec_debug_counter(
            "qec_fluid_stage_queue_aggregate_rounds",
            stage_counts as u64,
        );
        self.add_qec_debug_counter(
            "qec_fluid_stage_queue_aggregate_job_signature",
            job_id.max(0) as u64,
        );
    }

    fn qec_stage_queue_decode_endpoint_coupling(
        &self,
        decode_dev: &str,
        demands: &QecDemand,
    ) -> f64 {
        if demands.syndrome_link.max(0.0) + demands.feedback_link.max(0.0) <= 0.0 {
            return 0.0;
        }
        let decode_base = self
            .resources
            .get(decode_dev)
            .map(|r| r.spec.base.as_str())
            .unwrap_or(decode_dev);
        match decode_base {
            "DQC_CTRL" | "QEC_DEDICATED" => 0.0,
            "GPU" => 1.0,
            "CPU" => (1.0 / self.qec_fluid_capacity("decode").max(1.0)).min(0.5),
            _ => 0.5,
        }
    }

    fn qec_stage_queue_downstream_backpressure_weight(
        &self,
        decode_dev: &str,
        decode_endpoint_coupling: f64,
    ) -> f64 {
        let decode_base = self
            .resources
            .get(decode_dev)
            .map(|r| r.spec.base.as_str())
            .unwrap_or(decode_dev);
        match decode_base {
            "GPU" => 0.5,
            "CPU" => 0.25 * decode_endpoint_coupling.clamp(0.0, 1.0),
            _ => 0.25 * decode_endpoint_coupling.clamp(0.0, 1.0),
        }
    }

    fn qec_stage_queue_effective_duration_s(
        nominal_s: f64,
        protected_s: f64,
        completion_s: f64,
        rounds: f64,
        demands: &QecDemand,
        downstream_backpressure_s: f64,
        downstream_backpressure_weight: f64,
    ) -> f64 {
        let guard_s = nominal_s.max(0.0) + (completion_s - protected_s.max(0.0)).max(0.0);
        let qec_service_s = rounds.max(0.0)
            * (demands.ctrl.max(0.0)
                + demands.decode.max(0.0)
                + demands.syndrome_link.max(0.0)
                + demands.feedback_link.max(0.0));
        let load_ratio = qec_service_s / protected_s.max(1e-12);
        let drain_blend = ((load_ratio - 0.5) / 4.0).clamp(0.0, 1.0);
        let backpressure_s =
            downstream_backpressure_s.max(0.0) * downstream_backpressure_weight.clamp(0.0, 1.0);
        completion_s.max(0.0)
            + drain_blend * (guard_s.max(0.0) - completion_s.max(0.0))
            + backpressure_s
    }

    fn qec_stage_queue_retention_s(
        rounds: f64,
        qec_service_s: f64,
        protected_s: f64,
        completion_s: f64,
        active_dqc: usize,
        dqc_queue_pressure: f64,
        dqc_queue_density: f64,
        dqc_population_pressure: f64,
        retention_variant: QecStageQueueRetentionVariant,
    ) -> f64 {
        let active = active_dqc.max(1);
        if active <= 1 {
            return 0.0;
        }
        let pressure = dqc_queue_pressure.max(0.0);
        if pressure <= 1.0 {
            return 0.0;
        }
        let density = dqc_queue_density.max(0.0);
        let density_threshold = 1.5;
        if density <= density_threshold {
            return 0.0;
        }
        let population_pressure = dqc_population_pressure.max(0.0);
        if population_pressure <= 1.0 {
            return 0.0;
        }
        let service = qec_service_s.max(0.0);
        if service <= 0.0 || rounds <= 0.0 {
            return 0.0;
        }
        let protected = protected_s.max(1e-12);
        let completion = completion_s.max(0.0);
        let concurrent_fraction = ((active - 1) as f64) / (active as f64);
        let backlog_fraction = ((pressure - 1.0).max(0.0) / 3.0).clamp(0.0, 1.0);
        let density_fraction = ((density - density_threshold).max(0.0) / 1.5).clamp(0.0, 1.0);
        let population_fraction = match retention_variant {
            QecStageQueueRetentionVariant::PopulationLog
            | QecStageQueueRetentionVariant::PopulationLogTail => {
                population_pressure.max(1.0).log2().max(0.0).min(3.0)
            }
            _ => (population_pressure - 1.0).max(0.0).clamp(0.0, 1.0),
        };
        let drain_pressure = ((completion - protected).max(0.0)) / protected;
        let drain_discount = 1.0 / (1.0 + drain_pressure * drain_pressure);
        let tail_multiplier = match retention_variant {
            QecStageQueueRetentionVariant::TailBoost
            | QecStageQueueRetentionVariant::PopulationLogTail => {
                1.0 + 0.35 * (pressure - 2.0).max(0.0).min(2.0)
            }
            _ => 1.0,
        };
        let retention = 6.4
            * service
            * concurrent_fraction
            * backlog_fraction
            * density_fraction
            * population_fraction
            * drain_discount
            * tail_multiplier;
        let cap_multiplier = match retention_variant {
            QecStageQueueRetentionVariant::LightLoadCap => {
                let load_ratio = service / protected;
                let lightness = 1.0 / (1.0 + (load_ratio / 2.0) * (load_ratio / 2.0));
                let population_boost = 1.0 - (1.0 / population_pressure);
                1.0 + 1.1 * population_boost.max(0.0) * lightness
            }
            _ => 1.0,
        };
        (0.95 * service * cap_multiplier).min(retention)
    }

    fn qec_dqc_queue_pressure(&self) -> f64 {
        let mut demand = 0usize;
        let mut capacity = 0usize;
        for state in self.resources.values() {
            if state.spec.base == "DQC" {
                demand += state.queue.len() + state.devices_in_use;
                capacity += state.spec.num_devices.max(1) as usize;
            }
        }
        if capacity == 0 {
            1.0
        } else {
            (demand as f64) / (capacity as f64)
        }
    }

    fn qec_dqc_queue_density(&self) -> f64 {
        if self.now <= 0.0 {
            return 0.0;
        }
        let mut area = 0.0_f64;
        let mut capacity = 0usize;
        for state in self.resources.values() {
            if state.spec.base == "DQC" {
                area += self.queue_area.get(&state.spec.id).copied().unwrap_or(0.0);
                capacity += state.spec.num_devices.max(1) as usize;
            }
        }
        if capacity == 0 {
            0.0
        } else {
            area / self.now.max(1e-12) / (capacity as f64)
        }
    }

    fn qec_dqc_population_pressure(&self) -> f64 {
        let mut capacity = 0usize;
        for state in self.resources.values() {
            if state.spec.base == "DQC" {
                capacity += state.spec.num_devices.max(1) as usize;
            }
        }
        let workload_classes: HashSet<&str> = self
            .jobs
            .iter()
            .filter_map(|job| {
                let workload = job.workload.trim();
                if workload.is_empty() {
                    None
                } else {
                    Some(workload)
                }
            })
            .collect();
        let baseline = workload_classes.len().max(1);
        if capacity == 0 {
            1.0
        } else {
            (self.original_job_count.max(1) as f64) / (capacity.max(baseline) as f64)
        }
    }

    pub(super) fn qec_fluid_capacity(&self, key: &str) -> f64 {
        let base_capacity = |base: &str| -> f64 {
            self.config
                .graph
                .nodes
                .iter()
                .filter(|n| n.base == base)
                .map(|n| n.num_devices.max(1) as f64)
                .sum::<f64>()
                .max(1.0)
        };
        match key {
            "ctrl" => base_capacity("DQC_CTRL"),
            "decode" => {
                let decode_base = if self
                    .config
                    .runtime
                    .qec
                    .compute_mode
                    .trim()
                    .eq_ignore_ascii_case("dedicated")
                {
                    "QEC_DEDICATED".to_string()
                } else {
                    self.find_device(&self.config.runtime.qec.decode_device)
                        .and_then(|dev| self.resources.get(&dev).map(|r| r.spec.base.clone()))
                        .unwrap_or_else(|| "GPU".to_string())
                };
                if decode_base == "DQC_CTRL" {
                    self.qec_fluid_capacity("ctrl")
                } else {
                    base_capacity(&decode_base)
                }
            }
            "syndrome_link" | "feedback_link" => base_capacity("DQC_CTRL"),
            _ => 1.0,
        }
        .max(1.0)
    }

    pub(super) fn group_names_count(&self, base: &str) -> usize {
        self.config
            .graph
            .nodes
            .iter()
            .filter(|n| n.base == base)
            .count()
            .max(1)
    }

    pub(super) fn qec_fluid_penalty(&self, rho: f64) -> f64 {
        let cap = self.config.runtime.qec.fluid_max_rho.clamp(1e-6, 0.999_999);
        let x = rho.clamp(0.0, cap);
        1.0 / (1.0 - x).max(1e-6)
    }

    pub(super) fn qec_fluid_refresh_rho(&mut self) {
        for key in QecDemand::KEYS {
            let cap = self.qec_fluid_capacity(key);
            let rho = (self.qec_fluid_rate_sum.get(key) / cap)
                .clamp(0.0, self.config.runtime.qec.fluid_max_rho.max(0.0));
            self.qec_fluid_rho.insert(key.to_string(), rho);
            let peak = self
                .qec_fluid_rho_peak
                .entry(key.to_string())
                .or_insert(0.0);
            *peak = (*peak).max(rho);
        }
    }

    pub(super) fn qec_fluid_round_demand(&self, job_id: i64, dqc_device: &str) -> QecDemand {
        let ctrl = self
            .first_device_by_base("DQC_CTRL")
            .unwrap_or_else(|| "DQC_CTRL".to_string());
        let decode_dev = self.qec_decode_device();
        let syndrome_bytes = self.qec_syndrome_bytes_for_job(job_id);
        let feedback_bytes = self.qec_feedback_bytes_for_job(job_id);
        let transfer_scale = self.config.runtime.qec.transfer_scale.max(0.0);
        let syndrome_tx = if decode_dev != ctrl {
            let base = self
                .edge_time_s(&ctrl, &decode_dev, syndrome_bytes)
                .unwrap_or(0.0)
                * transfer_scale;
            self.qec_expected_grounded_qec_duration_s(
                "QEC_SYNDROME_TX",
                &decode_dev,
                base,
                syndrome_bytes,
                &ctrl,
                &decode_dev,
            )
        } else {
            0.0
        };
        let feedback_tx = if decode_dev != ctrl {
            let base = self
                .edge_time_s(&decode_dev, &ctrl, feedback_bytes)
                .unwrap_or(0.0)
                * transfer_scale;
            self.qec_expected_grounded_qec_duration_s(
                "QEC_FEEDBACK_TX",
                &decode_dev,
                base,
                feedback_bytes,
                &decode_dev,
                &ctrl,
            )
        } else {
            0.0
        };
        let (_decode_first_s, decode_steady_s) = self.qec_decode_profile_values(job_id);
        let decode_steady_s = self.qec_expected_grounded_qec_duration_s(
            "QEC_DECODE",
            &decode_dev,
            decode_steady_s,
            0,
            &decode_dev,
            &decode_dev,
        );
        let _ = dqc_device;
        QecDemand {
            ctrl: self.qec_fluid_ctrl_readout_s().max(0.0) + self.qec_fluid_ctrl_apply_s().max(0.0),
            decode: decode_steady_s.max(0.0),
            syndrome_link: syndrome_tx.max(0.0),
            feedback_link: feedback_tx.max(0.0),
        }
    }

    fn qec_fluid_ctrl_readout_s(&self) -> f64 {
        let ctrl = self
            .first_device_by_base("DQC_CTRL")
            .unwrap_or_else(|| "DQC_CTRL".to_string());
        self.qec_expected_grounded_qec_duration_s(
            "QEC_READOUT",
            &ctrl,
            self.config.runtime.qec.ctrl_readout_s.max(0.0)
                * self.config.runtime.qec.controller_scale.max(0.0),
            0,
            &ctrl,
            &ctrl,
        )
    }

    fn qec_fluid_ctrl_apply_s(&self) -> f64 {
        let ctrl = self
            .first_device_by_base("DQC_CTRL")
            .unwrap_or_else(|| "DQC_CTRL".to_string());
        self.qec_expected_grounded_qec_duration_s(
            "QEC_CTRL_APPLY",
            &ctrl,
            self.config.runtime.qec.ctrl_apply_s.max(0.0)
                * self.config.runtime.qec.controller_scale.max(0.0),
            0,
            &ctrl,
            &ctrl,
        )
    }

    pub(super) fn qec_fluid_prepare_duration(
        &mut self,
        job_id: i64,
        task_idx: usize,
        task: &NativeStageTask,
        duration_s: f64,
    ) -> f64 {
        if !self.qec_is_fluid() {
            return duration_s.max(0.0);
        }
        let nominal = duration_s.max(0.0);
        if Self::task_stage_kind(task) != StageKind::Dqc {
            return nominal;
        }
        let protected_s = self.qec_protected_exec_s_for_job(job_id, nominal);
        let rounds = self.qec_derived_rounds(protected_s).max(1) as f64;
        let cycle_s = if self.config.runtime.qec.cycle_s > 0.0 {
            self.config.runtime.qec.cycle_s
        } else {
            (protected_s / rounds).max(1e-9)
        };
        let demands = self.qec_fluid_round_demand(job_id, &task.device);
        if self.qec_uses_stage_queue_fluid() {
            let decode_dev = self.qec_decode_device();
            let (
                ctrl_capacity,
                syndrome_link_capacity,
                decode_capacity,
                feedback_link_capacity,
                decode_endpoint_coupling,
            ) = self.qec_stage_queue_stage_capacities(&decode_dev, &demands);
            let completion_s = Self::qec_stage_queue_completion_s(
                rounds as i64,
                cycle_s,
                self.qec_fluid_ctrl_readout_s(),
                demands.syndrome_link,
                demands.decode,
                demands.feedback_link,
                self.qec_fluid_ctrl_apply_s(),
                ctrl_capacity,
                syndrome_link_capacity,
                decode_capacity,
                feedback_link_capacity,
                self.config.runtime.qec.backlog_limit,
                decode_endpoint_coupling,
            );
            let completion_uncoupled_s = Self::qec_stage_queue_completion_s(
                rounds as i64,
                cycle_s,
                self.qec_fluid_ctrl_readout_s(),
                demands.syndrome_link,
                demands.decode,
                demands.feedback_link,
                self.qec_fluid_ctrl_apply_s(),
                ctrl_capacity,
                syndrome_link_capacity,
                decode_capacity,
                feedback_link_capacity,
                self.config.runtime.qec.backlog_limit,
                0.0,
            );
            let extra = (completion_s - protected_s).max(0.0);
            self.qec_record_stage_queue_aggregate_load(job_id, rounds, &demands);
            let downstream_backpressure_s = (completion_s - completion_uncoupled_s).max(0.0);
            let downstream_backpressure_weight = self
                .qec_stage_queue_downstream_backpressure_weight(
                    &decode_dev,
                    decode_endpoint_coupling,
                );
            let effective_s = Self::qec_stage_queue_effective_duration_s(
                nominal,
                protected_s,
                completion_s,
                rounds,
                &demands,
                downstream_backpressure_s,
                downstream_backpressure_weight,
            );
            let qec_service_s = rounds
                * (demands.ctrl.max(0.0)
                    + demands.decode.max(0.0)
                    + demands.syndrome_link.max(0.0)
                    + demands.feedback_link.max(0.0));
            let retention_s = if self.qec_uses_chunked_stage_queue_fluid() {
                let dqc_population_pressure = self.qec_dqc_population_pressure();
                let mut retention = Self::qec_stage_queue_retention_s(
                    rounds,
                    qec_service_s,
                    protected_s,
                    completion_s,
                    self.qec_fluid_active_dqc + 1,
                    self.qec_dqc_queue_pressure(),
                    self.qec_dqc_queue_density(),
                    dqc_population_pressure,
                    self.qec_stage_queue_retention_variant(),
                );
                if self.qec_uses_auto_stage_queue_fluid() {
                    let decode_base = self
                        .resources
                        .get(&decode_dev)
                        .map(|r| r.spec.base.as_str())
                        .unwrap_or(decode_dev.as_str());
                    retention += Self::qec_stage_queue_light_single_shared_tail_s(
                        decode_base,
                        rounds * demands.decode.max(0.0),
                        rounds * demands.syndrome_link.max(0.0),
                        rounds * demands.feedback_link.max(0.0),
                        dqc_population_pressure,
                    );
                    retention += Self::qec_stage_queue_heavy_shared_tail_s(
                        decode_base,
                        qec_service_s,
                        rounds * demands.decode.max(0.0),
                        rounds * demands.syndrome_link.max(0.0),
                        rounds * demands.feedback_link.max(0.0),
                        dqc_population_pressure,
                    );
                }
                retention
            } else {
                0.0
            };
            self.qec_fluid_stall_overhead_s += extra + retention_s;
            self.qec_fluid_rounds_total += rounds;
            let rate_hz = rounds / protected_s.max(1e-9);
            for key in QecDemand::KEYS {
                let val = demands.get(key) * rounds;
                let cur = self
                    .qec_fluid_service_equiv_s
                    .entry(key.to_string())
                    .or_insert(0.0);
                *cur += val;
                let rho = ((demands.get(key) * rate_hz) / self.qec_fluid_capacity(key))
                    .clamp(0.0, self.config.runtime.qec.fluid_max_rho.max(0.0));
                self.qec_fluid_rho.insert(key.to_string(), rho);
                let peak = self
                    .qec_fluid_rho_peak
                    .entry(key.to_string())
                    .or_insert(0.0);
                *peak = (*peak).max(rho);
            }
            self.qec_fluid_active_dqc += 1;
            self.qec_fluid_active_dqc_peak = self
                .qec_fluid_active_dqc_peak
                .max(self.qec_fluid_active_dqc);
            return (effective_s + retention_s).max(0.0);
        }

        let mut rho = 0.0;
        if self.qec_uses_dynamic_fluid() {
            rho = QecDemand::KEYS
                .iter()
                .map(|k| self.qec_fluid_rho.get(*k).copied().unwrap_or(0.0))
                .fold(0.0, f64::max);
        } else {
            let ref_active = self.config.runtime.qec.fluid_reference_active_dqc.max(1) as f64;
            for key in QecDemand::KEYS {
                let cap = self.qec_fluid_capacity(key);
                let local_rho = ((demands.get(key) * (ref_active / cycle_s)) / cap)
                    .clamp(0.0, self.config.runtime.qec.fluid_max_rho.max(0.0));
                self.qec_fluid_rho.insert(key.to_string(), local_rho);
                let peak = self
                    .qec_fluid_rho_peak
                    .entry(key.to_string())
                    .or_insert(0.0);
                *peak = (*peak).max(local_rho);
                rho = rho.max(local_rho);
            }
        }
        let critical =
            (demands.ctrl + demands.decode + demands.syndrome_link + demands.feedback_link)
                * self.qec_fluid_penalty(rho);
        let stall_per_round = (critical - cycle_s).max(0.0);
        let extra = rounds * stall_per_round;
        self.qec_fluid_stall_overhead_s += extra;
        self.qec_fluid_rounds_total += rounds;
        for key in QecDemand::KEYS {
            let val = demands.get(key) * rounds;
            let cur = self
                .qec_fluid_service_equiv_s
                .entry(key.to_string())
                .or_insert(0.0);
            *cur += val;
        }
        if self.qec_uses_dynamic_fluid() {
            let rate_hz = rounds / nominal.max(1e-9);
            let mut contrib = QecDemand::default();
            for key in QecDemand::KEYS {
                let val = demands.get(key) * rate_hz;
                self.qec_fluid_rate_sum.add_assign_key(key, val);
                contrib.add_assign_key(key, val);
            }
            self.qec_fluid_task_rate_contrib
                .insert((job_id, task_idx), contrib);
            self.qec_fluid_active_dqc += 1;
            self.qec_fluid_active_dqc_peak = self
                .qec_fluid_active_dqc_peak
                .max(self.qec_fluid_active_dqc);
            self.qec_fluid_refresh_rho();
        } else {
            self.qec_fluid_active_dqc += 1;
            self.qec_fluid_active_dqc_peak = self
                .qec_fluid_active_dqc_peak
                .max(self.qec_fluid_active_dqc);
        }
        nominal + extra
    }

    pub(super) fn qec_fluid_on_dqc_finish(
        &mut self,
        job_id: i64,
        task_idx: usize,
        task: &NativeStageTask,
    ) {
        if !self.qec_is_fluid() || Self::task_stage_kind(task) != StageKind::Dqc {
            return;
        }
        self.qec_fluid_active_dqc = self.qec_fluid_active_dqc.saturating_sub(1);
        if self.qec_uses_dynamic_fluid() {
            if let Some(contrib) = self.qec_fluid_task_rate_contrib.remove(&(job_id, task_idx)) {
                for key in QecDemand::KEYS {
                    self.qec_fluid_rate_sum
                        .sub_assign_key_clamped(key, contrib.get(key));
                }
                self.qec_fluid_refresh_rho();
            }
        }
    }
}
