use super::*;

impl Engine {
    pub(super) fn qec_is_fluid(&self) -> bool {
        self.config.runtime.qec.enabled
            && matches!(
                self.config.runtime.qec.model.trim().to_lowercase().as_str(),
                "fluid_dynamic" | "fluid_precomputed"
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

    pub(super) fn qec_fluid_capacity(&self, key: &str) -> f64 {
        match key {
            "ctrl" => self.group_names_count("DQC_CTRL") as f64,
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
                    self.group_names_count(&decode_base) as f64
                }
            }
            "syndrome_link" | "feedback_link" => self.group_names_count("DQC_CTRL") as f64,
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

    pub(super) fn qec_fluid_round_demand(&self, dqc_device: &str) -> QecDemand {
        let ctrl = self
            .first_device_by_base("DQC_CTRL")
            .unwrap_or_else(|| "DQC_CTRL".to_string());
        let decode_dev = self.qec_decode_device();
        let syndrome_tx = if decode_dev != ctrl {
            self.edge_time_s(
                &ctrl,
                &decode_dev,
                self.config.runtime.qec.syndrome_bytes.max(0),
            )
            .unwrap_or(0.0)
        } else {
            0.0
        };
        let feedback_tx = if decode_dev != ctrl {
            self.edge_time_s(
                &decode_dev,
                &ctrl,
                self.config.runtime.qec.feedback_bytes.max(0),
            )
            .unwrap_or(0.0)
        } else {
            0.0
        };
        let _ = dqc_device;
        QecDemand {
            ctrl: self.config.runtime.qec.ctrl_readout_s.max(0.0)
                + self.config.runtime.qec.ctrl_apply_s.max(0.0),
            decode: self.config.runtime.qec.decode_s.max(0.0),
            syndrome_link: syndrome_tx.max(0.0),
            feedback_link: feedback_tx.max(0.0),
        }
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
        let rounds = self.config.runtime.qec.rounds.max(1) as f64;
        let cycle_s = if self.config.runtime.qec.cycle_s > 0.0 {
            self.config.runtime.qec.cycle_s
        } else {
            (nominal / rounds).max(1e-9)
        };
        let demands = self.qec_fluid_round_demand(&task.device);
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
