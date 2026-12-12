use super::*;

impl Engine {
    #[cfg(debug_assertions)]
    pub(super) fn assert_canonical_invariants(&self, phase: &str) -> Result<(), SimError> {
        self.check_monotone_accounting_clock(phase)?;
        self.check_dense_metric_mirrors(phase)?;
        self.check_resource_queue_identity(phase)?;
        self.check_dqc_reservation_state(phase)?;
        Ok(())
    }

    #[cfg(debug_assertions)]
    fn invariant_error(&self, phase: &str, message: impl Into<String>) -> SimError {
        SimError::InvariantViolation {
            phase: phase.to_string(),
            message: message.into(),
        }
    }

    #[cfg(debug_assertions)]
    fn check_monotone_accounting_clock(&self, phase: &str) -> Result<(), SimError> {
        if !self.now.is_finite() || !self.queue_area_last_t.is_finite() {
            return Err(self.invariant_error(phase, "non-finite simulator clock"));
        }
        if self.queue_area_last_t > self.now + 1e-12 {
            return Err(self.invariant_error(
                phase,
                format!(
                    "queue-area clock {:.12e} is ahead of simulator clock {:.12e}",
                    self.queue_area_last_t, self.now
                ),
            ));
        }
        Ok(())
    }

    #[cfg(debug_assertions)]
    fn check_dense_metric_mirrors(&self, phase: &str) -> Result<(), SimError> {
        if self.dense_device_busy_s.len() != self.resources.names.len()
            || self.dense_queue_area.len() != self.resources.names.len()
        {
            return Err(self.invariant_error(
                phase,
                "dense metric arrays do not match resource registry length",
            ));
        }
        for (idx, name) in self.resources.names.iter().enumerate() {
            let map_busy = self.device_busy_s.get(name).copied().unwrap_or(0.0);
            let dense_busy = self.dense_device_busy_s[idx];
            if (map_busy - dense_busy).abs() > 1e-9 {
                return Err(self.invariant_error(
                    phase,
                    format!(
                        "device busy mirror mismatch for {name}: map={map_busy:.12e} dense={dense_busy:.12e}"
                    ),
                ));
            }
            let map_area = self.queue_area.get(name).copied().unwrap_or(0.0);
            let dense_area = self.dense_queue_area[idx];
            if (map_area - dense_area).abs() > 1e-9 {
                return Err(self.invariant_error(
                    phase,
                    format!(
                        "queue-area mirror mismatch for {name}: map={map_area:.12e} dense={dense_area:.12e}"
                    ),
                ));
            }
        }
        Ok(())
    }

    #[cfg(debug_assertions)]
    fn check_resource_queue_identity(&self, phase: &str) -> Result<(), SimError> {
        let mut seen_queue_seq = HashSet::new();
        for (name, res) in self.resources.iter() {
            let qubit_capacity_resource =
                (res.spec.base == "QA" || res.spec.base == "DQC") && res.spec.qubits > 0;
            if !qubit_capacity_resource && res.devices_in_use > res.spec.num_devices.max(1) {
                return Err(self.invariant_error(
                    phase,
                    format!(
                        "resource {name} has {} active devices but capacity is {}",
                        res.devices_in_use,
                        res.spec.num_devices.max(1)
                    ),
                ));
            }
            if qubit_capacity_resource && res.qubits_in_use > res.spec.qubits {
                return Err(self.invariant_error(
                    phase,
                    format!(
                        "resource {name} has {} active qubits but capacity is {}",
                        res.qubits_in_use, res.spec.qubits
                    ),
                ));
            }
            if res.memory_in_use_gb < -1e-12 || res.qubits_in_use < 0 {
                return Err(self.invariant_error(
                    phase,
                    format!(
                        "resource {name} has negative capacity state: memory={:.12e}, qubits={}",
                        res.memory_in_use_gb, res.qubits_in_use
                    ),
                ));
            }
            for queued in &res.queue {
                if queued.device != *name {
                    return Err(self.invariant_error(
                        phase,
                        format!(
                            "queued work seq {} is stored on {name} but bound to {}",
                            queued.seq, queued.device
                        ),
                    ));
                }
                if queued.seq == 0 {
                    return Err(self.invariant_error(phase, "queued work has zero sequence"));
                }
                if !seen_queue_seq.insert(queued.seq) {
                    return Err(self.invariant_error(
                        phase,
                        format!("duplicate queued sequence {}", queued.seq),
                    ));
                }
            }
        }
        Ok(())
    }

    #[cfg(debug_assertions)]
    fn check_dqc_reservation_state(&self, phase: &str) -> Result<(), SimError> {
        for (name, reserved) in &self.dqc_reserved_qubits {
            let Some(res) = self.resources.get(name) else {
                return Err(self.invariant_error(
                    phase,
                    format!("DQC reservation table references unknown resource {name}"),
                ));
            };
            let reserved_total: i64 = reserved.values().map(|v| (*v).max(0)).sum();
            if res.spec.qubits > 0 && res.qubits_in_use != reserved_total {
                return Err(self.invariant_error(
                    phase,
                    format!(
                        "DQC reservation mismatch for {name}: resource={} reserved={}",
                        res.qubits_in_use, reserved_total
                    ),
                ));
            }
        }
        Ok(())
    }
}
