use super::*;
use crate::engine::qec::QecOpKind;

impl Engine {
    pub(in crate::engine::sim) fn effective_mem_gb_for(res: &ResourceState, mem_gb: f64) -> f64 {
        let mem = mem_gb.max(0.0);
        if res.spec.memory_gb > 0.0 && mem > res.spec.memory_gb {
            res.spec.memory_gb
        } else {
            mem
        }
    }

    pub(in crate::engine::sim) fn fits(
        &self,
        res: &ResourceState,
        queued: &QueuedTask,
    ) -> Result<bool, SimError> {
        if queued.batch_stage.is_some() {
            return Ok(self.batch_fits(res));
        }
        if let Some(work) = queued.qec_work.as_ref() {
            return self.qec_work_fits(res, work, queued.job_id);
        }
        let task_idx = queued.task_idx.ok_or(SimError::MissingTaskIndex)?;
        let task = self.task(queued.job_id, task_idx);
        if !self.task_waits_satisfied(task) {
            return Ok(false);
        }
        match self.task_base_kind(task) {
            BaseKind::Dqc => self.can_start_dqc(res, task, queued.job_id),
            BaseKind::Cpu | BaseKind::Gpu => {
                if res.devices_in_use >= res.spec.num_devices.max(1) {
                    return Ok(false);
                }
                if res.spec.memory_gb > 0.0
                    && (res.memory_in_use_gb + Self::effective_mem_gb_for(res, task.mem_gb))
                        > res.spec.memory_gb
                {
                    return Ok(false);
                }
                Ok(true)
            }
            BaseKind::Qa => {
                if res.spec.qubits > 0 {
                    return Ok((res.qubits_in_use + task.qubits.max(0)) <= res.spec.qubits);
                }
                Ok(res.devices_in_use < res.spec.num_devices.max(1))
            }
            _ => {
                if res.devices_in_use >= res.spec.num_devices.max(1) {
                    return Ok(false);
                }
                if res.spec.memory_gb > 0.0
                    && (res.memory_in_use_gb + Self::effective_mem_gb_for(res, task.mem_gb))
                        > res.spec.memory_gb
                {
                    return Ok(false);
                }
                Ok(true)
            }
        }
    }

    pub(super) fn qec_work_base_kind(&self, work: &QecWork) -> BaseKind {
        let direct = BaseKind::from_id(work.device_base_id);
        if direct != BaseKind::Unknown {
            return direct;
        }
        match self
            .resources
            .get(&work.device)
            .map(|r| r.spec.base.as_str())
        {
            Some("QA_CTRL") => BaseKind::QaCtrl,
            Some("DQC_CTRL") => BaseKind::DqcCtrl,
            Some("CPU") => BaseKind::Cpu,
            Some("GPU") => BaseKind::Gpu,
            Some("QA") => BaseKind::Qa,
            Some("DQC") => BaseKind::Dqc,
            Some("QEC_DEDICATED") => BaseKind::QecDedicated,
            _ => BaseKind::Unknown,
        }
    }

    pub(in crate::engine::sim) fn qec_work_base_name(&self, work: &QecWork) -> String {
        self.resources
            .get(&work.device)
            .map(|r| r.spec.base.clone())
            .unwrap_or_else(|| work.device.clone())
    }

    pub(in crate::engine::sim) fn qec_work_next_base_name(
        &self,
        job_id: i64,
        work: &QecWork,
    ) -> Option<String> {
        match work.op {
            QecOpKind::DqcRound => Some("DQC_CTRL".to_string()),
            QecOpKind::Readout
            | QecOpKind::SyndromeTx
            | QecOpKind::Decode
            | QecOpKind::FeedbackTx => work
                .op
                .next_qec_op()
                .map(|next| self.stage_base_for_name(next.stage_name())),
            QecOpKind::CtrlApply => self.qec_states.get(&job_id).and_then(|state| {
                if state.wait_round {
                    Some("DQC".to_string())
                } else if state.wait_final {
                    self.next_non_transport_task_index(job_id, work.pipeline_idx)
                        .map(|idx| self.stage_base_for_name(self.task(job_id, idx).stage.as_str()))
                } else {
                    Some(self.stage_base_for_name("QEC_READOUT"))
                }
            }),
        }
    }

    pub(super) fn qec_work_fits(
        &self,
        res: &ResourceState,
        work: &QecWork,
        job_id: i64,
    ) -> Result<bool, SimError> {
        match self.qec_work_base_kind(work) {
            BaseKind::Dqc => self.can_start_dqc_qubits(res, work.qubits, job_id),
            BaseKind::Cpu | BaseKind::Gpu => {
                if res.devices_in_use >= res.spec.num_devices.max(1) {
                    return Ok(false);
                }
                if res.spec.memory_gb > 0.0
                    && (res.memory_in_use_gb + Self::effective_mem_gb_for(res, work.mem_gb))
                        > res.spec.memory_gb
                {
                    return Ok(false);
                }
                Ok(true)
            }
            BaseKind::Qa => {
                if res.spec.qubits > 0 {
                    return Ok((res.qubits_in_use + work.qubits.max(0)) <= res.spec.qubits);
                }
                Ok(res.devices_in_use < res.spec.num_devices.max(1))
            }
            _ => {
                if res.devices_in_use >= res.spec.num_devices.max(1) {
                    return Ok(false);
                }
                if res.spec.memory_gb > 0.0
                    && (res.memory_in_use_gb + Self::effective_mem_gb_for(res, work.mem_gb))
                        > res.spec.memory_gb
                {
                    return Ok(false);
                }
                Ok(true)
            }
        }
    }

    pub(super) fn can_start_dqc(
        &self,
        res: &ResourceState,
        task: &NativeStageTask,
        job_id: i64,
    ) -> Result<bool, SimError> {
        self.can_start_dqc_qubits(res, task.qubits, job_id)
    }

    pub(super) fn can_start_dqc_qubits(
        &self,
        res: &ResourceState,
        task_qubits: i64,
        job_id: i64,
    ) -> Result<bool, SimError> {
        let device = &res.spec.id;
        let reserved = self
            .dqc_reserved_qubits
            .get(device)
            .cloned()
            .unwrap_or_default();
        if reserved.contains_key(&job_id) {
            return Ok(true);
        }
        let mode = self.dqc_mode()?;
        let qubits = task_qubits.max(0);
        let total_qubits = res.spec.qubits.max(0);
        if mode == "monolithic_exclusive" {
            return Ok(
                reserved.is_empty() && (total_qubits <= 0 || qubits <= 0 || qubits <= total_qubits)
            );
        }
        if mode == "monolithic_cohort" {
            if total_qubits <= 0 || qubits <= 0 {
                if reserved.is_empty() {
                    return Ok(true);
                }
                let cohort_start = self.dqc_cohort_start_s.get(device).and_then(|x| *x);
                return Ok(
                    cohort_start.is_some() && (cohort_start.unwrap() - self.now).abs() <= 1e-12
                );
            }
            let used: i64 = reserved.values().map(|v| (*v).max(0)).sum();
            if reserved.is_empty() {
                return Ok(qubits <= total_qubits);
            }
            let cohort_start = self.dqc_cohort_start_s.get(device).and_then(|x| *x);
            if cohort_start.is_none() || (cohort_start.unwrap() - self.now).abs() > 1e-12 {
                return Ok(false);
            }
            return Ok((used + qubits) <= total_qubits);
        }
        if mode == "monolithic_multiprogramming" {
            if total_qubits <= 0 || qubits <= 0 {
                return Ok(true);
            }
            let used: i64 = reserved.values().map(|v| (*v).max(0)).sum();
            return Ok((used + qubits) <= total_qubits);
        }
        let owners = self
            .dqc_partitions
            .get(device)
            .map(|v| v.as_slice())
            .unwrap_or(&[]);
        let sizes = self
            .dqc_partition_sizes
            .get(device)
            .map(|v| v.as_slice())
            .unwrap_or(&[]);
        for (idx, owner) in owners.iter().enumerate() {
            if owner.is_some() {
                continue;
            }
            let cap = *sizes.get(idx).unwrap_or(&0);
            if cap <= 0 || qubits <= 0 || qubits <= cap {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(in crate::engine::sim) fn reserve_dqc(
        &mut self,
        res_name: &str,
        task: &NativeStageTask,
        job_id: i64,
    ) -> Result<(), SimError> {
        self.reserve_dqc_qubits(res_name, task.qubits, job_id)
    }

    pub(super) fn reserve_dqc_qubits(
        &mut self,
        res_name: &str,
        task_qubits: i64,
        job_id: i64,
    ) -> Result<(), SimError> {
        let mode = self.dqc_mode()?;
        let res = self.resources.get(res_name).expect("resource exists");
        let qubits = task_qubits.max(0);
        let reserved = self
            .dqc_reserved_qubits
            .get_mut(res_name)
            .expect("DQC reservation table exists");
        if reserved.contains_key(&job_id) {
            return Ok(());
        }
        let reserved_was_empty = reserved.is_empty();
        if mode == "partitioned_exclusive" {
            let owners = self
                .dqc_partitions
                .get_mut(res_name)
                .expect("DQC partition owners exist");
            let sizes = self
                .dqc_partition_sizes
                .get(res_name)
                .expect("DQC partition sizes exist");
            let mut chosen_idx: Option<usize> = None;
            for (idx, owner) in owners.iter().enumerate() {
                if owner.is_some() {
                    continue;
                }
                let cap = *sizes.get(idx).unwrap_or(&0);
                if cap <= 0 || qubits <= 0 || qubits <= cap {
                    chosen_idx = Some(idx);
                    break;
                }
            }
            if let Some(idx) = chosen_idx {
                owners[idx] = Some(job_id);
                let reserved_q = {
                    let cap = *sizes.get(idx).unwrap_or(&0);
                    if cap > 0 {
                        cap
                    } else {
                        qubits
                    }
                };
                reserved.insert(job_id, reserved_q.max(0));
            }
        } else {
            if mode == "monolithic_exclusive" && res.spec.qubits > 0 {
                reserved.insert(job_id, res.spec.qubits);
            } else {
                reserved.insert(job_id, qubits);
            }
            if mode == "monolithic_cohort" && reserved_was_empty {
                self.dqc_cohort_start_s
                    .insert(res_name.to_string(), Some(self.now));
            }
        }
        let reserved_total: i64 = reserved.values().map(|v| (*v).max(0)).sum();
        if let Some(res_mut) = self.resources.get_mut(res_name) {
            if res_mut.spec.qubits > 0 {
                res_mut.qubits_in_use = reserved_total;
            }
        }
        Ok(())
    }

    pub(in crate::engine::sim) fn release_dqc(
        &mut self,
        res_name: &str,
        job_id: i64,
    ) -> Result<(), SimError> {
        if !self.resources.contains_key(res_name) {
            return Ok(());
        }
        let mode = self.dqc_mode()?;
        if let Some(reserved) = self.dqc_reserved_qubits.get_mut(res_name) {
            reserved.remove(&job_id);
            if mode == "partitioned_exclusive" {
                if let Some(owners) = self.dqc_partitions.get_mut(res_name) {
                    for owner in owners.iter_mut() {
                        if owner == &Some(job_id) {
                            *owner = None;
                        }
                    }
                }
            }
            if reserved.is_empty() {
                self.dqc_cohort_start_s.insert(res_name.to_string(), None);
            }
            let reserved_total: i64 = reserved.values().map(|v| (*v).max(0)).sum();
            if let Some(res) = self.resources.get_mut(res_name) {
                if res.spec.qubits > 0 {
                    res.qubits_in_use = reserved_total;
                }
            }
        }
        Ok(())
    }
}
