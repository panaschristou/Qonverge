use super::*;

impl Engine {
    pub(super) fn commit_batch_queue(
        &mut self,
        res_name: &str,
        members: Vec<QueuedTask>,
    ) -> Result<(), SimError> {
        if members.is_empty() {
            return Ok(());
        }
        let first = &members[0];
        let first_job_id = first.job_id;
        let first_task_idx = first.task_idx.ok_or(SimError::MissingTaskIndex)?;
        let first_task = self.task(first.job_id, first_task_idx).clone();
        let batch_stage = if first_task.stage == "QA_CTRL_PROGRAM" {
            "QA_BATCH".to_string()
        } else {
            "DQC_BATCH".to_string()
        };
        let batch_duration_s = if batch_stage == "QA_BATCH" {
            self.metadata_f64("qa_program_time_s", 17_700.0e-6).max(0.0)
        } else {
            self.metadata_f64("dqc_subjob_overhead_s", 2.0).max(0.0)
        };
        let batch_entries: Vec<(i64, usize)> = members
            .into_iter()
            .map(|q| {
                let idx = q.task_idx.ok_or(SimError::MissingTaskIndex)?;
                Ok((q.job_id, idx))
            })
            .collect::<Result<Vec<_>, SimError>>()?;
        let queued = QueuedTask {
            job_id: first_job_id,
            task_idx: None,
            qec_work: None,
            device: res_name.to_string(),
            enqueued_at: self.now,
            seq: self.next_queue_seq(),
            batch_stage: Some(batch_stage),
            batch_duration_s,
            batch_entries,
        };
        let res = self.resources.get_mut(res_name).expect("resource exists");
        res.queue.insert(0, queued);
        Ok(())
    }

    pub(super) fn maybe_form_batches(&mut self) -> Result<(), SimError> {
        if !self.uses_controller_batching() {
            return Ok(());
        }
        let policy = self.controller_batch_policy_name();
        for name in self.resource_names_for_base("QA_CTRL") {
            self.maybe_form_qa_batches(&policy, &name)?;
        }
        for name in self.resource_names_for_base("DQC_CTRL") {
            self.maybe_form_dqc_batches(&policy, &name)?;
        }
        Ok(())
    }

    pub(super) fn maybe_form_qa_batches(
        &mut self,
        policy: &str,
        res_name: &str,
    ) -> Result<(), SimError> {
        let Some(res) = self.resources.get(res_name) else {
            return Ok(());
        };
        if res
            .queue
            .iter()
            .any(|q| q.batch_stage.as_deref() == Some("QA_BATCH"))
        {
            return Ok(());
        }
        let mut qa_tasks: Vec<QueuedTask> = res
            .queue
            .iter()
            .filter(|q| {
                q.batch_stage.is_none()
                    && q.task_idx
                        .map(|idx| self.task(q.job_id, idx).stage == "QA_CTRL_PROGRAM")
                        .unwrap_or(false)
            })
            .cloned()
            .collect();
        if qa_tasks.len() <= 1 {
            return Ok(());
        }
        qa_tasks.sort_by(|a, b| {
            a.enqueued_at
                .partial_cmp(&b.enqueued_at)
                .unwrap_or(Ordering::Equal)
                .then(a.seq.cmp(&b.seq))
        });
        let cap = self.policy_params_usize("qa_max_batch_tasks", 16);
        let oldest_wait = self.oldest_wait_for_resource(res);
        let chosen: Vec<QueuedTask> = match policy {
            "timeout_batch" => {
                let max_wait = self.policy_param_f64("qa_max_wait_s", 0.010);
                if qa_tasks.len() < cap && oldest_wait < max_wait {
                    return Ok(());
                }
                qa_tasks.into_iter().take(cap).collect()
            }
            "hoba" => qa_tasks.into_iter().take(cap).collect(),
            "gmp" => {
                if oldest_wait >= self.policy_param_f64("qa_hard_timeout_s", 0.020) {
                    qa_tasks.into_iter().take(cap).collect()
                } else {
                    let lam = self
                        .qa_lambda
                        .max(self.policy_param_f64("lambda_floor", 1e-3));
                    let overhead = self.metadata_f64("qa_program_time_s", 17_700.0e-6).max(0.0);
                    let dqc_work = self.base_workload("DQC");
                    let cpu_work = self.base_workload("CPU");
                    let pressure_factor = if dqc_work > cpu_work { 0.8 } else { 1.0 };
                    let weight = self.policy_param_f64("W_QA", 1.0) * pressure_factor;
                    let b_star =
                        policies::argmin_batch_size(overhead, lam, weight, cap, qa_tasks.len());
                    if b_star <= 1 {
                        return Ok(());
                    }
                    qa_tasks.into_iter().take(b_star).collect()
                }
            }
            "abo" => {
                if oldest_wait >= self.policy_param_f64("qa_hard_timeout_s", 0.020) {
                    qa_tasks.into_iter().take(cap).collect()
                } else {
                    let lam = self
                        .qa_lambda
                        .max(self.policy_param_f64("lambda_floor", 1e-3));
                    let overhead = self.metadata_f64("qa_program_time_s", 17_700.0e-6).max(0.0);
                    let weight = self.policy_param_f64("W_QA", 1.0);
                    let b_star =
                        policies::argmin_batch_size(overhead, lam, weight, cap, qa_tasks.len());
                    if b_star <= 1 {
                        return Ok(());
                    }
                    qa_tasks.into_iter().take(b_star).collect()
                }
            }
            _ => return Ok(()),
        };
        self.remove_and_commit_batch(res_name, chosen)
    }

    pub(super) fn maybe_form_dqc_batches(
        &mut self,
        policy: &str,
        res_name: &str,
    ) -> Result<(), SimError> {
        let Some(res) = self.resources.get(res_name) else {
            return Ok(());
        };
        if res
            .queue
            .iter()
            .any(|q| q.batch_stage.as_deref() == Some("DQC_BATCH"))
        {
            return Ok(());
        }
        let mut dqc_tasks: Vec<QueuedTask> = res
            .queue
            .iter()
            .filter(|q| {
                q.batch_stage.is_none()
                    && q.task_idx
                        .map(|idx| self.task(q.job_id, idx).stage == "DQC_CTRL_STAGE")
                        .unwrap_or(false)
            })
            .cloned()
            .collect();
        if dqc_tasks.len() <= 1 {
            return Ok(());
        }
        dqc_tasks.sort_by(|a, b| {
            a.enqueued_at
                .partial_cmp(&b.enqueued_at)
                .unwrap_or(Ordering::Equal)
                .then(a.seq.cmp(&b.seq))
        });
        let cap = self.policy_params_usize("dqc_max_batch_tasks", 32);
        let oldest_wait = self.oldest_wait_for_resource(res);
        let chosen = match policy {
            "timeout_batch" => {
                let max_wait = self.policy_param_f64("dqc_max_wait_s", 0.050);
                if dqc_tasks.len() < cap && oldest_wait < max_wait {
                    return Ok(());
                }
                self.cap_dqc_queued_tasks(&dqc_tasks.into_iter().take(cap).collect::<Vec<_>>())?
            }
            "hoba" => {
                self.cap_dqc_queued_tasks(&dqc_tasks.into_iter().take(cap).collect::<Vec<_>>())?
            }
            "gmp" => {
                if oldest_wait >= self.policy_param_f64("dqc_hard_timeout_s", 0.200) {
                    self.cap_dqc_queued_tasks(&dqc_tasks)?
                } else {
                    let lam = self
                        .dqc_lambda
                        .max(self.policy_param_f64("lambda_floor", 1e-3));
                    let overhead = self.metadata_f64("dqc_subjob_overhead_s", 2.0).max(0.0);
                    let dqc_work = self.base_workload("DQC");
                    let cpu_work = self.base_workload("CPU");
                    let weight = self.policy_param_f64("W_DQC", 1.0)
                        * if dqc_work < 0.5 * cpu_work { 1.2 } else { 0.9 };
                    let b_star =
                        policies::argmin_batch_size(overhead, lam, weight, cap, dqc_tasks.len());
                    if b_star <= 1 {
                        return Ok(());
                    }
                    self.cap_dqc_queued_tasks(
                        &dqc_tasks.into_iter().take(b_star).collect::<Vec<_>>(),
                    )?
                }
            }
            "abo" => {
                if oldest_wait >= self.policy_param_f64("dqc_hard_timeout_s", 0.200) {
                    self.cap_dqc_queued_tasks(&dqc_tasks)?
                } else {
                    let lam = self
                        .dqc_lambda
                        .max(self.policy_param_f64("lambda_floor", 1e-3));
                    let overhead = self.metadata_f64("dqc_subjob_overhead_s", 2.0).max(0.0);
                    let weight = self.policy_param_f64("W_DQC", 1.0);
                    let b_star =
                        policies::argmin_batch_size(overhead, lam, weight, cap, dqc_tasks.len());
                    if b_star <= 1 {
                        return Ok(());
                    }
                    self.cap_dqc_queued_tasks(
                        &dqc_tasks.into_iter().take(b_star).collect::<Vec<_>>(),
                    )?
                }
            }
            _ => return Ok(()),
        };
        if chosen.len() <= 1 {
            return Ok(());
        }
        self.remove_and_commit_batch(res_name, chosen)
    }

    pub(super) fn cap_dqc_queued_tasks(
        &self,
        tasks: &[QueuedTask],
    ) -> Result<Vec<QueuedTask>, SimError> {
        let mut chosen: Vec<QueuedTask> = Vec::new();
        let mut total_exec: i64 = 0;
        let mut total_pred: f64 = 0.0;
        let max_exec = self
            .config
            .policy
            .params
            .get("dqc_max_total_exec")
            .and_then(|v| v.as_i64())
            .unwrap_or(2_000_000);
        let max_pred = self
            .config
            .policy
            .params
            .get("dqc_max_batch_pred_time_s")
            .and_then(|v| v.as_f64());
        for queued in tasks {
            let task_idx = queued.task_idx.ok_or(SimError::MissingTaskIndex)?;
            let task = self.task(queued.job_id, task_idx);
            let n_exec = Self::task_meta_i64(task, "dqc_batch_exec_units", 0).max(0);
            let pred = Self::task_meta_f64(task, "dqc_batch_pred_s", 0.0).max(0.0);
            if total_exec + n_exec > max_exec {
                break;
            }
            if let Some(limit) = max_pred {
                if total_pred + pred > limit {
                    break;
                }
            }
            total_exec += n_exec;
            total_pred += pred;
            chosen.push(queued.clone());
        }
        Ok(chosen)
    }

    pub(super) fn remove_and_commit_batch(
        &mut self,
        res_name: &str,
        members: Vec<QueuedTask>,
    ) -> Result<(), SimError> {
        if members.len() <= 1 {
            return Ok(());
        }
        let keys: HashSet<(i64, Option<usize>, u64)> = members
            .iter()
            .map(|q| (q.job_id, q.task_idx, q.seq))
            .collect();
        let removed = {
            let res = self.resources.get_mut(res_name).expect("resource exists");
            let mut taken: Vec<QueuedTask> = Vec::new();
            let mut keep: Vec<QueuedTask> = Vec::with_capacity(res.queue.len());
            for q in res.queue.drain(..) {
                if keys.contains(&(q.job_id, q.task_idx, q.seq)) {
                    taken.push(q);
                } else {
                    keep.push(q);
                }
            }
            res.queue = keep;
            taken.sort_by(|a, b| {
                a.enqueued_at
                    .partial_cmp(&b.enqueued_at)
                    .unwrap_or(Ordering::Equal)
                    .then(a.seq.cmp(&b.seq))
            });
            taken
        };
        self.commit_batch_queue(res_name, removed)
    }
}
