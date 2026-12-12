use super::*;

impl Engine {
    pub(super) fn enqueue_task(&mut self, job_id: i64, task_idx: usize) -> Result<(), SimError> {
        if self.spawn_cutting_child_jobs(job_id, task_idx)? {
            return Ok(());
        }
        if let Some(first_dyn_idx) = self.insert_fragmented_cutting_chain(job_id, task_idx)? {
            return self.enqueue_task(job_id, first_dyn_idx);
        }
        let task = self.task(job_id, task_idx).clone();
        let task_device = self.choose_runtime_device(job_id, task_idx);
        self.task_bound_device
            .insert((job_id, task_idx), task_device.clone());
        let queue_seq = self.next_queue_seq();
        let res = self
            .resources
            .get_mut(&task_device)
            .ok_or_else(|| SimError::UnknownDevice {
                device: task_device.clone(),
                job_id,
            })?;
        let queued = QueuedTask {
            job_id,
            task_idx: Some(task_idx),
            qec_work: None,
            device: task_device.clone(),
            enqueued_at: self.now,
            seq: queue_seq,
            batch_stage: None,
            batch_duration_s: 0.0,
            batch_entries: Vec::new(),
        };
        res.queue.push(queued);
        let alpha = self
            .config
            .policy
            .params
            .get("ewma_alpha")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.2);
        match Self::task_stage_kind(&task) {
            StageKind::QaCtrlProgram => {
                if let Some(last_t) = self.qa_last_enqueue_t {
                    let dt = (self.now - last_t).max(1e-9);
                    let inst = 1.0 / dt;
                    self.qa_lambda = (1.0 - alpha) * self.qa_lambda + alpha * inst;
                }
                self.qa_last_enqueue_t = Some(self.now);
            }
            StageKind::DqcCtrlStage => {
                if let Some(last_t) = self.dqc_last_enqueue_t {
                    let dt = (self.now - last_t).max(1e-9);
                    let inst = 1.0 / dt;
                    self.dqc_lambda = (1.0 - alpha) * self.dqc_lambda + alpha * inst;
                }
                self.dqc_last_enqueue_t = Some(self.now);
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn handle_done(&mut self, job_id: i64, task_idx: usize) -> Result<(), SimError> {
        let task = self.task(job_id, task_idx).clone();
        if self
            .job_active_task_idx
            .get(&job_id)
            .copied()
            .is_some_and(|active_idx| active_idx == task_idx)
        {
            self.job_active_task_idx.remove(&job_id);
        }
        self.job_last_finished_task_idx.insert(job_id, task_idx);
        self.on_task_finish_side_effects(&task);
        self.qec_fluid_on_dqc_finish(job_id, task_idx, &task);
        self.free_task_capacity(job_id, task_idx, &task);
        if task.stage == "COMPILATION_IR_TX" {
            if let Some(job) = self.jobs_by_id.get_mut(&job_id) {
                let hit = job
                    .meta
                    .get("compilation_cache_hit")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let runs = job
                    .meta
                    .get("compilation_runs")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0)
                    + 1;
                job.meta.insert(
                    "compilation_runs".to_string(),
                    serde_json::Value::from(runs),
                );
                job.meta.insert(
                    "compilation_cache_hit".to_string(),
                    serde_json::Value::from(hit),
                );
                if hit {
                    let hits = job
                        .meta
                        .get("compilation_cache_hits")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0)
                        + 1;
                    job.meta.insert(
                        "compilation_cache_hits".to_string(),
                        serde_json::Value::from(hits),
                    );
                }
            }
        }
        if task.stage == "RECV_QA" {
            let skip = self.quality_should_skip_dqc(job_id);
            self.job_skip_dqc.insert(job_id, skip);
        }

        let stage_kind = Self::task_stage_kind(&task);
        if self.qec_is_full_stage()
            && matches!(
                stage_kind,
                StageKind::QecReadout
                    | StageKind::QecSyndromeTx
                    | StageKind::QecDecode
                    | StageKind::QecFeedbackTx
                    | StageKind::QecCtrlApply
            )
        {
            return self.handle_qec_stage_done(job_id, task_idx, &task);
        }
        if self.qec_is_full_stage() && stage_kind == StageKind::Dqc
        {
            return self.handle_full_stage_dqc_done(job_id, task_idx, &task);
        }

        let next_stage = self
            .next_stage_name(job_id, task_idx)
            .map(|s| s.to_string());

        if stage_kind == StageKind::Dqc {
            let hold_until_ctrl_readout = self.config.runtime.qec.enabled
                && (next_stage.as_deref() == Some("DQC_CTRL_READOUT")
                    || next_stage
                        .as_deref()
                        .map(|s| s.starts_with("QEC_"))
                        .unwrap_or(false));
            if hold_until_ctrl_readout {
                self.job_dqc_release_pending.insert(job_id, true);
            } else {
                let dqc_device = self
                    .task_bound_device
                    .get(&(job_id, task_idx))
                    .cloned()
                    .unwrap_or_else(|| task.device.clone());
                self.release_dqc(&dqc_device, job_id)?;
            }
        } else if task.stage == "DQC_CTRL_READOUT" {
            self.release_pending_dqc_if_any(job_id)?;
        }


        let mut next_idx_opt = self.next_task_index(job_id, task_idx);
        while let Some(next_idx) = next_idx_opt {
            let next_stage = self.task(job_id, next_idx).stage.as_str();
            if self.job_skip_dqc.get(&job_id).copied().unwrap_or(false)
                && matches!(
                    next_stage,
                    "TRANSFORM"
                        | "SEND_DQC"
                        | "DQC_CTRL_STAGE"
                        | "DQC"
                        | "DQC_CTRL_READOUT"
                        | "RECV_DQC"
                )
            {
                next_idx_opt = self.next_task_index(job_id, next_idx);
                continue;
            }
            break;
        }
        if let Some(next_idx) = next_idx_opt {
            self.enqueue_task(job_id, next_idx)?;
        } else {
            self.release_pending_dqc_if_any(job_id)?;
            self.finalize_job_completion(job_id);
        }
        Ok(())
    }
}
