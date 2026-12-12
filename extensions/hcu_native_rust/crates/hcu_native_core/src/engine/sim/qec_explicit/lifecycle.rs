use super::*;
use crate::engine::qec::{
    qec_can_resume_dqc_after_apply, qec_can_schedule_next_dqc_round,
    types::{QecOpKind, QecResourceBinding},
};

impl Engine {
    pub(super) fn qec_handle_after_dqc(&mut self, job_id: i64) -> Vec<QecOpKind> {
        if !self.qec_is_full_stage() {
            return Vec::new();
        }
        let backlog_limit = self.config.runtime.qec.backlog_limit;
        let qec_mode = self.config.runtime.qec.mode.clone();
        if let Some(state) = self.qec_states.get_mut(&job_id) {
            state.rounds_done += 1;
            state.pending += 1;
            let mut enqueue = vec![QecOpKind::Readout];
            if state.rounds_done < state.total_rounds {
                if !qec_can_schedule_next_dqc_round(state.pending, backlog_limit, &qec_mode) {
                    state.wait_round = true;
                    return enqueue;
                }
                enqueue.push(QecOpKind::DqcRound);
                return enqueue;
            }
            state.wait_final = true;
            return enqueue;
        }
        self.inc_qec_debug_counter("qec_explicit_missing_state_after_dqc");
        Vec::new()
    }

    pub(super) fn qec_handle_after_apply(&mut self, job_id: i64) -> (Vec<QecOpKind>, bool) {
        if !self.qec_is_full_stage() {
            return (Vec::new(), true);
        }
        let backlog_limit = self.config.runtime.qec.backlog_limit;
        let qec_mode = self.config.runtime.qec.mode.clone();
        if let Some(state) = self.qec_states.get_mut(&job_id) {
            state.pending = state.pending.saturating_sub(1);
            let mut enqueue: Vec<QecOpKind> = Vec::new();
            if state.wait_round {
                if qec_can_resume_dqc_after_apply(state.pending, backlog_limit, &qec_mode) {
                    state.wait_round = false;
                    enqueue.push(QecOpKind::DqcRound);
                }
            }
            let mut advance = false;
            if state.wait_final && state.pending == 0 {
                state.wait_final = false;
                advance = true;
            }
            return (enqueue, advance);
        }
        self.inc_qec_debug_counter("qec_explicit_missing_state_after_apply");
        (Vec::new(), false)
    }

    pub(super) fn enqueue_qec_work(&mut self, job_id: i64, work: QecWork) -> Result<(), SimError> {
        self.qec_typed_queue_events_used = true;
        let device = work.device.clone();
        let queued = QueuedTask {
            job_id,
            task_idx: None,
            qec_work: Some(work),
            device: device.clone(),
            enqueued_at: self.now,
            seq: self.next_queue_seq(),
            batch_stage: None,
            batch_duration_s: 0.0,
            batch_entries: Vec::new(),
        };
        let res = self
            .resources
            .get_mut(&device)
            .ok_or(SimError::UnknownDevice { device, job_id })?;
        res.queue.push(queued);
        Ok(())
    }

    pub(super) fn enqueue_qec_op(
        &mut self,
        job_id: i64,
        pipeline_idx: usize,
        dqc_device: &str,
        dqc_qubits: i64,
        op: QecOpKind,
    ) -> Result<(), SimError> {
        let ctrl = self.qec_ctrl_device_for_pipeline(job_id, pipeline_idx, dqc_device);
        let decode = self.qec_decode_device_for_ctrl(&ctrl);
        let (rounds, round_s) = self
            .qec_states
            .get(&job_id)
            .map(|state| {
                (
                    state.total_rounds.max(1) as u64,
                    state.round_exec_s.max(0.0),
                )
            })
            .unwrap_or((1, 0.0));
        let resources = QecResourceBinding {
            dqc: dqc_device.to_string(),
            ctrl,
            decode: decode.clone(),
            syndrome_link: decode.clone(),
            feedback_link: decode,
        };
        let segment = self.qec_canonical_protected_segment_from_binding(
            job_id,
            pipeline_idx,
            round_s * (rounds as f64),
            rounds,
            round_s,
            resources,
            self.qec_interval_scope_for_task(job_id, self.task(job_id, pipeline_idx)),
        );
        let work = self.qec_work_for_segment_op(&segment, dqc_qubits, op);
        self.enqueue_qec_work(job_id, work)
    }

    pub(super) fn enqueue_qec_dqc_round(
        &mut self,
        job_id: i64,
        pipeline_idx: usize,
        dqc_device: &str,
        dqc_qubits: i64,
    ) -> Result<(), SimError> {
        self.enqueue_qec_op(
            job_id,
            pipeline_idx,
            dqc_device,
            dqc_qubits,
            QecOpKind::DqcRound,
        )
    }

    pub(in crate::engine::sim) fn release_pending_dqc_if_any(
        &mut self,
        job_id: i64,
    ) -> Result<(), SimError> {
        if !self
            .job_dqc_release_pending
            .remove(&job_id)
            .unwrap_or(false)
        {
            return Ok(());
        }
        let dqc_device = self
            .jobs_by_id
            .get(&job_id)
            .and_then(|j| {
                j.tasks
                    .iter()
                    .enumerate()
                    .rev()
                    .find(|(_, t)| t.stage == "DQC")
                    .map(|(idx, t)| {
                        self.task_bound_device
                            .get(&(job_id, idx))
                            .cloned()
                            .unwrap_or_else(|| t.device.clone())
                    })
            })
            .or_else(|| {
                self.dynamic_tasks
                    .iter()
                    .filter(|((jid, _), t)| *jid == job_id && t.stage == "DQC")
                    .max_by_key(|((_, idx), _)| *idx)
                    .map(|((jid, idx), t)| {
                        self.task_bound_device
                            .get(&(*jid, *idx))
                            .cloned()
                            .unwrap_or_else(|| t.device.clone())
                    })
            });
        if let Some(device) = dqc_device {
            self.release_dqc(&device, job_id)?;
        }
        Ok(())
    }

    pub(in crate::engine::sim) fn finalize_job_completion(&mut self, job_id: i64) {
        self.job_active_task_idx.remove(&job_id);
        self.job_last_finished_task_idx.remove(&job_id);
        self.completed_jobs.insert(job_id);
        if let Some(parent_id) = self.cutting_completion_parent.get(&job_id).copied() {
            self.logical_completed_jobs.insert(parent_id);
            self.job_end_s.insert(parent_id, self.now);
        } else if !self.synthetic_job_ids.contains(&job_id) {
            self.logical_completed_jobs.insert(job_id);
            self.job_end_s.insert(job_id, self.now);
        }
    }

    pub(in crate::engine::sim) fn handle_full_stage_dqc_done(
        &mut self,
        job_id: i64,
        task_idx: usize,
        task: &NativeStageTask,
    ) -> Result<(), SimError> {
        self.job_dqc_release_pending.insert(job_id, true);
        let plan = self.qec_canonical_segment_plan(job_id, task_idx, task, task.duration_s);
        let (pipeline_idx, dqc_device, dqc_qubits) =
            self.qec_context_values(job_id, task_idx, task);
        self.qec_ensure_state_for_exec(
            job_id,
            task.duration_s.max(0.0),
            Some((plan.pipeline_idx, self.now, plan.segment.resources.clone())),
        );
        let stages = self.qec_handle_after_dqc(job_id);
        for st in stages {
            if st == QecOpKind::DqcRound {
                self.enqueue_qec_dqc_round(job_id, pipeline_idx, &dqc_device, dqc_qubits)?;
            } else {
                self.enqueue_qec_op(job_id, pipeline_idx, &dqc_device, dqc_qubits, st)?;
            }
        }
        Ok(())
    }

    pub(in crate::engine::sim) fn handle_qec_stage_done(
        &mut self,
        job_id: i64,
        task_idx: usize,
        task: &NativeStageTask,
    ) -> Result<(), SimError> {
        let (pipeline_idx, dqc_device, dqc_qubits) =
            self.qec_context_values(job_id, task_idx, task);
        let Some(done_op) = QecOpKind::from_stage_name(&task.stage) else {
            return Ok(());
        };
        if done_op != QecOpKind::CtrlApply {
            if let Some(next_op) = done_op.next_qec_op() {
                self.enqueue_qec_op(job_id, pipeline_idx, &dqc_device, dqc_qubits, next_op)?;
            }
            return Ok(());
        }

        let (stages, advance_pipeline) = self.qec_handle_after_apply(job_id);
        for st in stages {
            if st == QecOpKind::DqcRound {
                self.enqueue_qec_dqc_round(job_id, pipeline_idx, &dqc_device, dqc_qubits)?;
            } else {
                self.enqueue_qec_op(job_id, pipeline_idx, &dqc_device, dqc_qubits, st)?;
            }
        }
        if advance_pipeline {
            self.qec_record_segment_final_apply_boundary(job_id, pipeline_idx, self.now);
            if let Some(next_idx) = self.next_task_index(job_id, pipeline_idx) {
                self.enqueue_task(job_id, next_idx)?;
            } else {
                self.release_pending_dqc_if_any(job_id)?;
                self.finalize_job_completion(job_id);
            }
        }
        Ok(())
    }
}
