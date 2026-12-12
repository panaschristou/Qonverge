use super::accounting::CanonicalReservationCommit;
use super::*;

impl Engine {
    pub(super) fn start_task(
        &mut self,
        res_name: &str,
        queued: QueuedTask,
    ) -> Result<(), SimError> {
        if let Some(batch_stage) = queued.batch_stage.clone() {
            let duration_s = queued.batch_duration_s.max(0.0);
            let capacity_lane = self
                .canonical_reserve_resource_capacity(
                    queued.job_id,
                    res_name,
                    BaseKind::Unknown,
                    0.0,
                    0,
                )?
                .capacity_lane;
            let done_s = self.commit_canonical_reservation(CanonicalReservationCommit {
                resource_name: res_name.to_string(),
                stage: ExactStageSignature::Batch(batch_stage.clone()),
                stage_name: batch_stage.clone(),
                job_id: queued.job_id,
                task_idx: queued.task_idx,
                seq: queued.seq,
                enqueued_at_s: queued.enqueued_at,
                start_s: self.now,
                duration_s,
                capacity_lane,
                demand: 1.0,
                queue_area_s: 0.0,
            });
            *self.batch_count.entry(batch_stage).or_insert(0) += 1;
            self.schedule_event(
                done_s,
                EventKind::BatchDone,
                queued.job_id,
                None,
                None,
                queued.batch_entries,
                res_name.to_string(),
            );
        } else {
            if let Some(work) = queued.qec_work.clone() {
                return self.start_qec_work(res_name, queued, work);
            }
            let task_idx = queued.task_idx.ok_or(SimError::MissingTaskIndex)?;
            let task = self.task(queued.job_id, task_idx).clone();
            let base_kind = self.task_base_kind(&task);
            let mut duration_s =
                if task.meta.contains_key("route_src") && task.meta.contains_key("route_dst") {
                    self.tx_duration_for_binding(queued.job_id, &task, &queued.device)
                } else {
                    task.duration_s.max(0.0)
                };
            duration_s = self.qec_full_stage_prepare_dqc_duration(
                queued.job_id,
                task_idx,
                &task,
                duration_s,
                self.seq.saturating_add(1),
            )?;
            duration_s =
                self.qec_fluid_prepare_duration(queued.job_id, task_idx, &task, duration_s);
            if base_kind == BaseKind::Dqc {
                self.reserve_dqc(res_name, &task, queued.job_id)?;
            }
            let capacity_lane = self
                .canonical_reserve_resource_capacity(
                    queued.job_id,
                    res_name,
                    base_kind,
                    task.mem_gb,
                    task.qubits,
                )?
                .capacity_lane;
            let demand = self.capacity_units_for_task(&task).max(0.0);
            self.job_active_task_idx.insert(queued.job_id, task_idx);
            self.on_task_start_side_effects(&task);
            let done_s = self.commit_canonical_reservation(CanonicalReservationCommit {
                resource_name: queued.device.clone(),
                stage: ExactStageSignature::Stage(task.stage.clone()),
                stage_name: task.stage.clone(),
                job_id: queued.job_id,
                task_idx: Some(task_idx),
                seq: queued.seq,
                enqueued_at_s: queued.enqueued_at,
                start_s: self.now,
                duration_s,
                capacity_lane,
                demand,
                queue_area_s: 0.0,
            });
            self.schedule_event(
                done_s,
                EventKind::Done,
                queued.job_id,
                Some(task_idx),
                None,
                Vec::new(),
                String::new(),
            );
        }
        Ok(())
    }

    pub(in crate::engine::sim) fn free_task_capacity(
        &mut self,
        job_id: i64,
        task_idx: usize,
        task: &NativeStageTask,
    ) {
        let actual_device = self
            .task_bound_device
            .get(&(job_id, task_idx))
            .cloned()
            .unwrap_or_else(|| task.device.clone());
        let base_kind = self.task_base_kind(task);
        self.canonical_release_resource_capacity(
            &actual_device,
            base_kind,
            task.mem_gb,
            task.qubits,
        );
    }

    pub(in crate::engine::sim) fn handle_batch_done(
        &mut self,
        entries: &[(i64, usize)],
        resource_name: &str,
    ) -> Result<(), SimError> {
        self.canonical_release_resource_capacity(resource_name, BaseKind::Unknown, 0.0, 0);
        for (job_id, task_idx) in entries {
            if let Some(next_idx) = self.next_task_index(*job_id, *task_idx) {
                self.enqueue_task(*job_id, next_idx)?;
            } else {
                self.finalize_job_completion(*job_id);
            }
        }
        Ok(())
    }
}
