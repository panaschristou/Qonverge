use super::*;
use crate::engine::qec::QecOpKind;
use crate::engine::sim::accounting::CanonicalReservationCommit;

impl Engine {
    pub(super) fn qec_work_capacity_units(&self, work: &QecWork) -> f64 {
        match self.qec_work_base_kind(work) {
            BaseKind::Cpu | BaseKind::Gpu => self
                .resources
                .get(&work.device)
                .map(|res| Self::effective_mem_gb_for(res, work.mem_gb))
                .unwrap_or_else(|| work.mem_gb.max(0.0)),
            BaseKind::Qa | BaseKind::Dqc => work.qubits.max(0) as f64,
            _ => 1.0,
        }
    }

    pub(super) fn on_qec_work_start_side_effects(&mut self, work: &QecWork) {
        if work.is_tx() {
            self.qec_typed_buffers_used = true;
            self.qec_buffer_inflight_bytes += work.payload_bytes.max(0);
            self.qec_buffer_peak_bytes = self
                .qec_buffer_peak_bytes
                .max(self.qec_buffer_inflight_bytes);
            self.subroutine_add_buffer_bytes("qec", work.payload_bytes.max(0));
        }
    }

    pub(super) fn on_qec_work_finish_side_effects(&mut self, work: &QecWork) {
        if work.is_tx() {
            self.qec_buffer_inflight_bytes =
                (self.qec_buffer_inflight_bytes - work.payload_bytes.max(0)).max(0);
            self.subroutine_remove_buffer_bytes("qec", work.payload_bytes.max(0));
        }
    }

    pub(in crate::engine::sim) fn start_qec_work(
        &mut self,
        res_name: &str,
        queued: QueuedTask,
        work: QecWork,
    ) -> Result<(), SimError> {
        let done_s = self.start_canonical_qec_work_reservation(res_name, &queued, &work)?;
        self.schedule_event(
            done_s,
            EventKind::QecDone,
            queued.job_id,
            None,
            Some(work),
            Vec::new(),
            String::new(),
        );
        Ok(())
    }

    pub(super) fn start_canonical_qec_work_reservation(
        &mut self,
        res_name: &str,
        queued: &QueuedTask,
        work: &QecWork,
    ) -> Result<f64, SimError> {
        let base_kind = self.qec_work_base_kind(&work);
        if base_kind == BaseKind::Dqc {
            self.reserve_dqc_qubits(res_name, work.qubits, queued.job_id)?;
        }
        let duration_s = work.duration_s.max(0.0);
        let capacity_lane = self
            .canonical_reserve_resource_capacity(
                queued.job_id,
                res_name,
                base_kind,
                work.mem_gb,
                work.qubits,
            )?
            .capacity_lane;
        let demand = self.qec_work_capacity_units(&work).max(0.0);
        self.on_qec_work_start_side_effects(&work);
        let qec_op = work.op;
        let done_s = self.commit_canonical_reservation(CanonicalReservationCommit {
            resource_name: res_name.to_string(),
            stage: ExactStageSignature::Qec(Self::qec_calendar_label_for_op(qec_op)),
            stage_name: qec_op.stage_name().to_string(),
            job_id: queued.job_id,
            task_idx: queued.task_idx,
            seq: queued.seq,
            enqueued_at_s: queued.enqueued_at,
            start_s: self.now,
            duration_s,
            capacity_lane,
            demand,
            queue_area_s: 0.0,
        });
        Ok(done_s)
    }

    pub(super) fn free_qec_work_capacity(&mut self, work: &QecWork) {
        let base_kind = self.qec_work_base_kind(work);
        self.canonical_release_resource_capacity(&work.device, base_kind, work.mem_gb, work.qubits);
    }

    pub(in crate::engine::sim) fn handle_qec_work_done(
        &mut self,
        job_id: i64,
        work: QecWork,
    ) -> Result<(), SimError> {
        self.complete_canonical_qec_work(job_id, work)
    }

    pub(super) fn complete_canonical_qec_work(
        &mut self,
        job_id: i64,
        work: QecWork,
    ) -> Result<(), SimError> {
        self.on_qec_work_finish_side_effects(&work);
        self.free_qec_work_capacity(&work);
        match work.op {
            QecOpKind::DqcRound => {
                self.job_dqc_release_pending.insert(job_id, true);
                let stages = self.qec_handle_after_dqc(job_id);
                for st in stages {
                    if st == QecOpKind::DqcRound {
                        self.enqueue_qec_dqc_round(
                            job_id,
                            work.pipeline_idx,
                            &work.dqc_device,
                            work.dqc_qubits,
                        )?;
                    } else {
                        self.enqueue_qec_op(
                            job_id,
                            work.pipeline_idx,
                            &work.dqc_device,
                            work.dqc_qubits,
                            st,
                        )?;
                    }
                }
            }
            QecOpKind::Readout
            | QecOpKind::SyndromeTx
            | QecOpKind::Decode
            | QecOpKind::FeedbackTx => {
                if let Some(next_op) = work.op.next_qec_op() {
                    self.enqueue_qec_op(
                        job_id,
                        work.pipeline_idx,
                        &work.dqc_device,
                        work.dqc_qubits,
                        next_op,
                    )?;
                }
            }
            QecOpKind::CtrlApply => {
                let (stages, advance_pipeline) = self.qec_handle_after_apply(job_id);
                for st in stages {
                    if st == QecOpKind::DqcRound {
                        self.enqueue_qec_dqc_round(
                            job_id,
                            work.pipeline_idx,
                            &work.dqc_device,
                            work.dqc_qubits,
                        )?;
                    } else {
                        self.enqueue_qec_op(
                            job_id,
                            work.pipeline_idx,
                            &work.dqc_device,
                            work.dqc_qubits,
                            st,
                        )?;
                    }
                }
                if advance_pipeline {
                    self.qec_record_segment_final_apply_boundary(
                        job_id,
                        work.segment_key.task_id,
                        self.now,
                    );
                    if let Some(next_idx) = self.next_task_index(job_id, work.segment_key.task_id) {
                        self.enqueue_task(job_id, next_idx)?;
                    } else {
                        self.release_pending_dqc_if_any(job_id)?;
                        self.finalize_job_completion(job_id);
                    }
                }
            }
        }
        Ok(())
    }
}
