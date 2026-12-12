use super::*;

mod batching;
mod dispatch;
mod lifecycle;
mod resource_fit;
mod work;

impl Engine {
    pub(super) fn qec_full_stage_prepare_dqc_duration(
        &mut self,
        job_id: i64,
        task_idx: usize,
        task: &NativeStageTask,
        nominal_s: f64,
        _start_event_seq: u64,
    ) -> Result<f64, SimError> {
        if !self.qec_is_full_stage() || task.stage != "DQC" {
            return Ok(nominal_s.max(0.0));
        }
        let nominal = nominal_s.max(0.0);
        let plan = self.qec_canonical_segment_plan(job_id, task_idx, task, nominal);
        self.qec_record_canonical_segment_telemetry(&plan.segment);
        self.qec_ensure_state_for_exec(
            job_id,
            nominal,
            Some((plan.pipeline_idx, self.now, plan.segment.resources.clone())),
        );
        if let Some(state) = self.qec_states.get(&job_id) {
            return Ok(state.round_exec_s.max(0.0));
        }
        Err(SimError::InvariantViolation {
            phase: "qec_full_stage_prepare_dqc_duration".to_string(),
            message: format!("missing canonical QEC state for job {job_id} task {task_idx}"),
        })
    }
}
