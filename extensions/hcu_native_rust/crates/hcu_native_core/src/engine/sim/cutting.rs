use super::*;

impl Engine {
    pub(super) fn cutting_spawn_enabled_for(&self, job_id: i64, task_idx: usize) -> bool {
        if !self.config.runtime.cutting.enabled {
            return false;
        }
        if !self
            .config
            .runtime
            .cutting
            .scheduling_mode
            .trim()
            .eq_ignore_ascii_case("spawn_child_jobs")
        {
            return false;
        }
        if Self::is_dynamic_task_idx(task_idx) {
            return false;
        }
        let Some(job) = self.jobs_by_id.get(&job_id) else {
            return false;
        };
        if job
            .meta
            .get("cutting_child_job")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
        {
            return false;
        }
        let Some(task) = job.tasks.get(task_idx) else {
            return false;
        };
        task.stage == "DQC_CTRL_STAGE"
    }

    pub(super) fn cutting_fragmented_enabled_for(&self, job_id: i64, task_idx: usize) -> bool {
        if !self.config.runtime.cutting.enabled {
            return false;
        }
        if !self
            .config
            .runtime
            .cutting
            .scheduling_mode
            .trim()
            .eq_ignore_ascii_case("fragmented")
        {
            return false;
        }
        if self.qec_is_full_stage() {
            return false;
        }
        if Self::is_dynamic_task_idx(task_idx) {
            return false;
        }
        let Some(job) = self.jobs_by_id.get(&job_id) else {
            return false;
        };
        if job
            .meta
            .get("cutting_child_job")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
        {
            return false;
        }
        let loops = job
            .meta
            .get("cutting_scheduler_fragments")
            .and_then(|v| v.as_i64())
            .unwrap_or(1);
        if loops <= 1 {
            return false;
        }
        let Some(task) = job.tasks.get(task_idx) else {
            return false;
        };
        task.stage == "DQC_CTRL_STAGE"
    }

    pub(super) fn spawn_cutting_child_jobs(
        &mut self,
        parent_job_id: i64,
        ctrl_stage_idx: usize,
    ) -> Result<bool, SimError> {
        if !self.cutting_spawn_enabled_for(parent_job_id, ctrl_stage_idx) {
            return Ok(false);
        }
        let parent = self
            .jobs_by_id
            .get(&parent_job_id)
            .cloned()
            .expect("parent job exists");
        let dqc_idx = ctrl_stage_idx + 1;
        if parent.tasks.get(dqc_idx).map(|t| t.stage.as_str()) != Some("DQC") {
            return Ok(false);
        }
        let mut readout_idx = dqc_idx + 1;
        while readout_idx < parent.tasks.len()
            && parent.tasks[readout_idx].stage != "DQC_CTRL_READOUT"
        {
            readout_idx += 1;
        }
        if readout_idx >= parent.tasks.len() {
            return Ok(false);
        }
        let seg: Vec<NativeStageTask> = parent.tasks[ctrl_stage_idx..=readout_idx].to_vec();
        let post: Vec<NativeStageTask> = parent.tasks[(readout_idx + 1)..].to_vec();
        let n_children = usize::max(2, usize::min(8, if seg.is_empty() { 2 } else { seg.len() }));
        let dqc_total: f64 = seg
            .iter()
            .filter(|t| t.stage == "DQC")
            .map(|t| t.duration_s.max(0.0))
            .sum();
        let per_child_dqc = if dqc_total > 0.0 {
            dqc_total / (n_children as f64)
        } else {
            0.0
        };
        let mut child_ids = Vec::with_capacity(n_children);
        for _ in 0..n_children {
            child_ids.push(self.next_synthetic_job_id);
            self.next_synthetic_job_id += 1;
        }
        for child_idx in 0..n_children {
            let child_id = child_ids[child_idx];
            let mut child_tasks: Vec<NativeStageTask> = seg
                .iter()
                .map(|t| {
                    let mut out = t.clone();
                    if out.stage == "DQC" && per_child_dqc > 0.0 {
                        out.duration_s = per_child_dqc;
                    }
                    out
                })
                .collect();
            if child_idx == n_children - 1 {
                let wait_for: Vec<serde_json::Value> = child_ids[..(n_children - 1)]
                    .iter()
                    .copied()
                    .map(serde_json::Value::from)
                    .collect();
                for (post_idx, t) in post.iter().enumerate() {
                    let mut out = t.clone();
                    if post_idx == 0 && !wait_for.is_empty() {
                        out.meta.insert(
                            "wait_for_job_ids".to_string(),
                            serde_json::Value::Array(wait_for.clone()),
                        );
                    }
                    child_tasks.push(out);
                }
                self.cutting_completion_parent
                    .insert(child_id, parent_job_id);
            }
            let mut meta = HashMap::new();
            meta.insert(
                "cutting_child_job".to_string(),
                serde_json::Value::Bool(true),
            );
            meta.insert(
                "cutting_parent_job_id".to_string(),
                serde_json::Value::from(parent_job_id),
            );
            meta.insert(
                "cutting_child_index".to_string(),
                serde_json::Value::from(child_idx as i64),
            );
            meta.insert(
                "cutting_child_count".to_string(),
                serde_json::Value::from(n_children as i64),
            );
            let child_job = NativeJobSpec {
                job_id: child_id,
                arrive_time_s: self.now,
                workload: parent.workload.clone(),
                tasks: child_tasks,
                meta,
            };
            self.synthetic_job_ids.insert(child_id);
            self.jobs_by_id.insert(child_id, child_job);
        }
        for child_id in child_ids {
            self.enqueue_task(child_id, 0)?;
        }
        Ok(true)
    }

    pub(super) fn insert_fragmented_cutting_chain(
        &mut self,
        job_id: i64,
        ctrl_stage_idx: usize,
    ) -> Result<Option<usize>, SimError> {
        if !self.cutting_fragmented_enabled_for(job_id, ctrl_stage_idx) {
            return Ok(None);
        }
        let parent = self
            .jobs_by_id
            .get(&job_id)
            .cloned()
            .expect("parent job exists");
        let dqc_idx = ctrl_stage_idx + 1;
        if parent.tasks.get(dqc_idx).map(|t| t.stage.as_str()) != Some("DQC") {
            return Ok(None);
        }
        let mut readout_idx = dqc_idx + 1;
        while readout_idx < parent.tasks.len()
            && parent.tasks[readout_idx].stage != "DQC_CTRL_READOUT"
        {
            readout_idx += 1;
        }
        if readout_idx >= parent.tasks.len() {
            return Ok(None);
        }
        let loops = parent
            .meta
            .get("cutting_scheduler_fragments")
            .and_then(|v| v.as_i64())
            .unwrap_or(1)
            .max(1) as usize;
        if loops <= 1 {
            return Ok(None);
        }
        let fragment_qubits = parent
            .meta
            .get("cutting_fragment_qubits")
            .and_then(|v| v.as_i64())
            .unwrap_or_else(|| parent.tasks[dqc_idx].qubits);
        let ctrl_task = parent.tasks[ctrl_stage_idx].clone();
        let dqc_task = parent.tasks[dqc_idx].clone();
        let readout_task = parent.tasks[readout_idx].clone();
        let continue_after = self.next_task_index(job_id, readout_idx);
        let per_loop_dqc_s = dqc_task.duration_s.max(0.0) / (loops as f64);

        let mut created: Vec<usize> = Vec::new();
        for _ in 0..loops {
            let mut append_task = |task: NativeStageTask| {
                let idx = self.next_dynamic_task_idx;
                self.next_dynamic_task_idx += 1;
                self.dynamic_tasks.insert((job_id, idx), task);
                created.push(idx);
            };
            append_task(ctrl_task.clone());
            let mut split_dqc = dqc_task.clone();
            split_dqc.duration_s = per_loop_dqc_s;
            if fragment_qubits > 0 {
                split_dqc.qubits = fragment_qubits;
            }
            append_task(split_dqc);
            append_task(readout_task.clone());
        }
        if created.is_empty() {
            return Ok(None);
        }
        for win in created.windows(2) {
            self.dynamic_next.insert((job_id, win[0]), Some(win[1]));
        }
        let last_idx = *created.last().expect("created non-empty");
        self.dynamic_next.insert((job_id, last_idx), continue_after);
        Ok(Some(created[0]))
    }
}
