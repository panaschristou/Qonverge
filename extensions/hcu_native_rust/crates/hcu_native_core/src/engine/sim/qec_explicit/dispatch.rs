use super::*;

impl Engine {
    pub(super) fn select_queue_index(
        &self,
        res: &ResourceState,
    ) -> Result<Option<usize>, SimError> {
        let policy_name = self.policy_name();
        let mut best_idx: Option<usize> = None;
        let mut best_score: Option<(f64, f64, i64)> = None;
        let mut eligible_non_batch: Vec<usize> = Vec::new();
        let mut dqc_stage_candidates: Vec<usize> = Vec::new();
        if self.config.runtime.qec.enabled {
            for (idx, queued) in res.queue.iter().enumerate() {
                if queued.qec_work.is_some() && self.fits(res, queued)? {
                    return Ok(Some(idx));
                }
            }
            if self.qec_active_segment_hard_reserves_resource(&res.spec.id) {
                return Ok(None);
            }
        }
        for (idx, queued) in res.queue.iter().enumerate() {
            if !self.fits(res, queued)? {
                continue;
            }
            if queued.batch_stage.is_some() {
                if policy_name == "max_pressure" {
                    let score = (
                        self.base_workload(&queued.device)
                            + 0.01 * (self.now - queued.enqueued_at).max(0.0),
                        0.0,
                        -(queued.seq as i64),
                    );
                    match best_score {
                        None => {
                            best_score = Some(score);
                            best_idx = Some(idx);
                        }
                        Some(cur) if score > cur => {
                            best_score = Some(score);
                            best_idx = Some(idx);
                        }
                        _ => {}
                    }
                    continue;
                }
                return Ok(Some(idx));
            }
            if let Some(work) = queued.qec_work.as_ref() {
                eligible_non_batch.push(idx);
                let base = self.qec_work_base_name(work);
                if policy_name == "fifo" || policy_name == "timeout_batch" {
                    return Ok(Some(idx));
                }
                if policy_name == "gmp"
                    && (base == "QA" || base == "DQC" || base == "QA_CTRL" || base == "DQC_CTRL")
                {
                    return Ok(Some(idx));
                }
                if policy_name == "hoba"
                    && (res.spec.id.starts_with("QA") || res.spec.id.starts_with("DQC"))
                {
                    continue;
                }
                let next_base = self.qec_work_next_base_name(queued.job_id, work);
                let feeds_qa = matches!(next_base.as_deref(), Some("QA") | Some("QA_CTRL"));
                let feeds_dqc = matches!(next_base.as_deref(), Some("DQC") | Some("DQC_CTRL"));
                let score = policies::score(
                    &self.config.policy.name,
                    &self.config.policy.params,
                    self.now,
                    queued.enqueued_at,
                    queued.seq,
                    work.duration_s.max(0.0),
                    self.base_workload(&base),
                    next_base
                        .as_deref()
                        .map(|b| self.base_workload(b))
                        .unwrap_or(0.0),
                    feeds_qa,
                    feeds_dqc,
                    self.queue_plus_running_base("QA"),
                    self.queue_plus_running_base("DQC"),
                );
                let score = if policy_name == "max_pressure" {
                    (
                        score.0 + self.qec_work_drain_priority_bonus(queued.job_id, work),
                        score.1,
                        score.2,
                    )
                } else {
                    score
                };
                match best_score {
                    None => {
                        best_score = Some(score);
                        best_idx = Some(idx);
                    }
                    Some(cur) if score > cur => {
                        best_score = Some(score);
                        best_idx = Some(idx);
                    }
                    _ => {}
                }
                continue;
            }
            let task_idx = queued.task_idx.ok_or(SimError::MissingTaskIndex)?;
            let task = self.task(queued.job_id, task_idx);
            eligible_non_batch.push(idx);
            if task.stage == "DQC_CTRL_STAGE" {
                dqc_stage_candidates.push(idx);
            }
            let base = self.task_base(task);
            if policy_name == "fifo" || policy_name == "timeout_batch" {
                return Ok(Some(idx));
            }
            if policy_name == "gmp"
                && (base == "QA" || base == "DQC" || base == "QA_CTRL" || base == "DQC_CTRL")
            {
                return Ok(Some(idx));
            }
            if policy_name == "hoba"
                && (res.spec.id.starts_with("QA") || res.spec.id.starts_with("DQC"))
            {
                continue;
            }
            let next_base = self.next_stage_base(queued.job_id, task_idx);
            let feeds_qa = matches!(next_base.as_deref(), Some("QA") | Some("QA_CTRL"));
            let feeds_dqc = matches!(next_base.as_deref(), Some("DQC") | Some("DQC_CTRL"));
            let score = policies::score(
                &self.config.policy.name,
                &self.config.policy.params,
                self.now,
                queued.enqueued_at,
                queued.seq,
                task.duration_s.max(0.0),
                self.base_workload(&base),
                next_base
                    .as_deref()
                    .map(|b| self.base_workload(b))
                    .unwrap_or(0.0),
                feeds_qa,
                feeds_dqc,
                self.queue_plus_running_base("QA"),
                self.queue_plus_running_base("DQC"),
            );
            let score = if policy_name == "max_pressure" {
                (
                    score.0 + self.qec_drain_priority_bonus(queued.job_id, task),
                    score.1,
                    score.2,
                )
            } else {
                score
            };
            match best_score {
                None => {
                    best_score = Some(score);
                    best_idx = Some(idx);
                }
                Some(cur) if score > cur => {
                    best_score = Some(score);
                    best_idx = Some(idx);
                }
                _ => {}
            }
        }
        if policy_name == "max_pressure"
            && self
                .config
                .policy
                .params
                .get("gate_dqc_ctrl")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
            && res.spec.base == "DQC_CTRL"
            && !dqc_stage_candidates.is_empty()
        {
            let gate_min = self.policy_params_usize("gate_min_tasks", 2);
            let gate_max_wait = self
                .config
                .policy
                .params
                .get("gate_max_wait_s")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0);
            let oldest_wait = self.oldest_wait_for_resource(res);
            if dqc_stage_candidates.len() < gate_min && oldest_wait < gate_max_wait {
                let mut alt_best: Option<(usize, (f64, f64, i64))> = None;
                for idx in eligible_non_batch {
                    if dqc_stage_candidates.contains(&idx) {
                        continue;
                    }
                    let queued = &res.queue[idx];
                    if let Some(work) = queued.qec_work.as_ref() {
                        let base = self.qec_work_base_name(work);
                        let next_base = self.qec_work_next_base_name(queued.job_id, work);
                        let feeds_qa = matches!(next_base.as_deref(), Some("QA") | Some("QA_CTRL"));
                        let feeds_dqc =
                            matches!(next_base.as_deref(), Some("DQC") | Some("DQC_CTRL"));
                        let score = policies::score(
                            &self.config.policy.name,
                            &self.config.policy.params,
                            self.now,
                            queued.enqueued_at,
                            queued.seq,
                            work.duration_s.max(0.0),
                            self.base_workload(&base),
                            next_base
                                .as_deref()
                                .map(|b| self.base_workload(b))
                                .unwrap_or(0.0),
                            feeds_qa,
                            feeds_dqc,
                            self.queue_plus_running_base("QA"),
                            self.queue_plus_running_base("DQC"),
                        );
                        let score = if policy_name == "max_pressure" {
                            (
                                score.0 + self.qec_work_drain_priority_bonus(queued.job_id, work),
                                score.1,
                                score.2,
                            )
                        } else {
                            score
                        };
                        match alt_best {
                            None => alt_best = Some((idx, score)),
                            Some((_, cur)) if score > cur => alt_best = Some((idx, score)),
                            _ => {}
                        }
                        continue;
                    }
                    let task_idx = queued.task_idx.ok_or(SimError::MissingTaskIndex)?;
                    let task = self.task(queued.job_id, task_idx);
                    let next_base = self.next_stage_base(queued.job_id, task_idx);
                    let feeds_qa = matches!(next_base.as_deref(), Some("QA") | Some("QA_CTRL"));
                    let feeds_dqc = matches!(next_base.as_deref(), Some("DQC") | Some("DQC_CTRL"));
                    let score = policies::score(
                        &self.config.policy.name,
                        &self.config.policy.params,
                        self.now,
                        queued.enqueued_at,
                        queued.seq,
                        task.duration_s.max(0.0),
                        self.base_workload(&self.task_base(task)),
                        next_base
                            .as_deref()
                            .map(|b| self.base_workload(b))
                            .unwrap_or(0.0),
                        feeds_qa,
                        feeds_dqc,
                        self.queue_plus_running_base("QA"),
                        self.queue_plus_running_base("DQC"),
                    );
                    let score = if policy_name == "max_pressure" {
                        (
                            score.0 + self.qec_drain_priority_bonus(queued.job_id, task),
                            score.1,
                            score.2,
                        )
                    } else {
                        score
                    };
                    match alt_best {
                        None => alt_best = Some((idx, score)),
                        Some((_, cur)) if score > cur => alt_best = Some((idx, score)),
                        _ => {}
                    }
                }
                if let Some((idx, _)) = alt_best {
                    return Ok(Some(idx));
                }
                return Ok(None);
            }
        }
        if policy_name == "hoba"
            && (res.spec.id.starts_with("QA") || res.spec.id.starts_with("DQC"))
        {
            let k = 0.05;
            let mut best: Option<(usize, f64, f64)> = None;
            for idx in eligible_non_batch {
                let queued = &res.queue[idx];
                if queued.batch_stage.is_some() {
                    return Ok(Some(idx));
                }
                if let Some(work) = queued.qec_work.as_ref() {
                    let value =
                        work.duration_s.max(0.0) - k * (self.now - queued.enqueued_at).max(0.0);
                    match best {
                        None => best = Some((idx, value, queued.enqueued_at)),
                        Some((_, cur_v, cur_t))
                            if value < cur_v || (value == cur_v && queued.enqueued_at < cur_t) =>
                        {
                            best = Some((idx, value, queued.enqueued_at))
                        }
                        _ => {}
                    }
                    continue;
                }
                let task_idx = queued.task_idx.ok_or(SimError::MissingTaskIndex)?;
                let task = self.task(queued.job_id, task_idx);
                let value = task.duration_s.max(0.0) - k * (self.now - queued.enqueued_at).max(0.0);
                match best {
                    None => best = Some((idx, value, queued.enqueued_at)),
                    Some((_, cur_v, cur_t))
                        if value < cur_v || (value == cur_v && queued.enqueued_at < cur_t) =>
                    {
                        best = Some((idx, value, queued.enqueued_at))
                    }
                    _ => {}
                }
            }
            return Ok(best.map(|x| x.0));
        }
        Ok(best_idx)
    }

    fn qec_active_segment_hard_reserves_resource(&self, resource_name: &str) -> bool {
        if !self.qec_is_full_stage() {
            return false;
        }
        self.qec_states.values().any(|state| {
            !state.is_drained()
                && [
                    state.dqc_device.as_str(),
                    state.ctrl_device.as_str(),
                    state.decode_device.as_str(),
                    state.syndrome_link.as_str(),
                    state.feedback_link.as_str(),
                ]
                .into_iter()
                .any(|reserved| !reserved.is_empty() && reserved == resource_name)
        })
    }

    pub(super) fn canonical_dispatch_choice(
        &self,
        res: &ResourceState,
    ) -> Result<(Option<usize>, Option<PolicyDecisionSignature>), SimError> {
        if res.queue.is_empty() {
            return Ok((None, None));
        }
        let choice = self.select_queue_index(res)?;
        let signature = choice
            .map(|idx| self.policy_signature_for_choice(res, idx))
            .transpose()?
            .flatten();
        Ok((choice, signature))
    }

    pub(in crate::engine::sim) fn dispatch_all(&mut self) -> Result<(), SimError> {
        let mut progressed = true;
        while progressed {
            progressed = false;
            self.maybe_form_batches()?;
            let resource_indices = self.resource_order.clone();
            for res_idx in resource_indices {
                loop {
                    let resource_name = self
                        .resources
                        .name(res_idx)
                        .expect("resource exists")
                        .to_string();
                    let queue_is_empty = self
                        .resources
                        .get_idx(res_idx)
                        .map(|res| res.queue.is_empty())
                        .unwrap_or(true);
                    if queue_is_empty {
                        break;
                    }
                    if let Some(blocked_until_s) = self
                        .resource_dispatch_blocked_until_s
                        .get(&resource_name)
                        .copied()
                    {
                        if blocked_until_s > self.now + 1e-12 {
                            let has_future_wake = self
                                .resource_dispatch_wake_scheduled_until_s
                                .get(&resource_name)
                                .copied()
                                .is_some_and(|wake_s| wake_s > self.now + 1e-12);
                            if !has_future_wake {
                                self.resource_dispatch_wake_scheduled_until_s
                                    .insert(resource_name.clone(), blocked_until_s);
                                self.schedule_event(
                                    blocked_until_s,
                                    EventKind::DispatchWake,
                                    0,
                                    None,
                                    None,
                                    Vec::new(),
                                    resource_name,
                                );
                            }
                            break;
                        }
                        self.resource_dispatch_blocked_until_s
                            .remove(&resource_name);
                        self.resource_dispatch_wake_scheduled_until_s
                            .remove(&resource_name);
                    }
                    let (choice_idx, policy_signature) = {
                        let res_ref = self.resources.get_idx(res_idx).expect("resource exists");
                        self.canonical_dispatch_choice(res_ref)?
                    };
                    if policy_signature.is_some() {
                        self.qec_policy_signature_used = true;
                    }
                    let Some(idx) = choice_idx else { break };
                    let candidate = {
                        let res_ref = self.resources.get_idx(res_idx).expect("resource exists");
                        res_ref.queue[idx].clone()
                    };
                    let duration_s = self.queued_dispatch_duration_s(&candidate)?;
                    self.debug_selected_dispatch_candidate(
                        "candidate",
                        &resource_name,
                        &candidate,
                        duration_s,
                        None,
                    );
                    let queued = {
                        let res_mut = self
                            .resources
                            .get_mut_idx(res_idx)
                            .expect("resource exists");
                        remove_queued(&mut res_mut.queue, idx)
                    };
                    self.debug_selected_dispatch_candidate(
                        "start",
                        &resource_name,
                        &queued,
                        duration_s,
                        None,
                    );
                    self.start_task(&resource_name, queued)?;
                    progressed = true;
                }
            }
        }
        Ok(())
    }

    fn debug_selected_dispatch_candidate(
        &self,
        action: &str,
        resource_name: &str,
        queued: &QueuedTask,
        duration_s: f64,
        blocked_until_s: Option<f64>,
    ) {
        let Ok(raw_job_id) = std::env::var("HYBRIDQC_DEBUG_DISPATCH_JOB") else {
            return;
        };
        let Ok(job_id) = raw_job_id.trim().parse::<i64>() else {
            return;
        };
        if queued.job_id != job_id {
            return;
        }
        if let Ok(raw_task_idx) = std::env::var("HYBRIDQC_DEBUG_DISPATCH_TASK") {
            if let Ok(task_idx) = raw_task_idx.trim().parse::<usize>() {
                if queued.task_idx != Some(task_idx) {
                    return;
                }
            }
        }
        let stage = queued
            .task_idx
            .and_then(|task_idx| self.jobs_by_id.get(&queued.job_id)?.tasks.get(task_idx))
            .map(|task| task.stage.as_str())
            .or(queued.batch_stage.as_deref())
            .unwrap_or_else(|| {
                queued
                    .qec_work
                    .as_ref()
                    .map(|work| work.op.stage_name())
                    .unwrap_or("unknown")
            });
        eprintln!(
            "hybridqc_dispatch_debug action={} now={:.15} resource={} job={} task={:?} stage={} queued_device={} enqueued_at={:.15} seq={} duration_s={:.15} blocked_until={}",
            action,
            self.now,
            resource_name,
            queued.job_id,
            queued.task_idx,
            stage,
            queued.device,
            queued.enqueued_at,
            queued.seq,
            duration_s,
            blocked_until_s
                .map(|value| format!("{value:.15}"))
                .unwrap_or_else(|| "none".to_string())
        );
    }
}
