use super::*;

impl Engine {
    pub(super) fn task_base(&self, task: &NativeStageTask) -> String {
        if let Some(bind_base) = task.meta.get("bind_base").and_then(|v| v.as_str()) {
            if !bind_base.is_empty() {
                return bind_base.to_string();
            }
        }
        self.resources
            .get(&task.device)
            .map(|r| r.spec.base.clone())
            .unwrap_or_else(|| task.device.clone())
    }

    pub(super) fn base_load_for_resource(&self, res: &ResourceState, base: &str) -> f64 {
        if base == "QA" || base == "DQC" {
            res.qubits_in_use as f64
        } else {
            res.devices_in_use as f64
        }
    }

    pub(super) fn group_names(&self, base: &str) -> Vec<String> {
        let mut out: Vec<String> = self
            .config
            .graph
            .nodes
            .iter()
            .filter(|n| n.base == base)
            .map(|n| n.id.clone())
            .collect();
        out.sort();
        out
    }

    pub(super) fn is_sticky_base(base: &str) -> bool {
        matches!(
            base,
            "QA" | "DQC" | "QA_CTRL" | "DQC_CTRL" | "QEC_DEDICATED"
        )
    }

    pub(super) fn choose_binding_for_base(&mut self, job_id: i64, base: &str) -> String {
        let choices = self.group_names(base);
        if choices.is_empty() {
            return base.to_string();
        }
        if choices.len() == 1 {
            return choices[0].clone();
        }
        let key = (job_id, base.to_string());
        if Self::is_sticky_base(base) {
            if let Some(existing) = self.job_binding.get(&key) {
                if self.resources.contains_key(existing) {
                    return existing.clone();
                }
            }
        }
        let chosen = choices
            .into_iter()
            .min_by(|a, b| {
                let res_a = self.resources.get(a).expect("resource exists");
                let res_b = self.resources.get(b).expect("resource exists");
                let score_a = (
                    self.base_load_for_resource(res_a, base),
                    res_a.queue.len(),
                    a.clone(),
                );
                let score_b = (
                    self.base_load_for_resource(res_b, base),
                    res_b.queue.len(),
                    b.clone(),
                );
                score_a
                    .0
                    .partial_cmp(&score_b.0)
                    .unwrap_or(Ordering::Equal)
                    .then(score_a.1.cmp(&score_b.1))
                    .then(score_a.2.cmp(&score_b.2))
            })
            .unwrap_or_else(|| base.to_string());
        if Self::is_sticky_base(base) {
            self.job_binding.insert(key, chosen.clone());
        }
        chosen
    }

    pub(super) fn choose_runtime_device(&mut self, job_id: i64, task_idx: usize) -> String {
        let task = self.task(job_id, task_idx).clone();
        let base = self.task_base(&task);
        let choices = self.group_names(&base);
        if choices.len() <= 1 {
            return choices.into_iter().next().unwrap_or(task.device);
        }
        self.choose_binding_for_base(job_id, &base)
    }

    pub(super) fn task_stage_kind(task: &NativeStageTask) -> StageKind {
        let direct = StageKind::from_id(task.stage_id);
        if direct != StageKind::Unknown {
            direct
        } else {
            StageKind::from_name(&task.stage)
        }
    }

    pub(super) fn device_base_id_for(&self, device: &str) -> i32 {
        match self.resources.get(device).map(|r| r.spec.base.as_str()) {
            Some("QA_CTRL") => 1,
            Some("DQC_CTRL") => 2,
            Some("CPU") => 3,
            Some("GPU") => 4,
            Some("QA") => 5,
            Some("DQC") => 6,
            Some("QEC_DEDICATED") => 7,
            _ => 0,
        }
    }

    pub(super) fn task_base_kind(&self, task: &NativeStageTask) -> BaseKind {
        let direct = BaseKind::from_id(task.device_base_id);
        if direct != BaseKind::Unknown {
            return direct;
        }
        match self.task_base(task).as_str() {
            "QA_CTRL" => BaseKind::QaCtrl,
            "DQC_CTRL" => BaseKind::DqcCtrl,
            "CPU" => BaseKind::Cpu,
            "GPU" => BaseKind::Gpu,
            "QA" => BaseKind::Qa,
            "DQC" => BaseKind::Dqc,
            "QEC_DEDICATED" => BaseKind::QecDedicated,
            _ => BaseKind::Unknown,
        }
    }

    pub(super) fn capacity_units_for_task(&self, task: &NativeStageTask) -> f64 {
        match self.task_base(task).as_str() {
            "CPU" | "GPU" => self
                .resources
                .get(&task.device)
                .map(|res| {
                    if res.spec.memory_gb > 0.0 {
                        task.mem_gb.max(0.0).min(res.spec.memory_gb)
                    } else {
                        task.mem_gb.max(0.0)
                    }
                })
                .unwrap_or_else(|| task.mem_gb.max(0.0)),
            "QA" | "DQC" => task.qubits.max(0) as f64,
            _ => 1.0,
        }
    }

    pub(super) fn base_workload(&self, node: &str) -> f64 {
        let names: Vec<String> = if self.resources.contains_key(node) {
            vec![node.to_string()]
        } else {
            self.resource_names_for_base(node)
        };
        let mut total = 0.0;
        for name in names {
            let Some(res) = self.resources.get(&name) else {
                continue;
            };
            let wq: f64 = res
                .queue
                .iter()
                .map(|queued| {
                    if let Some(batch_stage) = queued.batch_stage.as_deref() {
                        if batch_stage == "QA_BATCH" || batch_stage == "DQC_BATCH" {
                            queued.batch_duration_s.max(0.0)
                        } else {
                            0.0
                        }
                    } else if let Some(task_idx) = queued.task_idx {
                        self.task(queued.job_id, task_idx).duration_s.max(0.0)
                    } else if let Some(work) = queued.qec_work.as_ref() {
                        work.duration_s.max(0.0)
                    } else {
                        0.0
                    }
                })
                .sum();
            if res.devices_in_use == 0 {
                total += wq;
                continue;
            }
            let avg = if res.queue.is_empty() {
                0.0
            } else {
                wq / (res.queue.len() as f64)
            };
            total += wq + (res.devices_in_use as f64) * avg;
        }
        total
    }

    pub(super) fn queue_plus_running_base(&self, base: &str) -> usize {
        self.resources
            .values()
            .filter(|r| r.spec.base == base)
            .map(|r| r.queue.len() + r.devices_in_use)
            .sum()
    }

    pub(super) fn oldest_wait_for_resource(&self, res: &ResourceState) -> f64 {
        res.queue
            .iter()
            .map(|q| (self.now - q.enqueued_at).max(0.0))
            .fold(0.0, f64::max)
    }

    pub(super) fn next_stage_base(&self, job_id: i64, task_idx: usize) -> Option<String> {
        let next_stage = self.next_stage_name(job_id, task_idx)?;
        Some(self.stage_base_for_name(next_stage))
    }

    pub(super) fn meta_str(task: &NativeStageTask, key: &str) -> Option<String> {
        task.meta
            .get(key)
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
    }

    pub(super) fn task_waits_satisfied(&self, task: &NativeStageTask) -> bool {
        let Some(val) = task.meta.get("wait_for_job_ids") else {
            return true;
        };
        let Some(arr) = val.as_array() else {
            return true;
        };
        arr.iter().all(|v| {
            v.as_i64()
                .map(|jid| self.completed_jobs.contains(&jid))
                .unwrap_or(true)
        })
    }

    pub(super) fn stage_base_for_name(&self, stage: &str) -> String {
        match stage {
            "COMPILATION_ANALYZE" | "COMPILATION_ROUTE" => self
                .find_device(&self.config.runtime.compilation.compile_device)
                .and_then(|dev| self.resources.get(&dev).map(|r| r.spec.base.clone()))
                .unwrap_or_else(|| self.config.runtime.compilation.compile_device.clone()),
            "CUT_SELECT" => self
                .find_device(&self.config.runtime.cutting.optimizer_device)
                .and_then(|dev| self.resources.get(&dev).map(|r| r.spec.base.clone()))
                .unwrap_or_else(|| self.config.runtime.cutting.optimizer_device.clone()),
            "CUT_PREPARE" | "QEC_CTRL_APPLY" => "DQC_CTRL".to_string(),
            "CUT_RECONSTRUCT" => self
                .find_device(&self.config.runtime.cutting.reconstruction_device)
                .and_then(|dev| self.resources.get(&dev).map(|r| r.spec.base.clone()))
                .unwrap_or_else(|| self.config.runtime.cutting.reconstruction_device.clone()),
            "QEM_CALIBRATE" => self
                .find_device(&self.config.runtime.qem.calibration_device)
                .and_then(|dev| self.resources.get(&dev).map(|r| r.spec.base.clone()))
                .unwrap_or_else(|| self.config.runtime.qem.calibration_device.clone()),
            "QEM_APPLY" => self
                .find_device(&self.config.runtime.qem.apply_device)
                .and_then(|dev| self.resources.get(&dev).map(|r| r.spec.base.clone()))
                .unwrap_or_else(|| self.config.runtime.qem.apply_device.clone()),
            "QEC_DECODE" => {
                if self
                    .config
                    .runtime
                    .qec
                    .compute_mode
                    .trim()
                    .eq_ignore_ascii_case("dedicated")
                {
                    "QEC_DEDICATED".to_string()
                } else {
                    self.find_device(&self.config.runtime.qec.decode_device)
                        .and_then(|dev| self.resources.get(&dev).map(|r| r.spec.base.clone()))
                        .unwrap_or_else(|| self.config.runtime.qec.decode_device.clone())
                }
            }
            _ => {
                if let Some(dev) = self.find_device(stage) {
                    self.resources
                        .get(&dev)
                        .map(|r| r.spec.base.clone())
                        .unwrap_or_else(|| stage.to_string())
                } else {
                    stage.to_string()
                }
            }
        }
    }

    pub(super) fn edge_time_s(&self, src: &str, dst: &str, payload_bytes: i64) -> Option<f64> {
        if let Some(t) = self.edge_cache.edge_time_s(src, dst, payload_bytes) {
            return Some(t);
        }
        for edge in &self.config.graph.edges {
            if edge.src == src && edge.dst == dst {
                let transfer = if edge.bandwidth_bps > 0.0 {
                    (payload_bytes.max(0) as f64) / edge.bandwidth_bps
                } else {
                    0.0
                };
                return Some(edge.latency_s + transfer);
            }
        }
        None
    }

    pub(super) fn route_time_s(
        &self,
        src: &str,
        dst: &str,
        payload_bytes: i64,
        fallback: f64,
    ) -> f64 {
        if let Some(t) = self.edge_time_s(src, dst, payload_bytes) {
            return t.max(0.0);
        }
        let mut dist: HashMap<String, f64> = self
            .config
            .graph
            .nodes
            .iter()
            .map(|n| (n.id.clone(), f64::INFINITY))
            .collect();
        dist.insert(src.to_string(), 0.0);
        let mut visited: HashSet<String> = HashSet::new();
        loop {
            let mut cur: Option<String> = None;
            let mut cur_dist = f64::INFINITY;
            for (name, d) in &dist {
                if visited.contains(name) {
                    continue;
                }
                if *d < cur_dist {
                    cur = Some(name.clone());
                    cur_dist = *d;
                }
            }
            let Some(cur_node) = cur else { break };
            if cur_node == dst {
                break;
            }
            visited.insert(cur_node.clone());
            for edge in &self.config.graph.edges {
                if edge.src != cur_node {
                    continue;
                }
                let weight = self
                    .edge_time_s(&edge.src, &edge.dst, payload_bytes)
                    .unwrap_or(edge.latency_s.max(0.0));
                let cand = cur_dist + weight;
                let prev = *dist.get(&edge.dst).unwrap_or(&f64::INFINITY);
                if cand < prev {
                    dist.insert(edge.dst.clone(), cand);
                }
            }
        }
        dist.get(dst)
            .copied()
            .filter(|v| v.is_finite())
            .unwrap_or(fallback.max(0.0))
            .max(0.0)
    }
}
