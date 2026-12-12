use super::*;

pub(in super::super) fn compilation_config() -> NativeConfig {
    let mut config = config();
    config.runtime.compilation.enabled = true;
    config.runtime.compilation.cache_enabled = true;
    config.runtime.compilation.cache_hit_rate = 0.25;
    config.runtime.compilation.cache_hit_factor = 0.5;
    config
}

pub(in super::super) fn compilation_cache_job(job_id: i64) -> NativeJobSpec {
    let chain = |stage: &str, duration_s: f64, boundary: Option<&str>| {
        let mut metadata = map(&[
            ("compilation_chain_key", json!(1)),
            ("compilation_uncached_duration_s", json!(duration_s)),
        ]);
        if let Some(boundary) = boundary {
            metadata.insert(boundary.to_string(), json!(true));
        }
        if stage == "COMPILATION_IR_TX" {
            metadata.insert("route_src".to_string(), json!("CPU_0"));
            metadata.insert("route_dst".to_string(), json!("DQC_CTRL_0"));
        }
        task!(stage, "CPU_0", duration_s, 0.0, 0, 512, 0, 0, metadata)
    };
    NativeJobSpec {
        job_id,
        arrive_time_s: 0.0,
        workload: "compiled-vqe".to_string(),
        tasks: vec![
            task!("PRE", "CPU_0", 1.0e-3, 0.0, 0, 0, 0, 0, HashMap::new()),
            chain(
                "COMPILATION_ANALYZE",
                4.0e-3,
                Some("compilation_chain_start"),
            ),
            chain("COMPILATION_ROUTE", 6.0e-3, None),
            chain("COMPILATION_IR_TX", 0.0, Some("compilation_chain_end")),
            task!(
                "SEND_DQC",
                "CPU_0",
                0.0,
                0.0,
                0,
                1024,
                0,
                0,
                map(&[
                    ("route_src", json!("CPU_0")),
                    ("route_dst", json!("DQC_CTRL_0"))
                ]),
            ),
            task!(
                "DQC_CTRL_STAGE",
                "DQC_CTRL_0",
                5.0e-6,
                0.0,
                0,
                0,
                0,
                0,
                HashMap::new(),
            ),
            task!("DQC", "DQC_0", 2.0e-3, 0.0, 32, 0, 0, 0, HashMap::new()),
        ],
        meta: HashMap::new(),
        quality_load_shedding: None,
    }
}

pub(in super::super) fn repeated_compilation_cache_job(job_id: i64) -> NativeJobSpec {
    let mut job = compilation_cache_job(job_id);
    let tail = job.tasks.split_off(4);
    let mut second_chain = job.tasks[1..4].to_vec();
    for task in &mut second_chain {
        task.meta
            .insert("compilation_chain_key".to_string(), json!(2));
    }
    job.tasks.push(task!(
        "BETWEEN_COMPILATIONS",
        "CPU_0",
        1.0e-3,
        0.0,
        0,
        0,
        0,
        0,
        HashMap::new(),
    ));
    job.tasks.extend(second_chain);
    job.tasks.extend(tail);
    job
}

pub(in super::super) fn qem_config() -> NativeConfig {
    let mut config = config();
    config.runtime.qem.enabled = true;
    config.runtime.qem.calibrate_once = true;
    config.runtime.qem.calibration_failure_rate = 0.2;
    config.runtime.qem.execution_multiplier = 1.0;
    config.runtime.qem.sample_overhead = 1.0;
    config.runtime.qem.variance_overhead = 1.0;
    config.runtime.qem.measurement_channel_factor = 1.0;
    config.runtime.qem.crosstalk_factor = 1.0;
    config
}

pub(in super::super) fn qem_calibration_job(job_id: i64) -> NativeJobSpec {
    NativeJobSpec {
        job_id,
        arrive_time_s: 0.0,
        workload: "qem-vqe".to_string(),
        tasks: vec![
            task!("PRE", "CPU_0", 1.0e-3, 0.0, 0, 0, 0, 0, HashMap::new()),
            task!(
                "QEM_CALIBRATE",
                "CPU_0",
                4.0e-3,
                0.0,
                0,
                0,
                0,
                0,
                HashMap::new(),
            ),
            task!(
                "QEM_CALIB_TX",
                "CPU_0",
                0.0,
                0.0,
                0,
                512,
                0,
                0,
                map(&[
                    ("route_src", json!("CPU_0")),
                    ("route_dst", json!("DQC_CTRL_0"))
                ]),
            ),
            task!(
                "SEND_DQC",
                "CPU_0",
                0.0,
                0.0,
                0,
                1024,
                0,
                0,
                map(&[
                    ("route_src", json!("CPU_0")),
                    ("route_dst", json!("DQC_CTRL_0"))
                ]),
            ),
            task!(
                "DQC_CTRL_STAGE",
                "DQC_CTRL_0",
                5.0e-6,
                0.0,
                0,
                0,
                0,
                0,
                HashMap::new(),
            ),
            task!("DQC", "DQC_0", 2.0e-3, 0.0, 32, 0, 0, 0, HashMap::new()),
            task!(
                "QEM_APPLY",
                "GPU_0",
                3.0e-3,
                0.0,
                0,
                0,
                0,
                0,
                HashMap::new(),
            ),
            task!("POST", "CPU_0", 1.0e-3, 0.0, 0, 0, 0, 0, HashMap::new()),
        ],
        meta: HashMap::new(),
        quality_load_shedding: None,
    }
}

pub(in super::super) fn repeated_qem_calibration_job(job_id: i64) -> NativeJobSpec {
    let mut job = qem_calibration_job(job_id);
    let tail = job.tasks.split_off(7);
    let second_site = job.tasks[1..7].to_vec();
    job.tasks.push(task!(
        "BETWEEN_QEM_SITES",
        "CPU_0",
        1.0e-3,
        0.0,
        0,
        0,
        0,
        0,
        HashMap::new(),
    ));
    job.tasks.extend(second_site);
    job.tasks.extend(tail);
    job
}
