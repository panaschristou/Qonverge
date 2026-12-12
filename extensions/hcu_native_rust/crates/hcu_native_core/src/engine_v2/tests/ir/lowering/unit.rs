use super::*;

type RuntimeFloatSetter = fn(&mut NativeRuntimeConfig, f64);

fn append_expected_planning_manifest(bytes: &mut Vec<u8>, manifest: &PlanningManifest) {
    bytes.extend_from_slice(&manifest.schema_version.to_le_bytes());
    bytes.extend_from_slice(&(manifest.source_job_ids.len() as u64).to_le_bytes());
    for job in &manifest.source_job_ids {
        bytes.extend_from_slice(&job.0.to_le_bytes());
    }
    bytes.extend_from_slice(&(manifest.job_facts.len() as u64).to_le_bytes());
    for fact in &manifest.job_facts {
        bytes.extend_from_slice(&fact.job.0.to_le_bytes());
        bytes.extend_from_slice(&fact.num_circuits.to_le_bytes());
        bytes.extend_from_slice(&fact.shots.to_le_bytes());
        bytes.extend_from_slice(&fact.circuit_len_us.0.to_le_bytes());
        bytes.extend_from_slice(&fact.per_circuit_overhead_us.0.to_le_bytes());
        bytes.extend_from_slice(&fact.per_shot_overhead_us.0.to_le_bytes());
        bytes.extend_from_slice(&fact.execution_count.to_le_bytes());
        bytes.extend_from_slice(&fact.predicted_work_s.0.to_le_bytes());
    }
    bytes.extend_from_slice(&(manifest.batches.len() as u64).to_le_bytes());
    for batch in &manifest.batches {
        bytes.extend_from_slice(&(batch.len() as u64).to_le_bytes());
        for job in batch {
            bytes.extend_from_slice(&job.0.to_le_bytes());
        }
    }
    bytes.extend_from_slice(&(manifest.batch_order.len() as u64).to_le_bytes());
    for batch in &manifest.batch_order {
        bytes.extend_from_slice(&batch.to_le_bytes());
    }
    bytes.push(manifest.rule.tag());
    bytes.extend_from_slice(&manifest.caps.max_tasks.to_le_bytes());
    bytes.extend_from_slice(&manifest.caps.max_total_exec.to_le_bytes());
    bytes.extend_from_slice(&manifest.caps.max_batch_pred_time_s.0.to_le_bytes());
    bytes.extend_from_slice(&manifest.subjob_overhead_s.0.to_le_bytes());
    bytes.extend_from_slice(&manifest.rep_delay_us.0.to_le_bytes());
}

fn runtime_with_value(domain: RuntimeFloatDomain, path: &str, value: f64) -> NativeRuntimeConfig {
    let mut runtime = NativeRuntimeConfig::default();
    match domain {
        RuntimeFloatDomain::PositiveWhenEnabled(RuntimeFeature::Compilation) => {
            runtime.compilation.enabled = true;
            runtime.compilation.cache_hit_factor = 1.0;
        }
        RuntimeFloatDomain::AtLeastOneWhenEnabled(RuntimeFeature::Qem) => {
            runtime.qem.enabled = true;
            runtime.qem.execution_multiplier = 1.0;
            runtime.qem.sample_overhead = 1.0;
            runtime.qem.variance_overhead = 1.0;
            runtime.qem.measurement_channel_factor = 1.0;
            runtime.qem.crosstalk_factor = 1.0;
        }
        RuntimeFloatDomain::PositiveWhenEnabled(RuntimeFeature::Qec)
        | RuntimeFloatDomain::OpenUnitWhenEnabled(RuntimeFeature::Qec) => {
            runtime.qec.enabled = true;
            runtime.qec.neural_model_params_m = 1.0;
            runtime.qec.fluid_max_rho = 0.5;
        }
        _ => {}
    }
    if domain == RuntimeFloatDomain::QualityTargetConfidence {
        runtime.quality.mode = "load_shedding".to_string();
    }
    let mut json = serde_json::to_value(runtime).unwrap();
    let mut current = &mut json;
    for component in path.strip_prefix("runtime.").unwrap().split('.') {
        current = current.get_mut(component).unwrap();
    }
    *current = Value::Number(serde_json::Number::from_f64(value).unwrap());
    serde_json::from_value(json).unwrap()
}

fn valid_and_invalid_values(domain: RuntimeFloatDomain) -> (Vec<f64>, Vec<f64>) {
    let smallest_positive = f64::from_bits(1);
    let below_zero = -smallest_positive;
    let below_one = f64::from_bits(1.0_f64.to_bits() - 1);
    let above_one = f64::from_bits(1.0_f64.to_bits() + 1);
    match domain {
        RuntimeFloatDomain::SignedFinite => (vec![-1.0, 0.0, 1.0], Vec::new()),
        RuntimeFloatDomain::Nonnegative => (vec![0.0, smallest_positive, 1.0], vec![below_zero]),
        RuntimeFloatDomain::Positive => (vec![smallest_positive, 1.0], vec![below_zero, 0.0]),
        RuntimeFloatDomain::AtLeastOne => (vec![1.0, above_one], vec![below_zero, 0.0, below_one]),
        RuntimeFloatDomain::ClosedUnit => (vec![0.0, 1.0], vec![below_zero, above_one]),
        RuntimeFloatDomain::RightOpenUnit => (vec![0.0, below_one], vec![below_zero, 1.0]),
        RuntimeFloatDomain::QualityTargetConfidence => {
            (vec![-1.0, 0.0, 1.0, above_one], Vec::new())
        }
        RuntimeFloatDomain::PositiveWhenEnabled(_) => {
            (vec![smallest_positive, 1.0], vec![below_zero, 0.0])
        }
        RuntimeFloatDomain::AtLeastOneWhenEnabled(_) => {
            (vec![1.0, above_one], vec![below_zero, 0.0, below_one])
        }
        RuntimeFloatDomain::OpenUnitWhenEnabled(_) => (
            vec![smallest_positive, below_one],
            vec![below_zero, 0.0, 1.0, above_one],
        ),
    }
}

#[test]
fn every_runtime_float_obeys_its_declared_endpoint_and_adjacent_invalid_domain() {
    for spec in RUNTIME_FLOAT_SPECS {
        let (valid, invalid) = valid_and_invalid_values(spec.domain);
        for value in valid {
            let runtime = runtime_with_value(spec.domain, spec.path, value);
            assert!(
                validate_runtime(&runtime).is_ok(),
                "{} rejected valid value {value}",
                spec.path
            );
        }
        for value in invalid {
            let runtime = runtime_with_value(spec.domain, spec.path, value);
            assert!(
                matches!(validate_runtime(&runtime), Err(EngineV2Error::ModelValidation(message)) if message.contains(spec.path)),
                "{} accepted invalid value {value}",
                spec.path
            );
        }
    }
}

#[test]
fn every_signed_runtime_exponent_rejects_nonfinite_values() {
    let setters: [(&str, RuntimeFloatSetter); 4] = [
        ("runtime.qec.calibrated_decode_distance_exp", |r, v| {
            r.qec.calibrated_decode_distance_exp = v
        }),
        ("runtime.qec.calibrated_decode_rounds_exp", |r, v| {
            r.qec.calibrated_decode_rounds_exp = v
        }),
        ("runtime.qec.calibrated_decode_batch_exp", |r, v| {
            r.qec.calibrated_decode_batch_exp = v
        }),
        (
            "runtime.qec.calibrated_decode_physical_error_exp",
            |r, v| r.qec.calibrated_decode_physical_error_exp = v,
        ),
    ];
    for (path, set) in setters {
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut runtime = NativeRuntimeConfig::default();
            set(&mut runtime, value);
            assert!(
                matches!(validate_runtime(&runtime), Err(EngineV2Error::ModelValidation(message)) if message.contains(path))
            );
        }
    }
}

#[test]
fn gb_to_bytes_rejects_two_to_the_64_boundary_and_accepts_the_adjacent_lower_float() {
    let boundary = 2.0_f64.powi(64);
    let below = f64::from_bits(boundary.to_bits() - 1);
    let above = f64::from_bits(boundary.to_bits() + 1);

    assert_eq!(
        gb_to_bytes(below / BYTES_PER_GB, "memory").unwrap(),
        below as u64
    );
    assert_eq!(below as u128, u128::from(u64::MAX) - 2_047);
    assert!(gb_to_bytes(boundary / BYTES_PER_GB, "memory").is_err());
    assert!(gb_to_bytes(above / BYTES_PER_GB, "memory").is_err());
}

#[test]
fn planning_authority_sink_encoding_matches_full_legacy_schema() {
    let scalar = SourceF64::nonnegative(1.5, "test scalar").unwrap();
    let mut scalar_legacy = Vec::new();
    scalar.append_signature(&mut scalar_legacy);
    let mut scalar_encoded = Vec::new();
    scalar.encode_signature(&mut scalar_encoded).unwrap();
    assert_eq!(scalar_encoded, scalar.0.to_le_bytes());
    assert_eq!(scalar_encoded, scalar_legacy);

    let first_job = JobId(-3);
    let second_job = JobId(5);
    let manifest = PlanningManifest {
        schema_version: 1,
        source_job_ids: vec![first_job, second_job],
        job_facts: vec![PlanningJobFact {
            job: first_job,
            num_circuits: 7,
            shots: 11,
            circuit_len_us: SourceF64::nonnegative(13.0, "circuit length").unwrap(),
            per_circuit_overhead_us: SourceF64::nonnegative(17.0, "per-circuit overhead").unwrap(),
            per_shot_overhead_us: SourceF64::nonnegative(19.0, "per-shot overhead").unwrap(),
            execution_count: 23,
            predicted_work_s: SourceF64::nonnegative(29.0, "predicted work").unwrap(),
        }],
        batches: vec![vec![first_job], vec![second_job]],
        batch_order: vec![1, 0],
        ranks: BTreeMap::from([(second_job, 0), (first_job, 1)]),
        rule: PlanningRule::Lpt,
        caps: PlanningCaps {
            max_tasks: 31,
            max_total_exec: 37,
            max_batch_pred_time_s: SourceF64::positive(41.0, "batch time").unwrap(),
        },
        subjob_overhead_s: SourceF64::nonnegative(43.0, "subjob overhead").unwrap(),
        rep_delay_us: SourceF64::nonnegative(47.0, "repetition delay").unwrap(),
    };
    let authority = PlanningAuthority::ManifestV1(Arc::new(manifest));

    let mut legacy = Vec::new();
    authority.append_signature(&mut legacy);
    let mut encoded = Vec::new();
    authority.encode_signature(&mut encoded).unwrap();

    let mut expected = b"PLN1".to_vec();
    expected.push(1);
    let PlanningAuthority::ManifestV1(manifest) = &authority else {
        unreachable!();
    };
    append_expected_planning_manifest(&mut expected, manifest);
    assert_eq!(encoded, expected);
    assert_eq!(encoded, legacy);

    let mut disabled = Vec::new();
    PlanningAuthority::Disabled
        .encode_signature(&mut disabled)
        .unwrap();
    assert_eq!(disabled, b"PLN1\0");
}

#[test]
fn signature_lengths_use_checked_fixed_width_conversion() {
    let mut bytes = Vec::new();
    try_append_usize(&mut bytes, usize::MAX).unwrap();
    assert_eq!(bytes, u64::try_from(usize::MAX).unwrap().to_le_bytes());
}
