use super::*;

#[test]
fn policy_state_round_trips_with_kind_params_and_version() {
    let mut policy = PolicyState {
        kind: PolicyKind::Gmp,
        params: BTreeMap::new(),
        version: 4,
    };
    policy
        .params
        .insert("aging_weight".to_string(), Value::from(2));

    let encoded = serde_json::to_vec(&policy).unwrap();
    assert_eq!(
        serde_json::from_slice::<PolicyState>(&encoded).unwrap(),
        policy
    );
}

#[test]
fn policy_signature_is_explicit_binary_not_json_or_debug_text() {
    let mut policy = PolicyState {
        kind: PolicyKind::Gmp,
        params: BTreeMap::new(),
        version: 4,
    };
    policy
        .params
        .insert("mode".to_string(), Value::String("fast".to_string()));
    let mut expected = b"POL1".to_vec();
    expected.push(4);
    expected.extend_from_slice(&4_u64.to_le_bytes());
    expected.extend_from_slice(&1_u64.to_le_bytes());
    expected.extend_from_slice(&4_u64.to_le_bytes());
    expected.extend_from_slice(b"mode");
    expected.push(5);
    expected.extend_from_slice(&4_u64.to_le_bytes());
    expected.extend_from_slice(b"fast");

    assert_eq!(policy.normalized_signature(), expected);
}

#[test]
fn policy_signature_streams_the_exact_len_prefixed_canonical_encoding() {
    let policy = PolicyState {
        kind: PolicyKind::Unknown,
        params: BTreeMap::from([
            (
                "array".to_string(),
                serde_json::json!([
                    null,
                    true,
                    false,
                    -7,
                    u64::MAX,
                    1.5,
                    "text",
                    {"z": 2, "a": [0, null]}
                ]),
            ),
            (
                "object".to_string(),
                serde_json::json!({"later": "value", "earlier": false}),
            ),
        ]),
        version: 0x0102_0304_0506_0708,
    };
    let materialized = policy.normalized_signature();
    let mut streamed = Vec::new();

    policy
        .append_len_prefixed_normalized_signature(&mut streamed, "test policy signature length")
        .unwrap();

    let mut expected = Vec::with_capacity(std::mem::size_of::<u64>() + materialized.len());
    expected.extend_from_slice(&(materialized.len() as u64).to_le_bytes());
    expected.extend_from_slice(&materialized);
    assert_eq!(streamed, expected);
}

#[test]
fn population_context_preserves_every_admission_epoch_field() {
    let policy = PolicyState::default();
    let population = PolicyPopulation {
        qa_backlog: 3,
        dqc_backlog: 5,
        dqc_control_stage_count: 2,
        oldest_wait: DurationTick::new(17).unwrap(),
    };

    let context = policy.context_with_population(Tick::new(23).unwrap(), population);

    assert_eq!(context.now, Tick::new(23).unwrap());
    assert_eq!(context.population(), population);
}

#[test]
fn hoba_and_gmp_rank_regimes_change_only_at_backlog_thresholds() {
    for kind in [PolicyKind::Hoba, PolicyKind::Gmp] {
        let policy = PolicyState {
            kind,
            params: BTreeMap::from([
                ("qa_min_backlog".to_string(), Value::from(3)),
                ("dqc_min_backlog".to_string(), Value::from(5)),
            ]),
            version: 1,
        };
        let regime = |qa_backlog, dqc_backlog| {
            policy
                .context_with_population(
                    Tick::ZERO,
                    PolicyPopulation {
                        qa_backlog,
                        dqc_backlog,
                        ..PolicyPopulation::default()
                    },
                )
                .rank_regime()
        };

        assert_eq!(regime(0, 0), regime(2, 4), "{kind:?}");
        assert_ne!(regime(2, 4), regime(3, 4), "{kind:?} QA threshold");
        assert_ne!(regime(3, 4), regime(3, 5), "{kind:?} DQC threshold");
        assert_eq!(regime(3, 5), regime(u64::MAX, u64::MAX), "{kind:?}");
    }
}

#[test]
fn max_pressure_gate_population_does_not_change_its_rank_regime() {
    let policy = PolicyState {
        kind: PolicyKind::MaxPressure,
        params: BTreeMap::from([
            ("gate_dqc_ctrl".to_string(), Value::Bool(true)),
            ("gate_min_tasks".to_string(), Value::from(4)),
            ("gate_max_wait_s".to_string(), Value::from(100)),
        ]),
        version: 1,
    };
    let regime = |count, oldest_wait| {
        policy
            .context_with_population(
                Tick::new(100).unwrap(),
                PolicyPopulation {
                    dqc_control_stage_count: count,
                    oldest_wait: DurationTick::new(oldest_wait).unwrap(),
                    ..PolicyPopulation::default()
                },
            )
            .rank_regime()
    };

    assert_eq!(regime(0, 0), regime(1, 0));
    assert_eq!(regime(1, 0), regime(4, 100));
}

#[test]
fn fixed_parameter_quantization_is_exact_and_saturating() {
    assert_eq!(parse_fixed_decimal("0.000000000001"), Some(1));
    assert_eq!(parse_fixed_decimal("0.0000000000005"), Some(1));
    assert_eq!(parse_fixed_decimal("-0.0000000000005"), Some(-1));
    assert_eq!(parse_fixed_decimal("2.5e0"), Some(2_500_000_000_000));
    assert_eq!(parse_fixed_decimal("1e-9223372036854775807"), Some(0));
    assert_eq!(parse_fixed_decimal("1e300"), Some(i128::MAX));
    assert_eq!(parse_fixed_decimal("-1e300"), Some(i128::MIN));
}

#[test]
fn fixed_division_matches_exact_signed_rounding_and_saturation_table() {
    let s = SCORE_SCALE;
    for (numerator, denominator, expected) in [
        (s, s, s),
        (-s, s, -s),
        (s, -s, -s),
        (-s, -s, s),
        (1, 2 * s, 1),
        (-1, 2 * s, -1),
        (1, -2 * s, -1),
        (-1, -2 * s, 1),
        (s, 3 * s, 333_333_333_333),
        (2 * s, 3 * s, 666_666_666_667),
        (i128::MAX, s, i128::MAX),
        (i128::MIN, s, i128::MIN),
        (i128::MAX, i128::MAX, s),
        (i128::MIN, i128::MIN, s),
        (i128::MIN, i128::MAX, -s),
        (i128::MAX, i128::MIN, -s),
        (i128::MAX, 1, i128::MAX),
        (i128::MIN, 1, i128::MIN),
        (s, 0, i128::MAX),
        (-s, 0, i128::MIN),
        (0, 0, 0),
    ] {
        assert_eq!(
            fixed_div(numerator, denominator),
            expected,
            "fixed_div({numerator}, {denominator})"
        );
    }

    let near_mul_limit = (u128::MAX / SCORE_SCALE as u128) as i128;
    assert_eq!(fixed_div(near_mul_limit, i128::MAX), 2);
}

#[test]
fn fixed_multiplication_matches_exact_signed_rounding_and_endpoint_table() {
    let s = SCORE_SCALE;
    for (left, right, expected) in [
        (2 * s, 3 * s, 6 * s),
        (-2 * s, 3 * s, -6 * s),
        (2 * s, -3 * s, -6 * s),
        (-2 * s, -3 * s, 6 * s),
        (1, s / 2, 1),
        (-1, s / 2, -1),
        (i128::MAX, s, i128::MAX),
        (i128::MIN, s, i128::MIN),
        (i128::MAX, -s, -i128::MAX),
        (i128::MIN, -s, i128::MAX),
        (i128::MAX, 2 * s, i128::MAX),
        (i128::MIN, 2 * s, i128::MIN),
    ] {
        assert_eq!(
            fixed_mul(left, right),
            expected,
            "fixed_mul({left}, {right})"
        );
    }
}

#[test]
fn fixed_u64_multiplication_matches_exact_and_saturating_table() {
    let max = u64::MAX;
    for (value, multiplier, expected) in [
        (0, max, 0),
        (1, max, i128::from(max)),
        (-1, max, -i128::from(max)),
        (SCORE_SCALE, max, SCORE_SCALE * i128::from(max)),
        (i128::MAX, max, i128::MAX),
        (i128::MIN, max, i128::MIN),
    ] {
        assert_eq!(
            fixed_mul_u64(value, multiplier),
            expected,
            "fixed_mul_u64({value}, {multiplier})"
        );
    }
}
