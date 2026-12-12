use super::fixtures::*;
use super::*;

#[test]
fn fixed_seed_generated_lowered_programs_match_the_scalar_oracle_end_to_end() {
    let mut seed = 0x5eed_16de_c0de_f00d_u64;
    let mut coverage = BTreeSet::new();

    for round in 0_i64..2 {
        for (mode_index, mode) in [
            "monolithic_exclusive",
            "monolithic_cohort",
            "monolithic_multiprogramming",
            "partitioned_exclusive",
        ]
        .into_iter()
        .enumerate()
        {
            let case_seed = generated_case_seed(&mut seed);
            let mut source = protected_mode_config(mode);
            source.sim.seed = case_seed;
            if mode == "partitioned_exclusive" {
                source.sim.dqc_partition_count = 2;
                source.sim.dqc_partition_qubits = 63;
            }
            let first_id = 100 + round * 100 + i64::try_from(mode_index).unwrap() * 10;
            let arrival = ((case_seed % 5) + 1) as f64 * 1.0e-6;
            let mut jobs = vec![
                four_stage_job(first_id, 0.0),
                four_stage_job(first_id + 1, arrival),
                four_stage_job(first_id + 2, arrival),
            ];
            for (offset, job) in jobs.iter_mut().enumerate() {
                let rounds = 11 + ((case_seed >> (offset * 5)) % 17);
                job.tasks[2]
                    .meta
                    .insert("qec_rounds".to_string(), json!(rounds));
            }
            assert_generated_lowered_case(
                &format!("generated-qec-{mode}-round-{round}"),
                &source,
                jobs,
            );
        }
        coverage.extend(["arrivals", "capacities", "multi_lane", "ownership", "qec"]);

        let case_seed = generated_case_seed(&mut seed);
        let mut source = compilation_config();
        source.sim.seed = case_seed;
        source.runtime.compilation.cache_hit_rate = if case_seed & 1 == 0 { 0.25 } else { 0.75 };
        let mut first = repeated_compilation_cache_job(400 + round * 10);
        let mut second = repeated_compilation_cache_job(401 + round * 10);
        second.arrive_time_s = ((case_seed % 7) + 1) as f64 * 1.0e-6;
        first
            .meta
            .insert("generated_seed".to_string(), json!(case_seed));
        assert_generated_lowered_case(
            &format!("generated-compilation-round-{round}"),
            &source,
            vec![first, second],
        );
        coverage.extend(["branches", "random_draws", "routes"]);

        let case_seed = generated_case_seed(&mut seed);
        let mut source = qem_config();
        source.sim.seed = case_seed;
        source.runtime.qem.calibrate_once = false;
        source.runtime.qem.calibration_failure_rate = if case_seed & 1 == 0 { 0.2 } else { 0.4 };
        let first = repeated_qem_calibration_job(500 + round * 10);
        let mut second = repeated_qem_calibration_job(501 + round * 10);
        second.arrive_time_s = ((case_seed % 11) + 1) as f64 * 1.0e-6;
        assert_generated_lowered_case(
            &format!("generated-qem-round-{round}"),
            &source,
            vec![first, second],
        );
        coverage.insert("qem");

        for (kind, mut source) in [
            ("fragmented", fragmented_cutting_config()),
            ("spawn", spawn_child_jobs_cutting_config()),
        ] {
            let case_seed = generated_case_seed(&mut seed);
            source.sim.seed = case_seed;
            let mut normalized =
                lower_raw_jobs(&source, vec![raw_cutting_job(600 + round * 10)]).unwrap();
            normalized[0]
                .tasks
                .iter_mut()
                .find(|task| task.stage == "DQC")
                .unwrap()
                .duration_s = (10 + (case_seed % 7)) as f64 * 1.0e-12;
            assert_generated_lowered_case(
                &format!("generated-cutting-{kind}-round-{round}"),
                &source,
                normalized,
            );
        }
        coverage.extend(["cutting", "loops", "spawns"]);

        let case_seed = generated_case_seed(&mut seed);
        let mut source = quality_qem_config();
        source.sim.seed = case_seed;
        source.runtime.qem.calibration_failure_rate = if case_seed & 1 == 0 { 0.2 } else { 0.35 };
        assert_generated_lowered_case(
            &format!("generated-quality-qem-round-{round}"),
            &source,
            vec![quality_with_qem_job(700 + round)],
        );
        coverage.insert("quality");

        let case_seed = generated_case_seed(&mut seed);
        let mut source = planning_config();
        source.sim.seed = case_seed;
        assert_generated_lowered_case(
            &format!("generated-planning-round-{round}"),
            &source,
            vec![
                planning_job(1, 0.0, 2, 1, 150_000.0),
                planning_job(2, 0.0, 1, 1, 100_000.0),
                planning_job(3, 0.0, 3, 1, 70_000.0),
            ],
        );
        coverage.insert("planning");
    }

    coverage.extend(["replay", "reversal", "summaries"]);
    assert_eq!(
        coverage,
        BTreeSet::from([
            "arrivals",
            "branches",
            "capacities",
            "cutting",
            "loops",
            "multi_lane",
            "ownership",
            "planning",
            "qec",
            "qem",
            "quality",
            "random_draws",
            "replay",
            "reversal",
            "routes",
            "spawns",
            "summaries",
        ])
    );
}
