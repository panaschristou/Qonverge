use serde_json::Value;

use crate::api::NativeConfig;

use super::super::{DurationTick, EngineV2Error};

pub(crate) struct GroundingContext<'a> {
    grounding: Option<&'a Value>,
    seed: i64,
    job_id: i64,
    segment_key: String,
}

impl<'a> GroundingContext<'a> {
    pub(crate) fn new(config: &'a NativeConfig, job_id: i64, source_ordinal: usize) -> Self {
        let grounding = config.metadata.get("grounding").filter(|value| {
            value
                .get("enabled")
                .and_then(Value::as_bool)
                .unwrap_or(false)
        });
        let seed = grounding
            .and_then(|value| value.get("seed"))
            .and_then(Value::as_i64)
            .unwrap_or(config.sim.seed as i64);
        Self {
            grounding,
            seed,
            job_id,
            segment_key: format!("{job_id}:{source_ordinal}:0"),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn apply(
        &self,
        stage: &str,
        resource: &str,
        base: DurationTick,
        payload_bytes: u64,
        source: &str,
        destination: &str,
    ) -> Result<DurationTick, EngineV2Error> {
        let Some(grounding) = self.grounding else {
            return Ok(base);
        };
        let base_seconds = base.to_seconds();
        let mut duration = base_seconds;
        let parts = vec![
            format!("job={}", self.job_id),
            format!("segment={}", self.segment_key),
            format!("stage={stage}"),
            format!("resource={resource}"),
            format!("src={source}"),
            format!("dst={destination}"),
            format!("payload={payload_bytes}"),
        ];

        let link_profile = profile_id_for_stage(grounding, "link_profile_by_stage", stage)
            .or_else(|| default_link_profile_id(stage, source, destination));
        if let Some(profile) =
            link_profile.and_then(|profile_id| profile(grounding, "link_profiles", profile_id))
        {
            let jitter_fraction = profile_f64(profile, "jitter_fraction", 0.0).max(0.0);
            duration += base_seconds * jitter_fraction * self.uniform(&parts, "link_normal");

            let tail_probability = profile_f64(profile, "tail_probability", 0.0).clamp(0.0, 1.0);
            if self.uniform(&parts, "link_tail_event") < tail_probability {
                let exponential_uniform = self.uniform(&parts, "link_tail_size").min(1.0 - 1.0e-15);
                let tail_cap = profile_f64(profile, "tail_cap", 8.0).max(0.0);
                let tail_multiplier = profile_f64(profile, "tail_multiplier", 1.0).max(0.0);
                duration += base_seconds
                    * tail_multiplier
                    * (-(1.0 - exponential_uniform).ln()).min(tail_cap);
            }

            let retry_probability = profile_f64(profile, "retry_probability", 0.0).clamp(0.0, 1.0);
            if self.uniform(&parts, "link_retry") < retry_probability {
                duration += profile_f64(profile, "retry_delay_base_s", 0.0).max(0.0);
            }
            for field in [
                "registration_overhead_s",
                "callback_marshal_s",
                "callback_unmarshal_s",
            ] {
                duration += profile_f64(profile, field, 0.0).max(0.0);
            }
        }

        let machine_profile = profile_id_for_stage(grounding, "machine_profile_by_stage", stage)
            .or_else(|| {
                profile_id_for_resource(grounding, "machine_profile_by_resource", resource)
            });
        if let Some(profile) = machine_profile
            .and_then(|profile_id| profile(grounding, "machine_profiles", profile_id))
        {
            let model = profile_str(profile, "model_kind", "piecewise_slowdown_interval");
            let mut multiplier = 1.0;
            let mut additive = profile_f64(profile, "additive_delay_s", 0.0).max(0.0);
            if model == "fixed_multiplier" {
                multiplier = profile_f64(profile, "duration_multiplier", 1.0).max(0.0);
            } else if model == "metadata_only" {
                additive = 0.0;
            } else {
                let probability = profile_f64(profile, "slowdown_probability", 0.0).clamp(0.0, 1.0);
                if self.uniform(&parts, "machine_active") < probability {
                    let strength = profile_f64(profile, "slowdown_strength", 0.0).max(0.0);
                    multiplier = 1.0 + strength * self.uniform(&parts, "machine_strength");
                } else {
                    additive = 0.0;
                }
            }
            duration = duration * multiplier + additive;
        }

        let fault_profile = profile_id_for_stage(grounding, "fault_profile_by_stage", stage)
            .or_else(|| profile_id_for_resource(grounding, "fault_profile_by_resource", resource));
        if let Some((profile_id, profile)) = fault_profile.and_then(|profile_id| {
            profile(grounding, "fault_profiles", profile_id).map(|profile| (profile_id, profile))
        }) {
            let probability = if profile.get("hazard_probability").is_some() {
                profile_f64(profile, "hazard_probability", 0.0).clamp(0.0, 1.0)
            } else {
                let hourly_rate =
                    profile_f64(profile, "hazard_rate_per_resource_hour", 0.0).max(0.0);
                1.0 - (-(hourly_rate / 3600.0) * duration.max(1.0e-12)).exp()
            };
            if self.uniform(&parts, &format!("fault:{profile_id}")) < probability
                && profile_str(profile, "default_action", "annotate") == "retry"
            {
                duration += profile_f64(profile, "fault_delay_s", 0.0).max(0.0);
            }
        }

        DurationTick::from_seconds(duration.max(0.0))
    }

    fn uniform(&self, parts: &[String], salt: &str) -> f64 {
        let mut hash = 0xcbf29ce484222325_u64;
        update_hash(&mut hash, format!("seed={}", self.seed).as_bytes());
        update_hash(&mut hash, b"|");
        for part in parts {
            update_hash(&mut hash, part.as_bytes());
            update_hash(&mut hash, b"|");
        }
        update_hash(&mut hash, format!("salt={salt}").as_bytes());
        hash as f64 / (u64::MAX as f64 + 1.0)
    }
}

fn update_hash(hash: &mut u64, bytes: &[u8]) {
    for byte in bytes {
        *hash ^= u64::from(*byte);
        *hash = hash.wrapping_mul(0x100000001b3);
    }
}

fn profile_id_for_stage<'a>(grounding: &'a Value, map_name: &str, stage: &str) -> Option<&'a str> {
    grounding.get(map_name)?.get(stage)?.as_str()
}

fn profile_id_for_resource<'a>(
    grounding: &'a Value,
    map_name: &str,
    resource: &str,
) -> Option<&'a str> {
    grounding.get(map_name)?.get(resource)?.as_str()
}

fn profile<'a>(grounding: &'a Value, profiles_name: &str, profile_id: &str) -> Option<&'a Value> {
    grounding.get(profiles_name)?.get(profile_id)
}

fn profile_f64(profile: &Value, key: &str, default: f64) -> f64 {
    profile
        .get(key)
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite())
        .unwrap_or(default)
}

fn profile_str<'a>(profile: &'a Value, key: &str, default: &'a str) -> &'a str {
    profile.get(key).and_then(Value::as_str).unwrap_or(default)
}

fn default_link_profile_id(stage: &str, source: &str, destination: &str) -> Option<&'static str> {
    let source = source.to_ascii_uppercase();
    let destination = destination.to_ascii_uppercase();
    if destination.contains("GPU") && !source.contains("GPU") {
        Some("gpu_pcie_h2d_literature_prior_v1")
    } else if source.contains("GPU") && !destination.contains("GPU") {
        Some("gpu_pcie_d2h_literature_prior_v1")
    } else if source.contains("GPU") && destination.contains("GPU") {
        Some("gpu_nvlink_p2p_literature_prior_v1")
    } else if matches!(stage, "SEND_QA" | "RECV_QA" | "SEND_DQC" | "RECV_DQC") {
        Some("nvqlink_callback_literature_prior_v1")
    } else {
        None
    }
}
