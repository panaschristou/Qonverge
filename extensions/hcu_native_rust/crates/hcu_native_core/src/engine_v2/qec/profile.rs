use crate::api::{NativeConfig, NativeJobSpec};

use crate::engine_v2::foundation::{DurationTick, EngineV2Error, ResourceId};
use crate::engine_v2::resource::ResourceClass;

use super::super::Probability;
use super::grounding::GroundingContext;
use super::params::{derive_code_stats, NativeQECConfigFallback, QecJobParams};
use super::routing::EdgeTimingCache;
use super::{FaultAction, QecFaultPolicy, WindowPolicy};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct QecBufferBinding {
    pub resource: ResourceId,
    pub capacity_tokens: u64,
}

impl QecBufferBinding {
    pub const fn new(resource: ResourceId, capacity_tokens: u64) -> Self {
        Self {
            resource,
            capacity_tokens,
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct QecBinding {
    pub controller: ResourceId,
    pub controller_name: String,
    pub decoder: ResourceId,
    pub decoder_name: String,
    pub decoder_class: ResourceClass,
    pub syndrome_buffer: Option<QecBufferBinding>,
    pub feedback_buffer: Option<QecBufferBinding>,
}

impl QecBinding {
    pub fn new(
        controller: ResourceId,
        controller_name: impl Into<String>,
        decoder: ResourceId,
        decoder_name: impl Into<String>,
        decoder_class: ResourceClass,
    ) -> Self {
        Self {
            controller,
            controller_name: controller_name.into(),
            decoder,
            decoder_name: decoder_name.into(),
            decoder_class,
            syndrome_buffer: None,
            feedback_buffer: None,
        }
    }

    pub fn with_buffers(mut self, syndrome: QecBufferBinding, feedback: QecBufferBinding) -> Self {
        self.syndrome_buffer = Some(syndrome);
        self.feedback_buffer = Some(feedback);
        self
    }

    fn validate(&self, config: &NativeConfig) -> Result<(), EngineV2Error> {
        for (role, name) in [
            ("controller", self.controller_name.as_str()),
            ("decoder", self.decoder_name.as_str()),
        ] {
            if name.is_empty() || !config.graph.nodes.iter().any(|node| node.id == name) {
                return Err(EngineV2Error::ModelValidation(format!(
                    "QEC {role} resource {name:?} is not declared"
                )));
            }
        }
        let decoder_base = config
            .graph
            .nodes
            .iter()
            .find(|node| node.id == self.decoder_name)
            .map(|node| node.base.as_str())
            .ok_or_else(|| {
                EngineV2Error::ModelValidation(format!(
                    "QEC decoder resource {:?} is not declared",
                    self.decoder_name
                ))
            })?;
        if resource_class_from_base(decoder_base) != self.decoder_class {
            return Err(EngineV2Error::ModelValidation(format!(
                "QEC decoder class {:?} disagrees with resource {} base {decoder_base}",
                self.decoder_class, self.decoder_name
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct QecCodeGeometry {
    pub family: String,
    pub distance: u64,
    pub data_qubits: u64,
    pub checks: u64,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct QecTiming {
    pub readout: DurationTick,
    pub syndrome_transfer: DurationTick,
    pub decode_first: DurationTick,
    pub decode_steady: DurationTick,
    pub feedback_transfer: DurationTick,
    pub apply: DurationTick,
    pub commit: DurationTick,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct QecProfile {
    pub source_ordinal: u64,
    pub rounds: u64,
    pub binding: QecBinding,
    pub timing: QecTiming,
    pub window: WindowPolicy,
    pub parallel_windows: u32,
    pub syndrome_bytes: u64,
    pub feedback_bytes: u64,
    pub fault_policy: QecFaultPolicy,
    pub code: QecCodeGeometry,
}

impl QecProfile {
    pub fn from_native(
        config: &NativeConfig,
        job: &NativeJobSpec,
        binding: QecBinding,
    ) -> Result<Self, EngineV2Error> {
        let fallback = NativeQECConfigFallback::from_native_config(config);
        let protected = DurationTick::from_seconds(
            QecJobParams::from_job(job, &fallback).protected_interval_s,
        )?;
        let source_ordinal = job
            .tasks
            .iter()
            .position(|task| task.stage == "DQC")
            .unwrap_or(0);
        Self::from_native_interval(config, job, binding, protected, source_ordinal)
    }

    pub(crate) fn from_native_interval(
        config: &NativeConfig,
        job: &NativeJobSpec,
        binding: QecBinding,
        protected: DurationTick,
        source_ordinal: usize,
    ) -> Result<Self, EngineV2Error> {
        if !config.runtime.qec.enabled {
            return Err(EngineV2Error::ModelValidation(
                "cannot construct a QEC profile while QEC is disabled".to_string(),
            ));
        }
        binding.validate(config)?;
        let fallback = NativeQECConfigFallback::from_native_config(config);
        let params = QecJobParams::from_job(job, &fallback);
        let rounds = derived_rounds(
            fallback.rounds,
            protected.to_seconds(),
            config.runtime.qec.cycle_s,
        )?;
        let logical_qubits = job
            .meta
            .get("cutting_fragment_qubits")
            .and_then(|value| value.as_i64())
            .or_else(|| {
                job.meta
                    .get("dqc_logical_qubits")
                    .and_then(|value| value.as_i64())
            })
            .or_else(|| {
                job.tasks
                    .iter()
                    .filter(|task| task.stage == "DQC")
                    .map(|task| task.qubits)
                    .max()
            })
            .unwrap_or(1)
            .max(1);
        let (family, distance, data_qubits, checks) = derive_code_stats(logical_qubits, &fallback);
        let syndrome_bytes = u64::try_from(params.syndrome_bytes).map_err(|_| {
            EngineV2Error::ModelValidation("negative QEC syndrome payload".to_string())
        })?;
        let feedback_bytes = u64::try_from(params.feedback_bytes).map_err(|_| {
            EngineV2Error::ModelValidation("negative QEC feedback payload".to_string())
        })?;
        let routes = EdgeTimingCache::new(config);
        let transfer_scale = fallback.transfer_scale.max(0.0);
        let controller_scale = fallback.controller_scale.max(0.0);
        let syndrome_transfer_s = routes.route_time_s(
            config,
            &binding.controller_name,
            &binding.decoder_name,
            params.syndrome_bytes,
            0.0,
        ) * transfer_scale;
        let feedback_transfer_s = routes.route_time_s(
            config,
            &binding.decoder_name,
            &binding.controller_name,
            params.feedback_bytes,
            0.0,
        ) * transfer_scale;
        let window = canonical_window_policy(config, &fallback, distance)?;
        let parallel_windows =
            u32::try_from(config.runtime.qec.parallel_windows.max(1)).map_err(|_| {
                EngineV2Error::ModelValidation("invalid QEC parallel-window count".to_string())
            })?;
        let fault_policy = QecFaultPolicy::new(
            native_probability(
                config.runtime.qec.logical_error_per_round,
                "runtime.qec.logical_error_per_round",
            )?,
            native_probability(
                config.runtime.qec.loss_detection_rate,
                "runtime.qec.loss_detection_rate",
            )?,
            native_probability(
                config.runtime.qec.erasure_conversion_gain,
                "runtime.qec.erasure_conversion_gain",
            )?,
            FaultAction::FailJob,
        )?;
        let grounding = GroundingContext::new(config, job.job_id, source_ordinal);
        let readout = DurationTick::from_seconds(
            config.runtime.qec.ctrl_readout_s.max(0.0) * controller_scale,
        )?;
        let syndrome_transfer = DurationTick::from_seconds(syndrome_transfer_s)?;
        let decode_first = DurationTick::from_seconds(params.decode_first_s)?;
        let decode_steady = DurationTick::from_seconds(params.decode_steady_s)?;
        let feedback_transfer = DurationTick::from_seconds(feedback_transfer_s)?;
        let apply = DurationTick::from_seconds(
            config.runtime.qec.ctrl_apply_s.max(0.0) * controller_scale,
        )?;
        let timing = QecTiming {
            readout: grounding.apply(
                "QEC_READOUT",
                &binding.controller_name,
                readout,
                0,
                &binding.controller_name,
                &binding.controller_name,
            )?,
            syndrome_transfer: grounding.apply(
                "QEC_SYNDROME_TX",
                &binding.decoder_name,
                syndrome_transfer,
                syndrome_bytes,
                &binding.controller_name,
                &binding.decoder_name,
            )?,
            decode_first: grounding.apply(
                "QEC_DECODE",
                &binding.decoder_name,
                decode_first,
                0,
                &binding.decoder_name,
                &binding.decoder_name,
            )?,
            decode_steady: grounding.apply(
                "QEC_DECODE",
                &binding.decoder_name,
                decode_steady,
                0,
                &binding.decoder_name,
                &binding.decoder_name,
            )?,
            feedback_transfer: grounding.apply(
                "QEC_FEEDBACK_TX",
                &binding.decoder_name,
                feedback_transfer,
                feedback_bytes,
                &binding.decoder_name,
                &binding.controller_name,
            )?,
            apply: grounding.apply(
                "QEC_CTRL_APPLY",
                &binding.controller_name,
                apply,
                0,
                &binding.controller_name,
                &binding.controller_name,
            )?,
            commit: DurationTick::ZERO,
        };
        let profile = Self {
            source_ordinal: u64::try_from(source_ordinal)
                .map_err(|_| EngineV2Error::IdentityOverflow("QEC source task ordinal"))?,
            rounds,
            binding,
            timing,
            window,
            parallel_windows,
            syndrome_bytes,
            feedback_bytes,
            fault_policy,
            code: QecCodeGeometry {
                family,
                distance: u64::try_from(distance).map_err(|_| {
                    EngineV2Error::ModelValidation("negative QEC code distance".to_string())
                })?,
                data_qubits: u64::try_from(data_qubits).map_err(|_| {
                    EngineV2Error::ModelValidation("negative QEC data-qubit count".to_string())
                })?,
                checks: u64::try_from(checks).map_err(|_| {
                    EngineV2Error::ModelValidation("negative QEC check count".to_string())
                })?,
            },
        };
        profile.validate()?;
        Ok(profile)
    }

    pub(crate) fn validate(&self) -> Result<(), EngineV2Error> {
        let buffers = [self.binding.syndrome_buffer, self.binding.feedback_buffer]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        if self
            .binding
            .syndrome_buffer
            .is_some_and(|buffer| buffer.capacity_tokens < self.window.size)
        {
            return Err(EngineV2Error::ModelValidation(
                "QEC syndrome buffer capacity must hold one complete decode window".to_string(),
            ));
        }
        if self.rounds == 0
            || self.binding.controller_name.is_empty()
            || self.binding.decoder_name.is_empty()
            || self.code.family.is_empty()
            || self.code.distance == 0
            || self.code.data_qubits == 0
            || self.code.checks == 0
            || self.parallel_windows == 0
            || !matches!(
                self.binding.decoder_class,
                ResourceClass::Cpu
                    | ResourceClass::Gpu
                    | ResourceClass::DqcCtrl
                    | ResourceClass::Other
            )
            || buffers.iter().any(|buffer| buffer.capacity_tokens == 0)
            || buffers.iter().any(|buffer| {
                buffer.resource == self.binding.controller
                    || buffer.resource == self.binding.decoder
            })
            || (buffers.len() == 2 && buffers[0].resource == buffers[1].resource)
        {
            return Err(EngineV2Error::ModelValidation(
                "QEC profile has an empty or zero-valued canonical field".to_string(),
            ));
        }
        self.fault_policy.validate()?;
        self.window.validate_for(self.rounds)?;
        Ok(())
    }
}

fn resource_class_from_base(base: &str) -> ResourceClass {
    match base {
        "CPU" => ResourceClass::Cpu,
        "GPU" => ResourceClass::Gpu,
        "QA" => ResourceClass::Qa,
        "DQC" => ResourceClass::Dqc,
        "QA_CTRL" => ResourceClass::QaCtrl,
        "DQC_CTRL" => ResourceClass::DqcCtrl,
        _ => ResourceClass::Other,
    }
}

fn native_probability(value: f64, field: &str) -> Result<Probability, EngineV2Error> {
    if !value.is_finite() || !(0.0..=1.0).contains(&value) {
        return Err(EngineV2Error::ModelValidation(format!(
            "{field} must be finite and in [0,1]"
        )));
    }
    let units = u64::try_from(DurationTick::from_seconds(value)?.raw())
        .map_err(|_| EngineV2Error::IdentityOverflow("QEC probability units"))?;
    Probability::from_units(units)
}

fn canonical_window_policy(
    config: &NativeConfig,
    fallback: &NativeQECConfigFallback,
    distance: i64,
) -> Result<WindowPolicy, EngineV2Error> {
    let model = fallback.model.trim().to_ascii_lowercase();
    let streaming = fallback
        .decoder
        .trim()
        .eq_ignore_ascii_case("sparse_blossom_streaming");
    let configured_size = if config.runtime.qec.window_rounds > 0 {
        config.runtime.qec.window_rounds
    } else if model == "windowed_qec" || model == "predictive_windowed_qec" || streaming {
        distance.max(1)
    } else {
        1
    };
    let size = u64::try_from(configured_size.max(1))
        .map_err(|_| EngineV2Error::ModelValidation("invalid QEC window size".to_string()))?;
    let overlap = u64::try_from(config.runtime.qec.overlap_rounds.max(0))
        .map_err(|_| EngineV2Error::ModelValidation("invalid QEC window overlap".to_string()))?
        .min(size - 1);
    let commit_delay = u64::try_from(config.runtime.qec.commit_delay_rounds.max(0))
        .map_err(|_| EngineV2Error::ModelValidation("invalid QEC commit delay".to_string()))?;
    WindowPolicy::new(size, size - overlap, commit_delay)
}

fn derived_rounds(
    configured: i64,
    protected_interval_s: f64,
    cycle_s: f64,
) -> Result<u64, EngineV2Error> {
    let rounds = if configured > 0 {
        configured
    } else if cycle_s > 0.0 {
        ((protected_interval_s.max(0.0) / cycle_s).ceil() as i64).max(1)
    } else {
        1
    };
    u64::try_from(rounds.max(1))
        .map_err(|_| EngineV2Error::ModelValidation("invalid QEC round count".to_string()))
}
