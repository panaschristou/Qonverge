"""QEC models exposed through the historical subroutine API.

The package is the stable facade. Focused modules own configuration, code and
decoder profiles, calibrations, aggregate timing, protocol state, payloads, and
validation so those concerns can evolve independently.
"""

from __future__ import annotations

from .calibration import (
    QECAllocationProfile,
    QECCalibrationKey,
    QECDecoderRuntimeEstimate,
    QECPowerLawCalibration,
    qec_allocation_profile,
    qec_calibrated_decode_estimate,
    qec_calibrated_model,
)
from .codes import QECCodeStats, normalize_code_family, qec_code_stats
from .config import QECConfig, QEC_DRAIN_STAGES, QEC_STAGES
from .fluid import (
    qec_stage_queue_completion_s,
    qec_stage_queue_decode_endpoint_coupling,
    qec_stage_queue_downstream_backpressure_weight,
    qec_stage_queue_effective_duration_s,
    qec_stage_queue_heavy_shared_tail_s,
    qec_stage_queue_light_shared_resource_slack,
    qec_stage_queue_light_single_shared_tail_s,
    qec_stage_queue_retention_s,
    qec_stage_queue_stage_capacities,
)
from .models import (
    normalize_qec_compute_mode,
    normalize_qec_model,
    qec_stage_queue_retention_variant,
    qec_uses_auto_stage_queue_fluid,
    qec_uses_chunked_stage_queue_fluid,
    qec_uses_dynamic_fluid,
    qec_uses_fluid,
    qec_uses_full_stage,
    qec_uses_shared_resource_slack_fluid,
    qec_uses_stage_queue_fluid,
)
from .payloads import qec_feedback_bytes, qec_syndrome_bytes
from .profiles import QECDecoderProfile, decoder_profile, normalize_decoder
from .protocol import (
    ensure_qec_state,
    handle_after_apply,
    handle_after_dqc,
    normalize_qec_interval_scope,
    qec_next_stage,
    qec_protected_interval_s,
)
from .runtime import qec_decode_time_s
from .validation import validate_qec_config

__all__ = [
    "QECAllocationProfile",
    "QECCalibrationKey",
    "QECCodeStats",
    "QECConfig",
    "QECDecoderProfile",
    "QECDecoderRuntimeEstimate",
    "QECPowerLawCalibration",
    "QEC_DRAIN_STAGES",
    "QEC_STAGES",
    "decoder_profile",
    "ensure_qec_state",
    "handle_after_apply",
    "handle_after_dqc",
    "normalize_code_family",
    "normalize_decoder",
    "normalize_qec_compute_mode",
    "normalize_qec_model",
    "qec_allocation_profile",
    "qec_calibrated_decode_estimate",
    "qec_calibrated_model",
    "qec_code_stats",
    "qec_stage_queue_decode_endpoint_coupling",
    "qec_stage_queue_completion_s",
    "qec_stage_queue_downstream_backpressure_weight",
    "qec_stage_queue_effective_duration_s",
    "qec_stage_queue_heavy_shared_tail_s",
    "qec_stage_queue_light_single_shared_tail_s",
    "qec_stage_queue_light_shared_resource_slack",
    "qec_stage_queue_retention_s",
    "qec_stage_queue_retention_variant",
    "qec_stage_queue_stage_capacities",
    "qec_uses_auto_stage_queue_fluid",
    "qec_uses_chunked_stage_queue_fluid",
    "qec_uses_dynamic_fluid",
    "qec_uses_fluid",
    "qec_uses_full_stage",
    "qec_uses_shared_resource_slack_fluid",
    "qec_uses_stage_queue_fluid",
    "qec_decode_time_s",
    "qec_feedback_bytes",
    "qec_next_stage",
    "qec_syndrome_bytes",
    "validate_qec_config",
]
