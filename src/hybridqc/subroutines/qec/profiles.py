"""Decoder profiles and canonical decoder-name handling."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict

from hybridqc.workloads.spec import Device


@dataclass(frozen=True)
class QECDecoderProfile:
    decode_factor: float
    fixed_overhead_s: float
    default_decode_device: Device
    size_exponent_surface: float
    size_exponent_qldpc: float
    distance_exponent_surface: float
    distance_exponent_qldpc: float
    bp_iter_ref: int = 20
    bp_iter_alpha: float = 0.0
    neural_param_ref_m: float = 5.0
    neural_param_exponent: float = 0.0
    neural: bool = False
    streaming: bool = False
    window_parallel_alpha: float = 0.0
    postprocess_alpha: float = 0.0


_DECODER_PROFILES: Dict[str, QECDecoderProfile] = {
    # Relative factors track literature trends:
    # - union-find ~ near-linear and faster than MWPM on surface-code graphs
    # - MWPM strongest baseline accuracy, usually higher runtime
    # - BP/OSD higher iterative overhead for many qLDPC instances
    # - neural decoders can pay model-load/inference overheads
    "mwpm": QECDecoderProfile(
        decode_factor=1.00,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.50,
        size_exponent_qldpc=1.70,
        distance_exponent_surface=1.0,
        distance_exponent_qldpc=0.9,
    ),
    "union_find": QECDecoderProfile(
        decode_factor=0.60,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.05,
        size_exponent_qldpc=1.20,
        distance_exponent_surface=0.8,
        distance_exponent_qldpc=0.8,
    ),
    "belief_propagation": QECDecoderProfile(
        decode_factor=1.30,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.10,
        size_exponent_qldpc=1.05,
        distance_exponent_surface=0.7,
        distance_exponent_qldpc=0.7,
        bp_iter_ref=20,
        bp_iter_alpha=0.03,
    ),
    "bp_osd": QECDecoderProfile(
        decode_factor=1.45,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.15,
        size_exponent_qldpc=1.10,
        distance_exponent_surface=0.75,
        distance_exponent_qldpc=0.75,
        bp_iter_ref=20,
        bp_iter_alpha=0.03,
        postprocess_alpha=0.18,
    ),
    "bp_lsd": QECDecoderProfile(
        decode_factor=0.95,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.05,
        size_exponent_qldpc=0.95,
        distance_exponent_surface=0.6,
        distance_exponent_qldpc=0.5,
        bp_iter_ref=20,
        bp_iter_alpha=0.025,
        postprocess_alpha=0.10,
    ),
    "belief_find": QECDecoderProfile(
        decode_factor=0.90,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.05,
        size_exponent_qldpc=0.98,
        distance_exponent_surface=0.65,
        distance_exponent_qldpc=0.55,
        bp_iter_ref=20,
        bp_iter_alpha=0.022,
        postprocess_alpha=0.08,
    ),
    "bp_otf": QECDecoderProfile(
        decode_factor=0.85,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.00,
        size_exponent_qldpc=0.90,
        distance_exponent_surface=0.5,
        distance_exponent_qldpc=0.45,
        bp_iter_ref=20,
        bp_iter_alpha=0.020,
        postprocess_alpha=0.06,
    ),
    "bp_sf": QECDecoderProfile(
        decode_factor=0.75,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.00,
        size_exponent_qldpc=0.85,
        distance_exponent_surface=0.5,
        distance_exponent_qldpc=0.40,
        bp_iter_ref=20,
        bp_iter_alpha=0.018,
        postprocess_alpha=0.04,
    ),
    "sparse_blossom_streaming": QECDecoderProfile(
        decode_factor=0.55,
        fixed_overhead_s=1e-6,
        default_decode_device="CPU",
        size_exponent_surface=1.05,
        size_exponent_qldpc=1.35,
        distance_exponent_surface=0.65,
        distance_exponent_qldpc=0.75,
        streaming=True,
        window_parallel_alpha=0.65,
    ),
    "neural_rnn": QECDecoderProfile(
        decode_factor=6.00,
        fixed_overhead_s=10e-6,
        default_decode_device="GPU",
        size_exponent_surface=1.00,
        size_exponent_qldpc=1.10,
        distance_exponent_surface=0.7,
        distance_exponent_qldpc=0.7,
        neural_param_ref_m=5.0,
        neural_param_exponent=0.20,
        neural=True,
    ),
    "neural_gnn": QECDecoderProfile(
        decode_factor=8.00,
        fixed_overhead_s=12e-6,
        default_decode_device="GPU",
        size_exponent_surface=1.10,
        size_exponent_qldpc=1.15,
        distance_exponent_surface=0.8,
        distance_exponent_qldpc=0.8,
        neural_param_ref_m=5.0,
        neural_param_exponent=0.25,
        neural=True,
    ),
    "neural_ising": QECDecoderProfile(
        decode_factor=7.00,
        fixed_overhead_s=12e-6,
        default_decode_device="GPU",
        size_exponent_surface=1.00,
        size_exponent_qldpc=1.10,
        distance_exponent_surface=0.7,
        distance_exponent_qldpc=0.7,
        neural_param_ref_m=0.912772,
        neural_param_exponent=0.20,
        neural=True,
    ),
    "sparse_blossom": QECDecoderProfile(
        decode_factor=0.95,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.45,
        size_exponent_qldpc=1.65,
        distance_exponent_surface=0.9,
        distance_exponent_qldpc=0.8,
    ),
    "fusion_blossom": QECDecoderProfile(
        decode_factor=1.20,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.55,
        size_exponent_qldpc=1.70,
        distance_exponent_surface=1.0,
        distance_exponent_qldpc=0.9,
    ),
    "fusion_blossom_windowed": QECDecoderProfile(
        decode_factor=0.85,
        fixed_overhead_s=1e-6,
        default_decode_device="CPU",
        size_exponent_surface=1.20,
        size_exponent_qldpc=1.50,
        distance_exponent_surface=0.7,
        distance_exponent_qldpc=0.75,
        streaming=True,
        window_parallel_alpha=0.45,
    ),
    "fusion_blossom_official_streaming": QECDecoderProfile(
        decode_factor=0.80,
        fixed_overhead_s=1e-6,
        default_decode_device="CPU",
        size_exponent_surface=1.20,
        size_exponent_qldpc=1.50,
        distance_exponent_surface=0.7,
        distance_exponent_qldpc=0.75,
        streaming=True,
        window_parallel_alpha=0.60,
    ),
    "parallel_window_fusion_blossom": QECDecoderProfile(
        decode_factor=0.70,
        fixed_overhead_s=1e-6,
        default_decode_device="CPU",
        size_exponent_surface=1.10,
        size_exponent_qldpc=1.45,
        distance_exponent_surface=0.65,
        distance_exponent_qldpc=0.75,
        streaming=True,
        window_parallel_alpha=0.65,
    ),
    "parallel_window_pymatching": QECDecoderProfile(
        decode_factor=0.72,
        fixed_overhead_s=1e-6,
        default_decode_device="CPU",
        size_exponent_surface=1.10,
        size_exponent_qldpc=1.45,
        distance_exponent_surface=0.65,
        distance_exponent_qldpc=0.75,
        streaming=True,
        window_parallel_alpha=0.65,
    ),
    "qecsim_toric_mwpm": QECDecoderProfile(
        decode_factor=1.30,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.50,
        size_exponent_qldpc=1.70,
        distance_exponent_surface=1.0,
        distance_exponent_qldpc=0.9,
    ),
    "qecsim_toric_stim_mpp_mwpm": QECDecoderProfile(
        decode_factor=1.15,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.50,
        size_exponent_qldpc=1.70,
        distance_exponent_surface=1.0,
        distance_exponent_qldpc=0.9,
    ),
    "qecsim_toric_stim_gate_mwpm": QECDecoderProfile(
        decode_factor=1.25,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=1.55,
        size_exponent_qldpc=1.70,
        distance_exponent_surface=1.0,
        distance_exponent_qldpc=0.9,
    ),
    "qecsim_color_mps": QECDecoderProfile(
        decode_factor=3.00,
        fixed_overhead_s=0.0,
        default_decode_device="CPU",
        size_exponent_surface=2.00,
        size_exponent_qldpc=2.00,
        distance_exponent_surface=2.0,
        distance_exponent_qldpc=2.0,
    ),
}


def normalize_decoder(decoder: str) -> str:
    d = decoder.strip().lower()
    if d not in _DECODER_PROFILES:
        raise ValueError(f"Unsupported QEC decoder '{decoder}'")
    return d


def decoder_profile(decoder: str) -> QECDecoderProfile:
    return _DECODER_PROFILES[normalize_decoder(decoder)]
