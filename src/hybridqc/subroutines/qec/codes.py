"""QEC code-family normalization and derived code geometry."""

from __future__ import annotations

from dataclasses import dataclass

from hybridqc.workloads.spec import JobSpec

from .config import QECConfig


@dataclass(frozen=True)
class QECCodeStats:
    family: str
    distance: int
    data_qubits: int
    checks: int


def normalize_code_family(family: str) -> str:
    f = family.strip().lower()
    aliases = {
        "surface": "surface_rotated",
        "surface_code": "surface_rotated",
        "rotated_surface": "surface_rotated",
        "planar_surface": "surface_unrotated",
        "toric": "toric_surface",
        "ldpc": "qldpc_generic",
        "qldpc": "qldpc_generic",
        "hgp": "qldpc_hgp",
        "color": "color_code",
    }
    f = aliases.get(f, f)
    allowed = (
        "surface_rotated",
        "surface_unrotated",
        "toric_surface",
        "qldpc_hgp",
        "qldpc_generic",
        "color_code",
    )
    if f not in allowed:
        raise ValueError(f"Unsupported QEC code family '{family}'")
    return f

def qec_code_stats(job: JobSpec, cfg: QECConfig) -> QECCodeStats:
    family = normalize_code_family(cfg.code_family)
    d = max(1, int(cfg.code_distance))
    logical_q = max(1, int(job.dqc_logical_qubits))

    if cfg.code_instances > 0:
        instances = int(cfg.code_instances)
    elif family in ("surface_rotated", "surface_unrotated", "toric_surface", "color_code"):
        instances = logical_q
    else:
        instances = 1

    if cfg.code_data_qubits > 0:
        data = int(cfg.code_data_qubits)
    elif family == "surface_rotated":
        data = (d * d) * instances
    elif family == "surface_unrotated":
        data = (d * d + (d - 1) * (d - 1)) * instances
    elif family == "toric_surface":
        data = (2 * d * d) * instances
    elif family == "qldpc_hgp":
        n1 = int(cfg.hgp_n1)
        k1 = int(cfg.hgp_k1)
        n2 = int(cfg.hgp_n2)
        k2 = int(cfg.hgp_k2)
        if n1 > 0 and n2 > 0 and 0 <= k1 <= n1 and 0 <= k2 <= n2:
            m1 = n1 - k1
            m2 = n2 - k2
            data = n1 * n2 + m1 * m2
        else:
            data = max(d * d, logical_q * 8)
    elif family == "qldpc_generic":
        data = max(d * d, logical_q * 8)
    else:  # color_code
        data = max(1, int(round(1.5 * d * d))) * instances

    if cfg.code_checks > 0:
        checks = int(cfg.code_checks)
    elif family == "surface_rotated":
        checks = (d * d - 1) * instances
    elif family == "surface_unrotated":
        checks = (2 * d * (d - 1)) * instances
    elif family == "toric_surface":
        checks = (2 * d * d) * instances
    elif family == "qldpc_hgp":
        n1 = int(cfg.hgp_n1)
        k1 = int(cfg.hgp_k1)
        n2 = int(cfg.hgp_n2)
        k2 = int(cfg.hgp_k2)
        if n1 > 0 and n2 > 0 and 0 <= k1 <= n1 and 0 <= k2 <= n2:
            m1 = n1 - k1
            m2 = n2 - k2
            checks = m1 * n2 + n1 * m2
        else:
            rate = float(cfg.code_rate) if cfg.code_rate > 0.0 else 0.10
            checks = max(1, int(round((1.0 - rate) * data)))
    elif family == "qldpc_generic":
        rate = float(cfg.code_rate) if cfg.code_rate > 0.0 else 0.10
        checks = max(1, int(round((1.0 - rate) * data)))
    else:
        rate = float(cfg.code_rate) if cfg.code_rate > 0.0 else 0.25
        checks = max(1, int(round((1.0 - rate) * data)))

    return QECCodeStats(family=family, distance=d, data_qubits=max(1, data), checks=max(1, checks))
