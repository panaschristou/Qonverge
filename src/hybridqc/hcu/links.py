"""Link and edge models for the HCU."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Tuple

from .devices import Node

Edge = Tuple[Node, Node]


@dataclass
class NVQLinkModel:
    rtt_latency_us: float = 3.84
    bandwidth_GBps: float = 50.0

    def transfer_time_s(self, bytes_payload: int) -> float:
        return (self.rtt_latency_us * 1e-6) + (
            bytes_payload / (self.bandwidth_GBps * 1e9)
        )


@dataclass
class ControllerQPULinkModel:
    """Effective controller<->QPU transport model for control/readout payloads.

    This is an abstraction over physical realizations (RF coax, cryo-CMOS links,
    photonic links). The latency/bandwidth pair is used for explicit payload
    transfer stages (e.g., syndrome / feedback paths).
    """

    rtt_latency_us: float = 0.2
    bandwidth_GBps: float = 8.0

    def transfer_time_s(self, bytes_payload: int) -> float:
        return (self.rtt_latency_us * 1e-6) + (
            bytes_payload / (self.bandwidth_GBps * 1e9)
        )


@dataclass
class CryogenicCoaxLink:
    """Room-temperature controller to cryostat wiring abstraction."""

    rtt_latency_us: float = 0.2
    bandwidth_GBps: float = 8.0

    def transfer_time_s(self, bytes_payload: int) -> float:
        return (self.rtt_latency_us * 1e-6) + (bytes_payload / (self.bandwidth_GBps * 1e9))


@dataclass
class CryoCMOSLink:
    """Integrated cryo-control / short digital link abstraction."""

    rtt_latency_us: float = 0.05
    bandwidth_GBps: float = 20.0

    def transfer_time_s(self, bytes_payload: int) -> float:
        return (self.rtt_latency_us * 1e-6) + (bytes_payload / (self.bandwidth_GBps * 1e9))


@dataclass
class PhotonicControlLink:
    """Future photonic-control transport abstraction."""

    rtt_latency_us: float = 0.02
    bandwidth_GBps: float = 50.0

    def transfer_time_s(self, bytes_payload: int) -> float:
        return (self.rtt_latency_us * 1e-6) + (bytes_payload / (self.bandwidth_GBps * 1e9))


@dataclass
class PCIeGen4x16Link:
    """Approximate PCIe Gen4 x16 transport (one-way).

    Bandwidth is the theoretical unidirectional throughput for x16.
    Latency is an on-node assumption (not a published spec).
    """

    rtt_latency_us: float = 6.0  # assumption
    bandwidth_GBps: float = 31.508

    def transfer_time_s(self, bytes_payload: int) -> float:
        return (self.rtt_latency_us * 1e-6) + (bytes_payload / (self.bandwidth_GBps * 1e9))


@dataclass
class PCIeGen5x16Link:
    """Approximate PCIe Gen5 x16 transport (one-way).

    Bandwidth is the theoretical unidirectional throughput for x16.
    Latency is an on-node assumption (not a published spec).
    """

    rtt_latency_us: float = 6.0  # assumption
    bandwidth_GBps: float = 63.04

    def transfer_time_s(self, bytes_payload: int) -> float:
        return (self.rtt_latency_us * 1e-6) + (bytes_payload / (self.bandwidth_GBps * 1e9))


@dataclass
class InfinibandNDR400Link:
    """Approximate InfiniBand NDR 400G transport (one-way).

    Bandwidth is derived from 425 Gb/s NDR line rate (425/8 GB/s).
    Latency is a fabric-level assumption (not a published spec).
    """

    rtt_latency_us: float = 2.0  # assumption
    bandwidth_GBps: float = 53.125

    def transfer_time_s(self, bytes_payload: int) -> float:
        return (self.rtt_latency_us * 1e-6) + (bytes_payload / (self.bandwidth_GBps * 1e9))


@dataclass
class Ethernet100GLink:
    """Approximate 100 GbE transport (one-way).

    Bandwidth uses the 100 Gb/s line rate (100/8 GB/s).
    Latency is a fabric-level assumption (not a published spec).
    """

    rtt_latency_us: float = 30.0  # assumption
    bandwidth_GBps: float = 12.5

    def transfer_time_s(self, bytes_payload: int) -> float:
        return (self.rtt_latency_us * 1e-6) + (bytes_payload / (self.bandwidth_GBps * 1e9))


@dataclass
class HCUEdge:
    src: Node
    dst: Node
    latency_s: float = 0.0
    bandwidth_Bps: float = 0.0

    def transfer_time_s(self, bytes_payload: int) -> float:
        if self.bandwidth_Bps <= 0.0:
            return self.latency_s
        return self.latency_s + bytes_payload / self.bandwidth_Bps


__all__ = [
    "Edge",
    "HCUEdge",
    "NVQLinkModel",
    "ControllerQPULinkModel",
    "CryogenicCoaxLink",
    "CryoCMOSLink",
    "PhotonicControlLink",
    "PCIeGen4x16Link",
    "PCIeGen5x16Link",
    "InfinibandNDR400Link",
    "Ethernet100GLink",
]
