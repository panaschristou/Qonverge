import pytest

from hybridqc.hcu.topology import GraphBuilder, make_default_hcu_graph
from hybridqc.native import native_available


def test_native_engine_is_installed():
    assert native_available(), "Build the matching Rust binding before testing"


def test_directed_links_account_for_payload_and_latency():
    builder = GraphBuilder()
    builder.add_node("CPU").add_node("GPU")
    builder.add_edge("CPU", "GPU", latency_s=2e-6, bandwidth_Bps=1e9)
    builder.add_edge("GPU", "CPU", latency_s=1e-6, bandwidth_Bps=2e9)
    graph = builder.build()
    assert graph.edge_time_s("CPU", "GPU", 2000) == pytest.approx(4e-6)
    assert graph.edge_time_s("GPU", "CPU", 2000) == pytest.approx(2e-6)


def test_independent_service_capacities():
    graph = make_default_hcu_graph(cpu_num_devices=2, gpu_num_devices=3, dqc_ctrl_num_devices=1)
    assert [graph.nodes[x].num_devices for x in ("CPU", "GPU", "DQC_CTRL")] == [2, 3, 1]


@pytest.mark.parametrize("first", ["hybridqc.subroutines.qec", "hybridqc.simulator"])
def test_simulator_import_order(first):
    import subprocess
    import sys

    script = f"""
import {first}
from hybridqc.subroutines.qec import QECConfig
from hybridqc import simulator

assert simulator.QECConfig is QECConfig
assert set(simulator.__all__).issubset(dir(simulator))
for name in simulator.__all__:
    assert getattr(simulator, name) is getattr(simulator, name)
"""
    subprocess.run([sys.executable, "-B", "-c", script], check=True)
