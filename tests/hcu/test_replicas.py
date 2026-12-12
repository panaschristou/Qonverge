from hybridqc.hcu.replicas import graph_with_replicas
from hybridqc.hcu.topology import GraphBuilder


def _base_graph():
    return (
        GraphBuilder()
        .add_node("CPU", num_devices=2, memory_gb=64.0)
        .add_node("GPU", num_devices=4, memory_gb=80.0)
        .add_node("QA", num_devices=1, qubits=5000)
        .add_node("DQC", num_devices=1, qubits=127)
        .add_edge("CPU", "GPU", latency_s=2.0e-6, bandwidth_Bps=25.0e9)
        .add_edge("QA", "DQC", latency_s=4.0e-6, bandwidth_Bps=10.0e9)
        .build()
    )


def test_graph_with_replicas_preserves_capacity_names_and_expands_edges() -> None:
    replicated = graph_with_replicas(_base_graph(), {"CPU": 2, "GPU": 1})

    assert tuple(replicated.nodes) == (
        "CPU",
        "GPU",
        "QA",
        "DQC",
        "CPU_1",
        "CPU_2",
        "GPU_1",
    )
    for name in ("CPU_1", "CPU_2"):
        assert replicated.nodes[name].num_devices == 2
        assert replicated.nodes[name].memory_gb == 64.0
        assert replicated.nodes[name].notes == "Replica of CPU"
    assert replicated.nodes["GPU_1"].num_devices == 4
    assert replicated.nodes["GPU_1"].memory_gb == 80.0

    expected_edges = {
        (cpu, gpu)
        for cpu in ("CPU", "CPU_1", "CPU_2")
        for gpu in ("GPU", "GPU_1")
    }
    assert set(replicated.edges) == expected_edges
    assert all(replicated.edges[edge].latency_s == 2.0e-6 for edge in expected_edges)
    assert all(replicated.edges[edge].bandwidth_Bps == 25.0e9 for edge in expected_edges)


def test_graph_with_replicas_filters_cross_qpu_links_unless_enabled() -> None:
    filtered = graph_with_replicas(_base_graph(), {}, allow_qpu_link=False)
    enabled = graph_with_replicas(_base_graph(), {}, allow_qpu_link=True)

    assert ("QA", "DQC") not in filtered.edges
    assert enabled.edges[("QA", "DQC")].latency_s == 4.0e-6
    assert enabled.edges[("QA", "DQC")].bandwidth_Bps == 10.0e9
