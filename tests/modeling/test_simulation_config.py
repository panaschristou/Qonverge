from hybridqc.modeling.simulation import SimulationConfig, normalize_dqc_allocation_mode
from hybridqc.native import normalize_sim_config


def test_simulation_config_is_neutral_and_normalizes_without_simulator() -> None:
    source = SimulationConfig(
        horizon_s=123.0,
        seed=7,
        dqc_allocation_mode="multiprogrammed",
        dqc_partition_count=4,
        dqc_partition_qubits=16,
    )

    normalized = normalize_sim_config(source)

    assert source.__class__.__module__ == "hybridqc.modeling.simulation"
    assert normalized.to_dict() == {
        "horizon_s": 123.0,
        "seed": 7,
        "dqc_allocation_mode": "monolithic_multiprogramming",
        "dqc_partition_count": 4,
        "dqc_partition_qubits": 16,
    }
    assert normalize_dqc_allocation_mode("cohort") == "monolithic_cohort"
