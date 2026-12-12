from hybridqc.simulator.workloads.profiles import list_repo_workloads, list_profiled_workloads, make_workload_jobs
from hybridqc.problems.workloads.registry import list_workloads, build_bqm_for_workload


def test_discovery_returns_real_builders():
    names = list_repo_workloads()
    assert names and names == list_workloads()
    assert not {"spec", "profiles", "arrivals", "examples"}.intersection(names)
    for name in names:
        assert build_bqm_for_workload(name, seed=5).num_variables > 0


def test_profiles_are_constructible_independently_of_builders():
    for name in list_profiled_workloads():
        assert len(make_workload_jobs(name, 1, seed=7)) == 1
