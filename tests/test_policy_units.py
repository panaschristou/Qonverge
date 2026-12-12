from __future__ import annotations

from types import SimpleNamespace

from hybridqc.simulator.policies import FIFOPolicy, MaxPressureCfg, MaxPressurePolicy
from hybridqc.simulator.policies.batching import GMPCfg, GMPPolicy, TimeoutBatchCfg, TimeoutBatchPolicy
from hybridqc.simulator.workloads.spec import JobSpec


class FakeSim:
    def __init__(self) -> None:
        self._workload = {"CPU": 0.0, "GPU": 0.0, "DQC": 0.0, "DQC_CTRL": 0.0}
        self.committed_qa_batches: list[list[object]] = []
        self.committed_dqc_batches: list[list[object]] = []
        self.qa_model = SimpleNamespace(program_us=1000.0)
        self.dqc_model = SimpleNamespace(subjob_overhead_s=0.05)

    def node_workload(self, name: str) -> float:
        return self._workload.get(name, 0.0)

    def queue_plus_running(self, name: str) -> int:
        return int(self._workload.get(name, 0.0))

    def stage_next_node(self, task) -> str | None:
        return getattr(task, "next_node", None)

    def _base_node_name(self, name: str) -> str:
        return name.split("_")[0] if name.startswith(("CPU_", "GPU_")) else name

    def _oldest_wait_for_resource(self, res) -> float:
        return max((10.0 - task.enqueued_at for task in res.queue), default=0.0)

    def group_resources(self, base: str):
        return []

    def commit_qa_batch(self, tasks) -> None:
        self.committed_qa_batches.append(list(tasks))

    def commit_dqc_batch(self, tasks) -> None:
        self.committed_dqc_batches.append(list(tasks))

    def cap_dqc_tasks(self, tasks, cfg):
        return list(tasks)


def _task(stage: str, device: str, *, enqueued_at: float = 0.0, duration_s: float = 1.0, next_node: str | None = None):
    return SimpleNamespace(
        stage=stage,
        device=device,
        enqueued_at=enqueued_at,
        duration_s=duration_s,
        next_node=next_node,
        job=JobSpec(job_id=1),
    )


def test_fifo_policy_picks_oldest_queued_task() -> None:
    first = _task("PRE", "CPU")
    second = _task("POST", "CPU")
    res = SimpleNamespace(queue=[first, second])

    picked = FIFOPolicy().pick_next_task(res, now=0.0, sim=FakeSim())

    assert picked is first
    assert res.queue == [second]


def test_gmp_policy_chooses_gpu_when_cpu_workload_is_higher() -> None:
    sim = FakeSim()
    sim._workload["CPU"] = 10.0
    sim._workload["GPU"] = 1.0
    job = JobSpec(job_id=2, t_pre_gpu_s=0.1)

    assert GMPPolicy(GMPCfg()).choose_device_for_classical(job, "PRE", sim) == "GPU"


def test_timeout_batch_policy_commits_waited_dqc_control_batch() -> None:
    tasks = [_task("DQC_CTRL_STAGE", "DQC_CTRL", enqueued_at=0.0), _task("DQC_CTRL_STAGE", "DQC_CTRL", enqueued_at=0.1)]
    res = SimpleNamespace(queue=list(tasks))
    sim = FakeSim()
    policy = TimeoutBatchPolicy(TimeoutBatchCfg(dqc_max_batch_tasks=4, dqc_max_wait_s=0.01))

    policy._maybe_batch_dqc(sim, res)

    assert sim.committed_dqc_batches == [tasks]


def test_max_pressure_policy_picks_task_with_highest_downstream_pressure() -> None:
    sim = FakeSim()
    sim._workload.update({"CPU": 10.0, "GPU": 2.0, "DQC": 0.0})
    cpu_to_gpu = _task("PRE", "CPU", next_node="GPU")
    cpu_to_dqc = _task("PRE", "CPU", next_node="DQC")
    res = SimpleNamespace(name="CPU", queue=[cpu_to_gpu, cpu_to_dqc])

    picked = MaxPressurePolicy(MaxPressureCfg(batching="none")).pick_next_task(res, now=0.0, sim=sim)

    assert picked is cpu_to_dqc
    assert res.queue == [cpu_to_gpu]
