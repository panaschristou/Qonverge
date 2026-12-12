from __future__ import annotations

import dataclasses

import pytest

from hybridqc.native import (
    NativeConfig,
    NativeGraphSpec,
    NativeJobSpec,
    NativeNodeSpec,
    NativePolicyConfig,
    NativeRuntimeConfig,
    NativeSchedulerConfig,
    NativeSimConfig,
    NativeStageTask,
    ObservationPhase,
    ObservationPosition,
    ObservationRange,
    ObservationTarget,
    prepare_session,
    simulate_once,
)


def _session_case(
    *, execution: str = "microstep"
) -> tuple[NativeConfig, tuple[NativeJobSpec, ...]]:
    config = NativeConfig(
        schema_version=1,
        graph=NativeGraphSpec(
            nodes=(
                NativeNodeSpec(
                    id="CPU",
                    base="CPU",
                    num_devices=2,
                    memory_gb=64.0,
                    qubits=0,
                ),
            ),
            edges=(),
        ),
        sim=NativeSimConfig(
            horizon_s=1.0,
            seed=7,
            dqc_allocation_mode="monolithic_cohort",
            dqc_partition_count=1,
            dqc_partition_qubits=0,
        ),
        policy=NativePolicyConfig(name="fifo"),
        runtime=NativeRuntimeConfig(
            scheduler=NativeSchedulerConfig(execution=execution),
        ),
    )
    jobs = (
        NativeJobSpec(
            job_id=1,
            arrive_time_s=0.0,
            workload="observation-fixture",
            tasks=(
                NativeStageTask(
                    stage="PRE",
                    device="CPU",
                    duration_s=0.001,
                    mem_gb=1.0,
                    stage_id=1,
                    device_base_id=3,
                ),
            ),
        ),
        NativeJobSpec(
            job_id=2,
            arrive_time_s=0.0005,
            workload="observation-fixture",
            tasks=(
                NativeStageTask(
                    stage="PRE",
                    device="CPU",
                    duration_s=0.0015,
                    mem_gb=1.0,
                    stage_id=1,
                    device_base_id=3,
                ),
            ),
        ),
    )
    return config, jobs


def _finish_by_resuming(session):
    while not session.snapshot().terminal:
        session.resume()
    return session.finish()


def test_live_microstep_stops_before_an_exact_event_and_resumes_to_one_shot() -> None:
    config, jobs = _session_case()
    expected = simulate_once(config, jobs)
    session = prepare_session(config, jobs)
    initial = session.snapshot()

    assert initial.execution == "microstep"
    assert initial.boundary_ordinal == 0
    assert initial.next_boundary is not None
    arrival = next(
        key for key in initial.next_boundary.events if key.phase is ObservationPhase.ARRIVAL
    )
    target = ObservationTarget.event(arrival, ObservationPosition.BEFORE)

    stopped = session.advance_until(target)
    paused = session.snapshot()

    assert stopped.target == target
    assert stopped.boundary_ordinal == 0
    assert paused.next_boundary is not None
    assert paused.next_boundary.continuation
    assert arrival in tuple(event.key for event in paused.events)

    resumed = session.resume()
    assert resumed.logical_boundaries == 1
    assert resumed.boundary_ordinal == 1
    assert _finish_by_resuming(session) == expected


def test_boundary_ordinal_stop_is_exact_and_invalid_targets_are_atomic() -> None:
    config, jobs = _session_case()
    session = prepare_session(config, jobs)

    stopped = session.advance_until(ObservationTarget.boundary_ordinal(2))
    assert stopped.boundary_ordinal == 2
    assert session.snapshot().boundary_ordinal == 2

    before = session.snapshot()
    with pytest.raises(ValueError, match=r"already|behind|passed"):
        session.advance_until(ObservationTarget.boundary_ordinal(1))
    assert session.snapshot() == before

    with pytest.raises(ValueError, match=r"no matching|not found"):
        session.advance_until(
            ObservationTarget.time_phase(
                tick=before.tick,
                phase=ObservationPhase.TOPOLOGY,
                occurrence=999,
                position=ObservationPosition.AFTER,
            )
        )
    assert session.snapshot() == before


def test_observation_snapshot_is_deeply_immutable_and_finish_is_non_mutating() -> None:
    config, jobs = _session_case()
    session = prepare_session(config, jobs)
    snapshot = session.snapshot()

    with pytest.raises(TypeError):
        snapshot.accounting["elapsed_ticks"] = 10  # type: ignore[index]
    with pytest.raises((AttributeError, TypeError)):
        snapshot.events[0].payload["mutated"] = True  # type: ignore[index]
    assert dataclasses.is_dataclass(snapshot)

    summary = _finish_by_resuming(session)
    terminal = session.snapshot()
    assert session.finish() == summary
    assert session.snapshot() == terminal


def test_terminal_archive_replays_exact_states_metrics_and_trace_ranges() -> None:
    config, jobs = _session_case()
    live = prepare_session(config, jobs)
    initial = live.snapshot()
    live.advance_until(ObservationTarget.boundary_ordinal(2))
    boundary_two = live.snapshot()
    summary = _finish_by_resuming(live)
    terminal = live.snapshot()
    archive = live.archive()

    archived_initial = archive.state_at(ObservationTarget.boundary_ordinal(0))
    archived_two = archive.state_at(ObservationTarget.boundary_ordinal(2))
    assert (
        dataclasses.replace(
            archived_initial,
            execution=initial.execution,
            diagnostics=initial.diagnostics,
        )
        == initial
    )
    assert (
        dataclasses.replace(
            archived_two,
            execution=boundary_two.execution,
            diagnostics=boundary_two.diagnostics,
        )
        == boundary_two
    )

    prefix = ObservationRange.boundaries(0, 2)
    metrics = archive.metrics_between(prefix)
    assert metrics.schema == "hybridqc.observation_metrics.v1"
    assert metrics.start_boundary_ordinal == 0
    assert metrics.end_boundary_ordinal == 2
    assert int(metrics.accounting["elapsed_ticks"]) == (
        int(boundary_two.accounting["elapsed_ticks"])
        - int(initial.accounting["elapsed_ticks"])
    )

    complete = ObservationRange.boundaries(0, terminal.boundary_ordinal)
    trace_rows = archive.trace_between(complete)
    assert tuple(dict(row) for row in trace_rows) == tuple(
        dict(row) for row in summary.reservation_trace
    )
    with pytest.raises(TypeError):
        trace_rows[0]["stage"] = "mutated"  # type: ignore[index]
    repeated = archive.state_at(ObservationTarget.boundary_ordinal(2))
    with pytest.raises(ValueError, match="range"):
        archive.metrics_between(
            ObservationRange.boundaries(terminal.boundary_ordinal, 0)
        )
    assert archive.state_at(ObservationTarget.boundary_ordinal(2)) == repeated
