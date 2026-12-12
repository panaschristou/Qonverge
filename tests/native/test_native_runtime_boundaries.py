from __future__ import annotations

import ast
import json
from pathlib import Path

import pytest

from hybridqc.native import simulate_once_json
from hybridqc.native.runtime import execution, loader
from hybridqc.native.schema import (
    NativeConfig,
    NativeGraphSpec,
    NativePolicyConfig,
    NativeQECConfig,
    NativeSchedulerConfig,
    NativeSimConfig,
)


def _empty_config() -> NativeConfig:
    return NativeConfig(
        schema_version=1,
        graph=NativeGraphSpec(nodes=(), edges=()),
        sim=NativeSimConfig(
            horizon_s=1.0,
            seed=0,
            dqc_allocation_mode="monolithic_cohort",
            dqc_partition_count=1,
            dqc_partition_qubits=0,
        ),
        policy=NativePolicyConfig(name="FIFO"),
    )


def test_simulation_requires_native_extension_before_preparation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(loader, "_NATIVE_MODULE", None)
    monkeypatch.setattr(
        execution,
        "prepare_inputs",
        lambda *_args, **_kwargs: pytest.fail("input preparation must not run"),
    )

    with pytest.raises(
        RuntimeError,
        match=r"HybridQC 0\.2 requires the compiled 'hcu_native_rs' extension",
    ):
        execution.simulate_once(_empty_config(), ())


def test_required_loader_reports_how_to_build_the_extension(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(loader, "_NATIVE_MODULE", None)

    with pytest.raises(
        RuntimeError,
        match=r"HybridQC 0\.2 requires the compiled 'hcu_native_rs' extension",
    ) as error:
        loader.require_native_module()

    assert "maturin" in str(error.value)
    assert "hcu_native_py/Cargo.toml" in str(error.value)


def test_canonical_package_exports_native_json_execution() -> None:
    assert simulate_once_json is execution.simulate_once_json


def test_execution_module_has_no_python_fallback_route() -> None:
    source = Path(execution.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)

    imported_modules = {
        node.module or "" for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)
    }
    imported_modules.update(
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    )
    assert all("fallback" not in module for module in imported_modules)

    simulate_once = next(
        node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name == "simulate_once"
    )
    parameter_names = {
        argument.arg
        for argument in (
            *simulate_once.args.posonlyargs,
            *simulate_once.args.args,
            *simulate_once.args.kwonlyargs,
        )
    }
    assert "allow_python_fallback" not in parameter_names


def test_python_schemas_do_not_accept_removed_engine_selectors() -> None:
    with pytest.raises(TypeError, match="engine"):
        NativeSchedulerConfig(engine="v1")  # type: ignore[call-arg]
    with pytest.raises(TypeError, match="full_stage_executor"):
        NativeQECConfig(full_stage_executor="explicit")  # type: ignore[call-arg]


@pytest.mark.parametrize(
    ("section", "field", "value"),
    (
        ("scheduler", "engine", "v1"),
        ("qec", "full_stage_executor", "explicit"),
    ),
)
def test_pyo3_object_and_json_paths_reject_removed_fields_identically(
    section: str,
    field: str,
    value: str,
) -> None:
    module = loader.require_native_module()
    config = _empty_config().to_dict()
    config["runtime"][section][field] = value

    with pytest.raises(ValueError) as object_error:
        module.simulate_once_obj(config, [])
    with pytest.raises(ValueError) as json_error:
        module.simulate_once_json(json.dumps(config), "[]")

    assert str(object_error.value) == str(json_error.value)


def test_pyo3_object_and_json_paths_reject_unknown_execution_identically() -> None:
    module = loader.require_native_module()
    config = _empty_config().to_dict()
    config["runtime"]["scheduler"]["execution"] = "approximate"
    expected = (
        "runtime.scheduler.execution must be 'microstep', got 'approximate'"
    )

    with pytest.raises(ValueError, match=r"runtime\.scheduler\.execution") as object_error:
        module.simulate_once_obj(config, [])
    with pytest.raises(ValueError, match=r"runtime\.scheduler\.execution") as json_error:
        module.simulate_once_json(json.dumps(config), "[]")

    assert expected in str(object_error.value)
    assert str(object_error.value) == str(json_error.value)
