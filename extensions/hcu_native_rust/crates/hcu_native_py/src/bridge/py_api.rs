use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};
use serde_json::{Map, Number, Value};

use hcu_native_core::api::{
    NativeConfig, NativeJobSpec, NativeObservationTarget, NativeSessionStep, NativeSessionStop,
    RawJobSpec,
};
use hcu_native_core::engine_v2::{
    simulate_once, ObservationArchive, ObservationRange, ObservationTarget, SimulationSession,
};
use hcu_native_core::ingress::raw_jobs::lower_raw_jobs;
use hcu_native_core::ingress::{parse_config_value, simulate_once_from_json};

#[pyclass]
#[derive(Clone)]
pub struct PreparedSimulation {
    config: NativeConfig,
    jobs: Vec<NativeJobSpec>,
}

#[pymethods]
impl PreparedSimulation {
    fn simulate(&self, py: Python<'_>) -> PyResult<PyObject> {
        let config = self.config.clone();
        let jobs = self.jobs.clone();
        let summary = py
            .allow_threads(move || simulate_once(config, jobs))
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        let value = serde_json::to_value(summary)
            .map_err(|e| PyValueError::new_err(format!("failed to serialize summary: {e}")))?;
        json_to_py(py, &value)
    }

    fn start(&self, py: Python<'_>) -> PyResult<NativeSimulationSession> {
        let config = self.config.clone();
        let jobs = self.jobs.clone();
        let session = py
            .allow_threads(move || SimulationSession::new(config, jobs))
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        Ok(NativeSimulationSession { session })
    }
}

#[pyclass]
#[derive(Clone)]
pub struct PreparedRawSimulation {
    config: NativeConfig,
    jobs: Vec<NativeJobSpec>,
}

#[pymethods]
impl PreparedRawSimulation {
    fn simulate(&self, py: Python<'_>) -> PyResult<PyObject> {
        let config = self.config.clone();
        let jobs = self.jobs.clone();
        let summary = py
            .allow_threads(move || simulate_once(config, jobs))
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        let value = serde_json::to_value(summary)
            .map_err(|e| PyValueError::new_err(format!("failed to serialize summary: {e}")))?;
        json_to_py(py, &value)
    }

    fn start(&self, py: Python<'_>) -> PyResult<NativeSimulationSession> {
        let config = self.config.clone();
        let jobs = self.jobs.clone();
        let session = py
            .allow_threads(move || SimulationSession::new(config, jobs))
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        Ok(NativeSimulationSession { session })
    }

    fn normalized_jobs(&self, py: Python<'_>) -> PyResult<PyObject> {
        let value = serde_json::to_value(&self.jobs)
            .map_err(|e| PyValueError::new_err(format!("failed to serialize jobs: {e}")))?;
        json_to_py(py, &value)
    }
}

#[pyclass]
pub struct NativeSimulationSession {
    session: SimulationSession,
}

#[pymethods]
impl NativeSimulationSession {
    fn step(&mut self, py: Python<'_>) -> PyResult<PyObject> {
        let step = py
            .allow_threads(|| self.session.step())
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let value = serde_json::to_value(NativeSessionStep::from(step)).map_err(|error| {
            PyValueError::new_err(format!("failed to serialize session step: {error}"))
        })?;
        json_to_py(py, &value)
    }

    fn resume(&mut self, py: Python<'_>) -> PyResult<PyObject> {
        let step = py
            .allow_threads(|| self.session.resume())
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let value = serde_json::to_value(NativeSessionStep::from(step)).map_err(|error| {
            PyValueError::new_err(format!("failed to serialize session resume: {error}"))
        })?;
        json_to_py(py, &value)
    }

    fn advance_until(
        &mut self,
        py: Python<'_>,
        target_obj: &Bound<'_, PyAny>,
    ) -> PyResult<PyObject> {
        let target_value = py_to_json_value(target_obj)?;
        let native_target: NativeObservationTarget =
            serde_json::from_value(target_value).map_err(|error| {
                PyValueError::new_err(format!("failed to parse observation target: {error}"))
            })?;
        let target = ObservationTarget::try_from(native_target)
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let stop = py
            .allow_threads(|| self.session.advance_until(&target))
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let value = serde_json::to_value(NativeSessionStop::from(&stop)).map_err(|error| {
            PyValueError::new_err(format!("failed to serialize session stop: {error}"))
        })?;
        json_to_py(py, &value)
    }

    fn snapshot(&self, py: Python<'_>) -> PyResult<PyObject> {
        let snapshot = py
            .allow_threads(|| self.session.snapshot())
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let value = serde_json::to_value(snapshot).map_err(|error| {
            PyValueError::new_err(format!("failed to serialize observation snapshot: {error}"))
        })?;
        json_to_py(py, &value)
    }

    fn finish(&self, py: Python<'_>) -> PyResult<PyObject> {
        let summary = py
            .allow_threads(|| self.session.finish())
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let value = serde_json::to_value(summary).map_err(|error| {
            PyValueError::new_err(format!("failed to serialize summary: {error}"))
        })?;
        json_to_py(py, &value)
    }

    fn archive(&self, py: Python<'_>) -> PyResult<NativeObservationArchive> {
        let archive = py
            .allow_threads(|| self.session.archive())
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        Ok(NativeObservationArchive { archive })
    }
}

#[pyclass]
pub struct NativeObservationArchive {
    archive: ObservationArchive,
}

#[pymethods]
impl NativeObservationArchive {
    fn state_at(&self, py: Python<'_>, target_obj: &Bound<'_, PyAny>) -> PyResult<PyObject> {
        let target = parse_observation_target(target_obj)?;
        let snapshot = py
            .allow_threads(|| self.archive.state_at(&target))
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let value = serde_json::to_value(snapshot).map_err(|error| {
            PyValueError::new_err(format!("failed to serialize archived observation: {error}"))
        })?;
        json_to_py(py, &value)
    }

    fn metrics_between(
        &self,
        py: Python<'_>,
        start_obj: &Bound<'_, PyAny>,
        end_obj: &Bound<'_, PyAny>,
    ) -> PyResult<PyObject> {
        let range = parse_observation_range(start_obj, end_obj)?;
        let metrics = py
            .allow_threads(|| self.archive.metrics_between(&range))
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let value = serde_json::to_value(metrics).map_err(|error| {
            PyValueError::new_err(format!("failed to serialize observation metrics: {error}"))
        })?;
        json_to_py(py, &value)
    }

    fn trace_between(
        &self,
        py: Python<'_>,
        start_obj: &Bound<'_, PyAny>,
        end_obj: &Bound<'_, PyAny>,
    ) -> PyResult<PyObject> {
        let range = parse_observation_range(start_obj, end_obj)?;
        let records = py
            .allow_threads(|| self.archive.native_trace_between(&range))
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let value = serde_json::to_value(records).map_err(|error| {
            PyValueError::new_err(format!("failed to serialize observation trace: {error}"))
        })?;
        json_to_py(py, &value)
    }

    #[getter]
    fn terminal_boundary_ordinal(&self) -> u64 {
        self.archive.terminal_boundary_ordinal()
    }
}

#[pyfunction]
pub fn ping() -> &'static str {
    "hcu_native_rs"
}

#[pyfunction]
pub fn simulate_once_json(py: Python<'_>, config_json: &str, jobs_json: &str) -> PyResult<String> {
    let config_json = config_json.to_string();
    let jobs_json = jobs_json.to_string();
    py.allow_threads(move || simulate_once_from_json(&config_json, &jobs_json))
        .map_err(|e| PyValueError::new_err(e.to_string()))
}

fn py_to_json_value(obj: &Bound<'_, PyAny>) -> PyResult<Value> {
    if obj.is_none() {
        return Ok(Value::Null);
    }
    if let Ok(dict) = obj.downcast::<PyDict>() {
        let mut out = Map::new();
        for (k, v) in dict.iter() {
            let key: String = k.extract()?;
            out.insert(key, py_to_json_value(&v)?);
        }
        return Ok(Value::Object(out));
    }
    if let Ok(seq) = obj.downcast::<PyList>() {
        let mut out = Vec::with_capacity(seq.len());
        for item in seq.iter() {
            out.push(py_to_json_value(&item)?);
        }
        return Ok(Value::Array(out));
    }
    if let Ok(seq) = obj.downcast::<PyTuple>() {
        let mut out = Vec::with_capacity(seq.len());
        for item in seq.iter() {
            out.push(py_to_json_value(&item)?);
        }
        return Ok(Value::Array(out));
    }
    if obj.is_instance_of::<PyBool>() {
        return Ok(Value::Bool(obj.extract::<bool>()?));
    }
    if obj.is_instance_of::<PyInt>() {
        if let Ok(v) = obj.extract::<i64>() {
            return Ok(Value::Number(Number::from(v)));
        }
        if let Ok(v) = obj.extract::<u64>() {
            return Ok(Value::Number(Number::from(v)));
        }
    }
    if obj.is_instance_of::<PyFloat>() {
        let v = obj.extract::<f64>()?;
        return Ok(Number::from_f64(v)
            .map(Value::Number)
            .unwrap_or(Value::Null));
    }
    if obj.is_instance_of::<PyString>() {
        return Ok(Value::String(obj.extract::<String>()?));
    }
    Err(PyValueError::new_err(
        "unsupported Python value in native bridge",
    ))
}

fn parse_observation_target(target_obj: &Bound<'_, PyAny>) -> PyResult<ObservationTarget> {
    let target_value = py_to_json_value(target_obj)?;
    let native_target: NativeObservationTarget =
        serde_json::from_value(target_value).map_err(|error| {
            PyValueError::new_err(format!("failed to parse observation target: {error}"))
        })?;
    ObservationTarget::try_from(native_target)
        .map_err(|error| PyValueError::new_err(error.to_string()))
}

fn parse_observation_range(
    start_obj: &Bound<'_, PyAny>,
    end_obj: &Bound<'_, PyAny>,
) -> PyResult<ObservationRange> {
    Ok(ObservationRange::new(
        parse_observation_target(start_obj)?,
        parse_observation_target(end_obj)?,
    ))
}

fn json_to_py(py: Python<'_>, value: &Value) -> PyResult<PyObject> {
    match value {
        Value::Null => Ok(py.None()),
        Value::Bool(v) => Ok(v.into_py(py)),
        Value::Number(v) => {
            if let Some(i) = v.as_i64() {
                Ok(i.into_py(py))
            } else if let Some(u) = v.as_u64() {
                Ok(u.into_py(py))
            } else if let Some(f) = v.as_f64() {
                Ok(f.into_py(py))
            } else {
                Ok(py.None())
            }
        }
        Value::String(v) => Ok(v.into_py(py)),
        Value::Array(values) => {
            let mut out = Vec::with_capacity(values.len());
            for item in values {
                out.push(json_to_py(py, item)?);
            }
            Ok(PyList::new_bound(py, out).into_py(py))
        }
        Value::Object(values) => {
            let dict = PyDict::new_bound(py);
            for (k, v) in values {
                dict.set_item(k, json_to_py(py, v)?)?;
            }
            Ok(dict.into_py(py))
        }
    }
}

#[pyfunction]
pub fn simulate_once_obj(
    py: Python<'_>,
    config_obj: &Bound<'_, PyAny>,
    jobs_obj: &Bound<'_, PyAny>,
) -> PyResult<PyObject> {
    let config_value = py_to_json_value(config_obj)?;
    let jobs_value = py_to_json_value(jobs_obj)?;
    let config = parse_config_value(config_value)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    let jobs: Vec<NativeJobSpec> = serde_json::from_value(jobs_value)
        .map_err(|e| PyValueError::new_err(format!("failed to parse jobs object: {e}")))?;
    let summary = py
        .allow_threads(move || simulate_once(config, jobs))
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    let value = serde_json::to_value(summary)
        .map_err(|e| PyValueError::new_err(format!("failed to serialize summary: {e}")))?;
    json_to_py(py, &value)
}

#[pyfunction]
pub fn prepare_simulation_obj(
    config_obj: &Bound<'_, PyAny>,
    jobs_obj: &Bound<'_, PyAny>,
) -> PyResult<PreparedSimulation> {
    let config_value = py_to_json_value(config_obj)?;
    let jobs_value = py_to_json_value(jobs_obj)?;
    let config = parse_config_value(config_value)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    let jobs: Vec<NativeJobSpec> = serde_json::from_value(jobs_value)
        .map_err(|e| PyValueError::new_err(format!("failed to parse jobs object: {e}")))?;
    Ok(PreparedSimulation { config, jobs })
}

#[pyfunction]
pub fn normalize_jobs_raw_obj(
    py: Python<'_>,
    config_obj: &Bound<'_, PyAny>,
    jobs_obj: &Bound<'_, PyAny>,
) -> PyResult<PyObject> {
    let config_value = py_to_json_value(config_obj)?;
    let jobs_value = py_to_json_value(jobs_obj)?;
    let config = parse_config_value(config_value)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    let raw_jobs: Vec<RawJobSpec> = serde_json::from_value(jobs_value)
        .map_err(|e| PyValueError::new_err(format!("failed to parse raw jobs object: {e}")))?;
    let jobs = lower_raw_jobs(&config, raw_jobs).map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(jobs)
        .map_err(|e| PyValueError::new_err(format!("failed to serialize jobs: {e}")))?;
    json_to_py(py, &value)
}

#[pyfunction]
pub fn prepare_simulation_raw_obj(
    config_obj: &Bound<'_, PyAny>,
    jobs_obj: &Bound<'_, PyAny>,
) -> PyResult<PreparedRawSimulation> {
    let config_value = py_to_json_value(config_obj)?;
    let jobs_value = py_to_json_value(jobs_obj)?;
    let config = parse_config_value(config_value)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    let raw_jobs: Vec<RawJobSpec> = serde_json::from_value(jobs_value)
        .map_err(|e| PyValueError::new_err(format!("failed to parse raw jobs object: {e}")))?;
    let jobs = lower_raw_jobs(&config, raw_jobs).map_err(PyValueError::new_err)?;
    Ok(PreparedRawSimulation { config, jobs })
}
