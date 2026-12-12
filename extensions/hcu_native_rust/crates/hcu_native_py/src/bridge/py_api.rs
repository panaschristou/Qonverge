use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};
use serde_json::{Map, Number, Value};

use hcu_native_core::engine::lowering::lower_raw_jobs;
use hcu_native_core::engine::sim::{simulate_once, simulate_once_from_json};
use hcu_native_core::model::types::{NativeConfig, NativeJobSpec, RawJobSpec};

#[pyclass]
#[derive(Clone)]
pub struct PreparedSimulation {
    config: NativeConfig,
    jobs: Vec<NativeJobSpec>,
}

#[pymethods]
impl PreparedSimulation {
    fn simulate(&self, py: Python<'_>) -> PyResult<PyObject> {
        let summary = simulate_once(self.config.clone(), self.jobs.clone())
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        let value = serde_json::to_value(summary)
            .map_err(|e| PyValueError::new_err(format!("failed to serialize summary: {e}")))?;
        json_to_py(py, &value)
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
        let summary = simulate_once(self.config.clone(), self.jobs.clone())
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        let value = serde_json::to_value(summary)
            .map_err(|e| PyValueError::new_err(format!("failed to serialize summary: {e}")))?;
        json_to_py(py, &value)
    }

    fn normalized_jobs(&self, py: Python<'_>) -> PyResult<PyObject> {
        let value = serde_json::to_value(&self.jobs)
            .map_err(|e| PyValueError::new_err(format!("failed to serialize jobs: {e}")))?;
        json_to_py(py, &value)
    }
}

#[pyfunction]
pub fn ping() -> &'static str {
    "hcu_native_rs"
}

#[pyfunction]
pub fn simulate_once_json(config_json: &str, jobs_json: &str) -> PyResult<String> {
    simulate_once_from_json(config_json, jobs_json)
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
    let config: NativeConfig = serde_json::from_value(config_value)
        .map_err(|e| PyValueError::new_err(format!("failed to parse config object: {e}")))?;
    let jobs: Vec<NativeJobSpec> = serde_json::from_value(jobs_value)
        .map_err(|e| PyValueError::new_err(format!("failed to parse jobs object: {e}")))?;
    let summary = simulate_once(config, jobs).map_err(|e| PyValueError::new_err(e.to_string()))?;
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
    let config: NativeConfig = serde_json::from_value(config_value)
        .map_err(|e| PyValueError::new_err(format!("failed to parse config object: {e}")))?;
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
    let config: NativeConfig = serde_json::from_value(config_value)
        .map_err(|e| PyValueError::new_err(format!("failed to parse config object: {e}")))?;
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
    let config: NativeConfig = serde_json::from_value(config_value)
        .map_err(|e| PyValueError::new_err(format!("failed to parse config object: {e}")))?;
    let raw_jobs: Vec<RawJobSpec> = serde_json::from_value(jobs_value)
        .map_err(|e| PyValueError::new_err(format!("failed to parse raw jobs object: {e}")))?;
    let jobs = lower_raw_jobs(&config, raw_jobs).map_err(PyValueError::new_err)?;
    Ok(PreparedRawSimulation { config, jobs })
}
