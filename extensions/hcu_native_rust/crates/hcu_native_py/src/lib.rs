mod bridge;

use pyo3::prelude::*;

#[pymodule]
fn hcu_native_rs(_py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<bridge::py_api::PreparedSimulation>()?;
    m.add_class::<bridge::py_api::PreparedRawSimulation>()?;
    m.add_class::<bridge::py_api::NativeSimulationSession>()?;
    m.add_class::<bridge::py_api::NativeObservationArchive>()?;
    m.add_function(wrap_pyfunction!(bridge::py_api::ping, m)?)?;
    m.add_function(wrap_pyfunction!(bridge::py_api::simulate_once_json, m)?)?;
    m.add_function(wrap_pyfunction!(bridge::py_api::simulate_once_obj, m)?)?;
    m.add_function(wrap_pyfunction!(bridge::py_api::prepare_simulation_obj, m)?)?;
    m.add_function(wrap_pyfunction!(bridge::py_api::normalize_jobs_raw_obj, m)?)?;
    m.add_function(wrap_pyfunction!(
        bridge::py_api::prepare_simulation_raw_obj,
        m
    )?)?;
    Ok(())
}
