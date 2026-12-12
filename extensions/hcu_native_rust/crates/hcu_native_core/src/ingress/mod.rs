//! Transport and raw-job adapters for the canonical v2 scheduler.

pub mod raw_jobs;
pub mod simulation;

pub use simulation::{parse_config_value, simulate_once_from_json, IngressError};
