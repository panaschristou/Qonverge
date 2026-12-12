//! Stable native request and result schemas.
//!
//! Domain modules own the wire contract, and this module re-exports the common
//! schema names used by the engine and native boundary.

pub mod config;
pub mod jobs;
mod request;
pub mod results;
pub mod topology;

pub use config::*;
pub use jobs::*;
pub use request::NativeConfig;
pub use results::*;
pub use topology::*;

#[cfg(test)]
mod tests;
