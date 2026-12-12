//! Lowering from public raw jobs into canonical native jobs.

pub mod lowering;

pub use lowering::lower_raw_jobs;

#[cfg(test)]
mod tests;
