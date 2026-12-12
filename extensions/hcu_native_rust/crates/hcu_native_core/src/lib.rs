//! Native quantum–classical simulation and normalized request interfaces.

pub mod api;
pub mod engine_v2;
pub mod ingress;

#[cfg(test)]
#[path = "engine_v2/tests/support/allocation.rs"]
pub(crate) mod test_allocator;
