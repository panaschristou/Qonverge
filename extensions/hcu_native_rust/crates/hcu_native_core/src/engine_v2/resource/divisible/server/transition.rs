use super::{DivisibleServer, DivisibleTransition, EngineV2Error};

impl DivisibleTransition {
    pub(in crate::engine_v2::resource) fn apply(
        &self,
        server: &mut DivisibleServer,
    ) -> Result<(), EngineV2Error> {
        self.apply_direction(server, true)
    }

    // Staged transactional resource callers can explicitly reverse a divisible-service edit.
    #[allow(dead_code)]
    pub(in crate::engine_v2::resource) fn revert(
        &self,
        server: &mut DivisibleServer,
    ) -> Result<(), EngineV2Error> {
        self.apply_direction(server, false)
    }

    #[cfg(test)]
    pub(in crate::engine_v2::resource::divisible) fn changed_endpoint_count(&self) -> usize {
        usize::from(self.now_before != self.now_after)
            + self.allocations.len()
            + self.pending_completions.len()
            + self.records.len()
            + usize::from(self.next_boundary_before != self.next_boundary_after)
    }

    fn apply_direction(
        &self,
        server: &mut DivisibleServer,
        forward: bool,
    ) -> Result<(), EngineV2Error> {
        let invariant = |message: &str| EngineV2Error::KernelInvariant {
            phase: "divisible-plan",
            message: message.to_string(),
        };
        let expected_now = if forward {
            self.now_before
        } else {
            self.now_after
        };
        let expected_boundary = if forward {
            self.next_boundary_before
        } else {
            self.next_boundary_after
        };
        if server.resource != self.resource
            || server.now != expected_now
            || server.next_boundary != expected_boundary
        {
            return Err(invariant("divisible transition scalar endpoint diverged"));
        }
        for edit in &self.allocations {
            let expected = if forward { &edit.before } else { &edit.after };
            if server.allocations.get(&edit.allocation) != expected.as_ref() {
                return Err(invariant(
                    "divisible transition allocation endpoint diverged",
                ));
            }
        }
        for edit in &self.pending_completions {
            let expected = if forward { edit.before } else { edit.after };
            if server.pending_completions.contains(&edit.allocation) != expected {
                return Err(invariant(
                    "divisible transition pending-completion endpoint diverged",
                ));
            }
        }
        for edit in &self.records {
            let expected = if forward { &edit.before } else { &edit.after };
            if server.records.get(&edit.instance) != expected.as_ref() {
                return Err(invariant("divisible transition record endpoint diverged"));
            }
        }

        for edit in &self.allocations {
            let replacement = if forward { &edit.after } else { &edit.before };
            match replacement {
                Some(allocation) => {
                    server
                        .allocations
                        .insert(edit.allocation, allocation.clone());
                }
                None => {
                    server.allocations.remove(&edit.allocation);
                }
            }
        }
        for edit in &self.pending_completions {
            let replacement = if forward { edit.after } else { edit.before };
            if replacement {
                server.pending_completions.insert(edit.allocation);
            } else {
                server.pending_completions.remove(&edit.allocation);
            }
        }
        for edit in &self.records {
            let replacement = if forward { &edit.after } else { &edit.before };
            match replacement {
                Some(record) => {
                    server.records.insert(edit.instance, record.clone());
                }
                None => {
                    server.records.remove(&edit.instance);
                }
            }
        }
        server.next_boundary = if forward {
            self.next_boundary_after
        } else {
            self.next_boundary_before
        };
        server.now = if forward {
            self.now_after
        } else {
            self.now_before
        };
        Ok(())
    }
}
