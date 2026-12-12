use super::{EngineV2Error, PreemptiveServer, PreemptiveTransition};

impl PreemptiveTransition {
    pub(in crate::engine_v2::resource) fn apply(
        &self,
        server: &mut PreemptiveServer,
    ) -> Result<(), EngineV2Error> {
        self.apply_direction(server, true)
    }

    // Staged transactional resource callers can explicitly reverse a preemptive-service edit.
    #[allow(dead_code)]
    pub(in crate::engine_v2::resource) fn revert(
        &self,
        server: &mut PreemptiveServer,
    ) -> Result<(), EngineV2Error> {
        self.apply_direction(server, false)
    }

    fn apply_direction(
        &self,
        server: &mut PreemptiveServer,
        forward: bool,
    ) -> Result<(), EngineV2Error> {
        let invariant = |message: &str| EngineV2Error::KernelInvariant {
            phase: "preemptive-plan",
            message: message.to_string(),
        };
        let expected_rate = if forward {
            self.rate_before
        } else {
            self.rate_after
        };
        let expected_now = if forward {
            self.now_before
        } else {
            self.now_after
        };
        let expected_running = if forward {
            self.running_before
        } else {
            self.running_after
        };
        let expected_boundary = if forward {
            self.next_boundary_before
        } else {
            self.next_boundary_after
        };
        if server.resource != self.resource
            || server.rate != expected_rate
            || server.now != expected_now
            || server.running != expected_running
            || server.next_boundary != expected_boundary
        {
            return Err(invariant("preemptive transition scalar endpoint diverged"));
        }
        for edit in &self.allocations {
            let expected = if forward { &edit.before } else { &edit.after };
            if server.allocations.get(&edit.allocation) != expected.as_ref() {
                return Err(invariant(
                    "preemptive transition allocation endpoint diverged",
                ));
            }
        }
        for edit in &self.pending_completions {
            let expected = if forward { edit.before } else { edit.after };
            if server.pending_completions.contains(&edit.allocation) != expected {
                return Err(invariant(
                    "preemptive transition completion endpoint diverged",
                ));
            }
        }
        for edit in &self.records {
            let expected = if forward { &edit.before } else { &edit.after };
            if server.records.get(&edit.instance) != expected.as_ref() {
                return Err(invariant("preemptive transition record endpoint diverged"));
            }
        }

        for edit in &self.allocations {
            let endpoint = if forward { &edit.after } else { &edit.before };
            match endpoint {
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
            let endpoint = if forward { edit.after } else { edit.before };
            if endpoint {
                server.pending_completions.insert(edit.allocation);
            } else {
                server.pending_completions.remove(&edit.allocation);
            }
        }
        for edit in &self.records {
            let endpoint = if forward { &edit.after } else { &edit.before };
            match endpoint {
                Some(record) => {
                    server.records.insert(edit.instance, record.clone());
                }
                None => {
                    server.records.remove(&edit.instance);
                }
            }
        }
        server.rate = if forward {
            self.rate_after
        } else {
            self.rate_before
        };
        server.running = if forward {
            self.running_after
        } else {
            self.running_before
        };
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
