use super::{BatchServer, BatchTransition, EngineV2Error};

impl BatchTransition {
    pub(in crate::engine_v2::resource) fn apply(
        &self,
        server: &mut BatchServer,
    ) -> Result<(), EngineV2Error> {
        let invariant = |message: &str| EngineV2Error::KernelInvariant {
            phase: "batch-plan",
            message: message.to_string(),
        };
        if server.discipline != self.discipline
            || server.now != self.now_before
            || server.next_boundary != self.next_boundary_before
            || server.next_batch != self.next_batch_before
        {
            return Err(invariant("batch transition scalar endpoint diverged"));
        }
        for edit in &self.queue {
            match edit.before_position {
                Some(position) if server.queue.get(position) == Some(&edit.allocation) => {}
                Some(_) => return Err(invariant("batch transition queue position diverged")),
                None if server.queue.contains(&edit.allocation) => {
                    return Err(invariant("batch transition queue insertion already exists"));
                }
                None => {}
            }
        }
        for edit in &self.records {
            if server.records.get(&edit.allocation).cloned() != edit.before {
                return Err(invariant("batch transition member endpoint diverged"));
            }
        }
        for edit in &self.issued_timeouts {
            if server.issued_timeouts.contains(&edit.timeout) != edit.before {
                return Err(invariant("batch transition timeout endpoint diverged"));
            }
        }
        for edit in &self.active_receipts {
            if server.active_receipts.get(&edit.batch).cloned() != edit.before {
                return Err(invariant("batch transition receipt endpoint diverged"));
            }
        }
        for edit in &self.formation_witnesses {
            if server.formation_witnesses.get(&edit.batch).cloned() != edit.before {
                return Err(invariant("batch transition witness endpoint diverged"));
            }
        }
        for edit in &self.completion_anchors {
            if server.completion_anchors.get(&edit.batch).cloned() != edit.before {
                return Err(invariant("batch transition anchor endpoint diverged"));
            }
        }

        let mut removals = self
            .queue
            .iter()
            .filter_map(|edit| {
                edit.before_position
                    .map(|position| (position, edit.allocation))
            })
            .collect::<Vec<_>>();
        removals.sort_by_key(|(position, _)| std::cmp::Reverse(*position));
        for (position, _) in removals {
            server.queue.remove(position);
        }
        let mut insertions = self
            .queue
            .iter()
            .filter_map(|edit| {
                edit.after_position
                    .map(|position| (position, edit.allocation))
            })
            .collect::<Vec<_>>();
        insertions.sort_by_key(|(position, _)| *position);
        for (position, allocation) in insertions {
            server.queue.insert(position, allocation);
        }
        for edit in &self.records {
            match &edit.after {
                Some(record) => {
                    server.records.insert(edit.allocation, record.clone());
                }
                None => {
                    server.records.remove(&edit.allocation);
                }
            }
        }
        for edit in &self.issued_timeouts {
            if edit.after {
                server.issued_timeouts.insert(edit.timeout);
            } else {
                server.issued_timeouts.remove(&edit.timeout);
            }
        }
        for edit in &self.active_receipts {
            if let Some(before) = &edit.before {
                for member in &before.members {
                    server.active_member_batches.remove(&member.allocation);
                }
            }
            match &edit.after {
                Some(receipt) => {
                    for member in &receipt.members {
                        server
                            .active_member_batches
                            .insert(member.allocation, edit.batch);
                    }
                    server.active_receipts.insert(edit.batch, receipt.clone());
                }
                None => {
                    server.active_receipts.remove(&edit.batch);
                }
            }
        }
        for edit in &self.formation_witnesses {
            match &edit.after {
                Some(witness) => {
                    server
                        .formation_witnesses
                        .insert(edit.batch, witness.clone());
                }
                None => {
                    server.formation_witnesses.remove(&edit.batch);
                }
            }
        }
        for edit in &self.completion_anchors {
            match &edit.after {
                Some(anchor) => {
                    server.completion_anchors.insert(edit.batch, anchor.clone());
                }
                None => {
                    server.completion_anchors.remove(&edit.batch);
                }
            }
        }
        server.next_boundary = self.next_boundary_after;
        server.next_batch = self.next_batch_after;
        server.now = self.now_after;
        Ok(())
    }
}
