#[cfg(test)]
use super::SCHEDULER_SIGNATURE_CALL_COUNT;
use super::{append_bytes, signature_len, SchedulerState};

impl SchedulerState {
    pub fn normalized_signature(&self) -> Vec<u8> {
        #[cfg(test)]
        SCHEDULER_SIGNATURE_CALL_COUNT.set(SCHEDULER_SIGNATURE_CALL_COUNT.get().saturating_add(1));
        let mut bytes = b"SCH4".to_vec();
        bytes.push(1);
        bytes.extend_from_slice(&self.now.raw().to_le_bytes());
        bytes.push(29);
        bytes.extend_from_slice(&self.next_instance.0.to_le_bytes());
        bytes.push(2);
        bytes.extend_from_slice(&self.next_sequence.0.to_le_bytes());
        bytes.push(17);
        bytes.extend_from_slice(&self.next_queue_sequence.0.to_le_bytes());
        bytes.push(3);
        bytes.extend_from_slice(&self.topology_epoch.to_le_bytes());
        bytes.push(4);
        self.events.append_signature(&mut bytes);
        bytes.push(5);
        self.program.append_signature(&mut bytes);
        bytes.push(28);
        self.qec.append_signature(&mut bytes);
        bytes.push(23);
        self.planning_authority.append_signature(&mut bytes);
        bytes.push(6);
        self.cursors.append_signature(&mut bytes);
        bytes.push(7);
        self.instances.append_signature(&mut bytes);
        bytes.push(24);
        self.structural_families.append_signature(&mut bytes);
        bytes.push(25);
        append_bytes(
            &mut bytes,
            &self.structural_recurrence.normalized_signature(),
        );
        bytes.push(26);
        self.structural_fallbacks.append_signature(&mut bytes);
        bytes.push(27);
        append_bytes(
            &mut bytes,
            &self.structural_sticky_bindings.normalized_signature(),
        );
        bytes.push(8);
        let resources = self.resources.normalized_signature();
        append_bytes(&mut bytes, &resources.0);
        bytes.push(9);
        append_bytes(&mut bytes, &self.policy.normalized_signature());
        bytes.push(10);
        self.ready.append_signature(&mut bytes);
        bytes.push(11);
        self.running.append_signature(&mut bytes);
        bytes.push(12);
        bytes.extend_from_slice(&signature_len(self.running_allocation_count).to_le_bytes());
        bytes.push(13);
        bytes.extend_from_slice(
            &u64::try_from(self.resource_bindings.len())
                .expect("binding count fits u64")
                .to_le_bytes(),
        );
        for (key, resource) in &self.resource_bindings {
            bytes.extend_from_slice(&key.job.0.to_le_bytes());
            key.scope.append_signature(&mut bytes);
            append_bytes(&mut bytes, key.base.as_bytes());
            bytes.extend_from_slice(&resource.0.to_le_bytes());
        }
        bytes.push(14);
        bytes.extend_from_slice(&signature_len(self.instance_bindings.len()).to_le_bytes());
        for (instance, resource) in &self.instance_bindings {
            bytes.extend_from_slice(&instance.0.to_le_bytes());
            bytes.extend_from_slice(&resource.0.to_le_bytes());
        }
        bytes.push(15);
        self.ownerships.append_signature(&mut bytes);
        bytes.push(16);
        bytes.extend_from_slice(&signature_len(self.ownership_allocation_count).to_le_bytes());
        bytes.push(18);
        self.batch_formations.append_signature(&mut bytes);
        bytes.push(19);
        self.batch_completion_anchors.append_signature(&mut bytes);
        bytes.push(20);
        self.batch_completion_issuances.append_signature(&mut bytes);
        bytes.push(21);
        self.batch_completion_dependencies
            .append_signature(&mut bytes);
        bytes.push(22);
        bytes.extend_from_slice(&self.random_seed_authority.to_le_bytes());
        bytes
    }

    pub fn diagnostics_signature(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        self.diagnostics.append_signature(&mut bytes);
        bytes
    }
}
