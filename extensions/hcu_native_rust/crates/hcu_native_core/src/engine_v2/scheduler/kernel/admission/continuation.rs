use super::super::journal::AdmissionEpochContinuationProof;
use super::{
    admission_order_invariant, AdmissionCandidate, AdmissionOrder, EngineV2Error, SchedulerState,
};

impl AdmissionOrder {
    /// Retains the ranked admission epoch after a same-tick scalar lifecycle.
    ///
    /// The continuation is fail-closed. It consumes the existing candidate
    /// authority only when the selected ready endpoint is gone, the program,
    /// time, policy, every surviving ready/runtime endpoint, QEC gate, and
    /// ownership-continuation bit are still exact, and the policy remains in
    /// the same certified rank regime. Any richer transition rebuilds the
    /// canonical order.
    pub(in crate::engine_v2::scheduler::kernel) fn try_record_quiescent_start(
        &mut self,
        state: &SchedulerState,
        selected: &AdmissionCandidate,
        proof: Option<&AdmissionEpochContinuationProof>,
    ) -> Result<bool, EngineV2Error> {
        let Some(proof) = proof else {
            return Ok(false);
        };
        if state.now != self.planned_at
            || state.policy != self.policy
            || !state.program.shares_canonical_storage_with(&self.program)
            || !self.live.contains(&selected.candidate.instance)
            || state.ready.0.contains_key(&selected.candidate.instance)
            || !proof.validates(
                selected.candidate.instance,
                &self.scheduler_choice_authority.frontier,
                self.scheduler_choice_authority.frontier_generation,
                self.scheduler_choice_authority.next_sequence,
                self.scheduler_choice_authority.next_queue_sequence,
                self.ready_population_len,
                state,
            )
        {
            return Ok(false);
        }
        let Some(expected_ready_population_len) = self.ready_population_len.checked_sub(1) else {
            return Ok(false);
        };
        if state.ready.0.len() != expected_ready_population_len {
            return Ok(false);
        }

        for job in proof.qec_jobs() {
            let Some(instances) = self.storage.qec_ready_by_job.get(job) else {
                continue;
            };
            for instance_id in instances {
                if *instance_id == selected.candidate.instance {
                    continue;
                }
                #[cfg(test)]
                if super::telemetry::admission_order_transition_profile_tracking_enabled() {
                    ADMISSION_EPOCH_SURVIVOR_VALIDATIONS.with(|validations| {
                        validations.set(
                            validations
                                .get()
                                .checked_add(1)
                                .expect("admission-epoch survivor validation count overflowed"),
                        );
                    });
                }
                let Some(ready) = state.ready.0.get(instance_id) else {
                    return Ok(false);
                };
                let runtime = state
                    .instances
                    .0
                    .get(instance_id)
                    .ok_or(EngineV2Error::UnknownInstance(instance_id.0))?;
                if runtime.identity.job != *job
                    || state.program.qec_phase(runtime.template).is_none()
                {
                    return Ok(false);
                }
                let phase_ready = state.qec.phase_ready(&state.program, &runtime.identity)?;
                if phase_ready != self.live.contains(instance_id) {
                    return Ok(false);
                }
                if ready.instance != *instance_id {
                    return Ok(false);
                }
            }
        }

        self.live
            .len()
            .checked_sub(1)
            .ok_or_else(|| admission_order_invariant("admission-order liveness underflowed"))?;

        if !self.live.remove(&selected.candidate.instance) {
            return Ok(false);
        }
        let remove_qec_job =
            if let Some(instances) = self.storage.qec_ready_by_job.get_mut(&selected.job) {
                if let Some(index) = instances
                    .iter()
                    .position(|instance| *instance == selected.candidate.instance)
                {
                    instances.remove(index);
                }
                instances.is_empty()
            } else {
                false
            };
        if remove_qec_job {
            self.storage.qec_ready_by_job.remove(&selected.job);
        }
        self.population
            .remove_candidate(state.now, &selected.candidate)?;
        self.ready_population_len = expected_ready_population_len;
        self.scheduler_choice_authority =
            super::super::PreparedSchedulerChoiceAuthority::new(state);
        let context = state
            .policy
            .context_with_population(state.now, self.population.snapshot());
        Ok(context.rank_regime() == self.rank_regime)
    }
}

#[cfg(test)]
thread_local! {
    static ADMISSION_ORDER_CONTINUATION_CONTROL: std::cell::Cell<bool> =
        std::cell::Cell::new(
            std::env::var_os("HYBRIDQC_TEST_ADMISSION_EPOCH_CONTINUATION_ABLATION")
                .is_some_and(|value| value == "1"),
        );
    static ADMISSION_EPOCH_SURVIVOR_VALIDATIONS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(in crate::engine_v2::scheduler::kernel) fn admission_order_continuation_control_enabled() -> bool
{
    ADMISSION_ORDER_CONTINUATION_CONTROL.get()
}

#[cfg(test)]
pub(in crate::engine_v2) fn set_admission_order_continuation_control_for_test(enabled: bool) {
    ADMISSION_ORDER_CONTINUATION_CONTROL.set(enabled);
}

#[cfg(test)]
pub(in crate::engine_v2) fn reset_admission_epoch_survivor_validations_for_test() {
    ADMISSION_EPOCH_SURVIVOR_VALIDATIONS.set(0);
}

#[cfg(test)]
pub(in crate::engine_v2) fn admission_epoch_survivor_validations_for_test() -> u64 {
    ADMISSION_EPOCH_SURVIVOR_VALIDATIONS.get()
}

#[cfg(test)]
pub(in crate::engine_v2) fn admission_epoch_continuation_accepts_for_test(
    before: &SchedulerState,
    after: &SchedulerState,
    selected: super::InstanceId,
    qec_jobs: &[super::JobId],
) -> Result<bool, EngineV2Error> {
    let mut order = AdmissionOrder::new(before)?;
    let candidate = order
        .ranked_entries()
        .find_map(|(candidate, _)| {
            (candidate.candidate.instance == selected).then(|| candidate.clone())
        })
        .ok_or_else(|| admission_order_invariant("test selected candidate is not ranked"))?;
    let checkpoint = super::super::journal::AdmissionEpochCheckpoint::capture(
        0,
        before.program.revision(),
        before,
    );
    let proof = super::super::journal::AdmissionEpochContinuationProof::new(
        selected,
        checkpoint,
        after,
        qec_jobs.iter().copied().collect(),
    );
    order.try_record_quiescent_start(after, &candidate, Some(&proof))
}
