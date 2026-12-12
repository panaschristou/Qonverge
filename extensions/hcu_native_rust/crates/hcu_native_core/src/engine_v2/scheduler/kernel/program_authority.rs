#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};

use super::super::{
    DqcOwnershipLifecycle, EngineV2Error, NodeTemplate, Program, ResourceClass, SchedulerState,
    TemplateId,
};
#[cfg(test)]
use super::super::{PlanningAuthority, ResourceEligibility};
use super::prepared_admission_invariant;

#[cfg(not(test))]
pub(super) struct PreparedProgramAuthority {
    shared: Program,
}

#[cfg(test)]
pub(super) struct PreparedProgramAuthority {
    shared: Option<Program>,
    legacy: Option<LegacyPreparedProgramAuthority>,
}

#[cfg(test)]
pub(super) struct LegacyPreparedProgramAuthority {
    revision: u64,
    template: NodeTemplate,
    lifecycle: Option<DqcOwnershipLifecycle>,
    acquire_eligibility: Option<ResourceEligibility>,
    planning_authority: Option<PlanningAuthority>,
}

#[cfg(test)]
static LEGACY_PREPARED_PROGRAM_AUTHORITY_CONTROL: AtomicBool = AtomicBool::new(false);

impl PreparedProgramAuthority {
    pub(super) fn capture(
        state: &SchedulerState,
        template: TemplateId,
    ) -> Result<Self, EngineV2Error> {
        #[cfg(test)]
        if LEGACY_PREPARED_PROGRAM_AUTHORITY_CONTROL.load(Ordering::Relaxed) {
            let template_snapshot = state.program.template(template)?.clone();
            let lifecycle =
                prepared_program_lifecycle(&state.program, template, &template_snapshot)?.cloned();
            let acquire_eligibility = matches!(&template_snapshot, NodeTemplate::Acquire(_))
                .then(|| state.program.acquire_eligibility(template))
                .transpose()?;
            return Ok(Self {
                shared: None,
                legacy: Some(LegacyPreparedProgramAuthority {
                    revision: state.program.revision(),
                    template: template_snapshot,
                    lifecycle,
                    acquire_eligibility,
                    planning_authority: state.program.planning_authority_binding().cloned(),
                }),
            });
        }

        let program = state.program.clone();
        let template_snapshot = program.template(template)?;
        prepared_program_lifecycle(&program, template, template_snapshot)?;
        if matches!(template_snapshot, NodeTemplate::Acquire(_)) {
            program.acquire_eligibility(template)?;
        }
        Ok(Self {
            shared: {
                #[cfg(not(test))]
                {
                    program
                }
                #[cfg(test)]
                {
                    Some(program)
                }
            },
            #[cfg(test)]
            legacy: None,
        })
    }

    fn shared(&self) -> Option<&Program> {
        #[cfg(not(test))]
        {
            Some(&self.shared)
        }
        #[cfg(test)]
        {
            self.shared.as_ref()
        }
    }

    pub(super) fn revision(&self) -> u64 {
        if let Some(program) = self.shared() {
            return program.revision();
        }
        #[cfg(test)]
        if let Some(authority) = &self.legacy {
            return authority.revision;
        }
        unreachable!("prepared program authority has exactly one representation")
    }

    pub(super) fn template_snapshot(&self, template: TemplateId) -> &NodeTemplate {
        if let Some(program) = self.shared() {
            return program
                .template(template)
                .expect("prepared admission program authority retained its template");
        }
        #[cfg(test)]
        if let Some(authority) = &self.legacy {
            return &authority.template;
        }
        unreachable!("prepared program authority has exactly one representation")
    }

    pub(super) fn lifecycle_snapshot(
        &self,
        template: TemplateId,
    ) -> Option<&DqcOwnershipLifecycle> {
        if let Some(program) = self.shared() {
            return prepared_program_lifecycle(program, template, self.template_snapshot(template))
                .expect("prepared admission program authority retained its lifecycle");
        }
        #[cfg(test)]
        if let Some(authority) = &self.legacy {
            return authority.lifecycle.as_ref();
        }
        unreachable!("prepared program authority has exactly one representation")
    }

    pub(super) fn validate_cold(
        &self,
        current: &Program,
        template: TemplateId,
    ) -> Result<(), EngineV2Error> {
        if self
            .shared()
            .is_some_and(|snapshot| current.shares_canonical_storage_with(snapshot))
        {
            return Ok(());
        }
        if current.template(template).ok() != Some(self.template_snapshot(template)) {
            return Err(prepared_admission_invariant(
                "prepared admission template authority is stale",
            ));
        }
        let lifecycle_snapshot = self.lifecycle_snapshot(template);
        let current_lifecycle =
            lifecycle_snapshot.and_then(|_| current.dqc_lifecycle(template).ok());
        if current_lifecycle != lifecycle_snapshot {
            return Err(prepared_admission_invariant(
                "prepared admission lifecycle authority is stale",
            ));
        }
        if let Some(snapshot) = self.shared() {
            let acquire_eligibility_snapshot =
                matches!(self.template_snapshot(template), NodeTemplate::Acquire(_))
                    .then(|| snapshot.acquire_eligibility(template))
                    .transpose()?;
            let current_acquire_eligibility = acquire_eligibility_snapshot
                .as_ref()
                .and_then(|_| current.acquire_eligibility(template).ok());
            if current_acquire_eligibility.as_ref() != acquire_eligibility_snapshot.as_ref() {
                return Err(prepared_admission_invariant(
                    "prepared admission acquire eligibility is stale",
                ));
            }
            if current.planning_authority_binding() != snapshot.planning_authority_binding() {
                return Err(prepared_admission_invariant(
                    "prepared admission planning authority is stale",
                ));
            }
            return Ok(());
        }
        #[cfg(test)]
        if let Some(authority) = &self.legacy {
            let current_acquire_eligibility = authority
                .acquire_eligibility
                .as_ref()
                .and_then(|_| current.acquire_eligibility(template).ok());
            if current_acquire_eligibility.as_ref() != authority.acquire_eligibility.as_ref() {
                return Err(prepared_admission_invariant(
                    "prepared admission acquire eligibility is stale",
                ));
            }
            if current.planning_authority_binding() != authority.planning_authority.as_ref() {
                return Err(prepared_admission_invariant(
                    "prepared admission planning authority is stale",
                ));
            }
            return Ok(());
        }
        unreachable!("prepared program authority has exactly one representation")
    }
}

fn prepared_program_lifecycle<'a>(
    program: &'a Program,
    template: TemplateId,
    template_snapshot: &NodeTemplate,
) -> Result<Option<&'a DqcOwnershipLifecycle>, EngineV2Error> {
    match template_snapshot {
        NodeTemplate::Acquire(_) | NodeTemplate::Release(_) => {
            program.dqc_lifecycle(template).map(Some)
        }
        NodeTemplate::Operation(operation)
            if operation.scheduling.resource == ResourceClass::Dqc
                && operation.scheduling.demands.is_empty() =>
        {
            program.dqc_lifecycle(template).map(Some)
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
pub(in crate::engine_v2) fn set_legacy_prepared_program_authority_control_for_test(enabled: bool) {
    LEGACY_PREPARED_PROGRAM_AUTHORITY_CONTROL.store(enabled, Ordering::Relaxed);
}
