use super::{
    delta_invariant, EngineV2Error, InstanceId, InstanceStatus, JobId, LogicalOpId, NodeTemplate,
    ResourceBindingKey, ResourceEligibility, ResourceId, RuntimeInstance, SchedulerState,
    TemplateId, TransitionDelta, WorkAmount,
};

impl SchedulerState {
    fn cached_program_reachability(&self, job: JobId, template: TemplateId) -> Option<bool> {
        let revision = self.program.revision();
        if self.validated_program_revision != Some(revision) {
            return None;
        }
        self.validated_program_reachability
            .as_ref()?
            .contains(revision, job, template)
    }

    fn ensure_executable_template_reachable(
        &self,
        job: JobId,
        template: TemplateId,
    ) -> Result<(), EngineV2Error> {
        match self.cached_program_reachability(job, template) {
            Some(true) => Ok(()),
            Some(false) => Err(EngineV2Error::ModelValidation(format!(
                "template {} is not reachable from job {}",
                template.0, job.0
            ))),
            None => self
                .program
                .executable_work_for_job(job, template)
                .map(|_| ()),
        }
    }

    fn executable_work_for_runtime(
        &self,
        instance: &RuntimeInstance,
    ) -> Result<WorkAmount, EngineV2Error> {
        match self.cached_program_reachability(instance.identity.job, instance.template) {
            Some(true) => self.program.executable_work_at_validated_template(
                instance.template,
                instance.identity.iteration,
            ),
            Some(false) => Err(EngineV2Error::ModelValidation(format!(
                "template {} is not reachable from job {}",
                instance.template.0, instance.identity.job.0
            ))),
            None => self.program.executable_work_for_job_at(
                instance.identity.job,
                instance.template,
                instance.identity.iteration,
            ),
        }
    }

    pub(super) fn validate_resource_binding(
        &self,
        key: &ResourceBindingKey,
        resource: ResourceId,
    ) -> Result<(), EngineV2Error> {
        self.validate_resource_binding_contract(key, resource)?;
        if !self.instances.0.values().any(|instance| {
            self.runtime_owns_sticky_binding(
                instance,
                self.instance_bindings.get(&instance.id).copied(),
                key,
                resource,
            )
        }) {
            return Err(delta_invariant(
                "sticky resource binding has no matching materialized runtime owner",
            ));
        }
        Ok(())
    }

    pub(super) fn validate_resource_binding_contract(
        &self,
        key: &ResourceBindingKey,
        resource: ResourceId,
    ) -> Result<(), EngineV2Error> {
        if key.base.is_empty() || !self.resources.contains(resource) {
            return Err(delta_invariant(
                "sticky resource binding is empty or references an unknown resource",
            ));
        }
        let candidates = self
            .program
            .sticky_same_base_candidates(key.job, &key.base)?;
        if !candidates.contains(&resource) {
            return Err(delta_invariant(
                "sticky resource binding is outside its exact candidate set",
            ));
        }
        Ok(())
    }

    pub(crate) fn runtime_owns_sticky_binding(
        &self,
        instance: &RuntimeInstance,
        concrete_binding: Option<ResourceId>,
        key: &ResourceBindingKey,
        resource: ResourceId,
    ) -> bool {
        if !key.matches_identity(&instance.identity) {
            return false;
        }
        let Ok(eligibility) = self.runtime_resource_eligibility(instance) else {
            return false;
        };
        let contract_matches = matches!(
            &eligibility,
            ResourceEligibility::SameBase {
                base,
                candidates,
                sticky: true,
            } if base == &key.base && candidates.contains(&resource)
        );
        if !contract_matches {
            return false;
        }
        match instance.status {
            InstanceStatus::Queued | InstanceStatus::Running => concrete_binding == Some(resource),
            InstanceStatus::Completed => concrete_binding.is_none(),
            InstanceStatus::Ready
            | InstanceStatus::Blocked
            | InstanceStatus::Cancelled
            | InstanceStatus::Failed => false,
        }
    }

    pub(super) fn runtime_resource_eligibility(
        &self,
        instance: &RuntimeInstance,
    ) -> Result<ResourceEligibility, EngineV2Error> {
        self.ensure_executable_template_reachable(instance.identity.job, instance.template)?;
        match self.program.template(instance.template)? {
            NodeTemplate::Operation(operation) => Ok(operation.scheduling.eligibility.clone()),
            NodeTemplate::Acquire(_) => self.program.acquire_eligibility(instance.template),
            _ => Err(EngineV2Error::ModelValidation(
                "runtime endpoint has no resource eligibility".to_string(),
            )),
        }
    }

    pub(super) fn validate_resource_binding_creation_delta(
        &self,
        delta: &TransitionDelta,
    ) -> Result<(), EngineV2Error> {
        for binding in &delta.resource_bindings {
            let resource = binding.after.ok_or_else(|| {
                delta_invariant("sticky resource binding creation has no resource")
            })?;
            self.validate_resource_binding_contract(&binding.key, resource)?;
            let owner = delta.instances.iter().find_map(|edit| {
                let before = edit.before.as_ref()?;
                let after = edit.after.as_ref()?;
                if before.status != InstanceStatus::Ready
                    || after.status != InstanceStatus::Queued
                    || !binding.key.matches_identity(&before.identity)
                {
                    return None;
                }
                let eligibility = self.runtime_resource_eligibility(before).ok()?;
                match &eligibility {
                    ResourceEligibility::SameBase {
                        base,
                        candidates,
                        sticky: true,
                    } if base == &binding.key.base => Some((edit.instance, candidates.clone())),
                    _ => None,
                }
            });
            let Some((instance, candidates)) = owner else {
                return Err(delta_invariant(
                    "sticky resource binding creation has no reachable sticky enqueue owner",
                ));
            };
            if !candidates.contains(&resource)
                || !delta.instance_bindings.iter().any(|edit| {
                    edit.instance == instance
                        && edit.before.is_none()
                        && edit.after == Some(resource)
                })
            {
                return Err(delta_invariant(
                    "sticky resource binding creation disagrees with its concrete enqueue binding",
                ));
            }
        }
        Ok(())
    }

    pub(super) fn validate_runtime_instance(
        &self,
        key: InstanceId,
        instance: &RuntimeInstance,
    ) -> Result<(), EngineV2Error> {
        if instance.id != key || !instance.has_canonical_identity() {
            return Err(delta_invariant(
                "runtime instance has a noncanonical lifecycle identity",
            ));
        }
        self.program.template(instance.template)?;
        let work = self.executable_work_for_runtime(instance)?;
        let expected_work = if instance.status == InstanceStatus::Completed {
            WorkAmount::ZERO
        } else {
            work
        };
        if instance.remaining_work != expected_work {
            return Err(delta_invariant(
                "runtime instance work diverges from its lifecycle owner",
            ));
        }
        Ok(())
    }

    pub(super) fn validate_instance_binding(
        &self,
        instance: &RuntimeInstance,
        binding: Option<ResourceId>,
        sticky_binding: impl Fn(&LogicalOpId, &str) -> Option<ResourceId>,
    ) -> Result<(), EngineV2Error> {
        let template = match self.program.template(instance.template) {
            Ok(template) => template,
            Err(_) if binding.is_none() => return Ok(()),
            Err(error) => return Err(error),
        };
        let eligibility = match template {
            NodeTemplate::Operation(operation) => operation.scheduling.eligibility.clone(),
            NodeTemplate::Acquire(_) => self.program.acquire_eligibility(instance.template)?,
            _ => {
                if binding.is_some() {
                    return Err(delta_invariant(
                        "instance binding targets an ineligible template",
                    ));
                }
                return Ok(());
            }
        };
        let ResourceEligibility::SameBase {
            base,
            candidates,
            sticky,
        } = &eligibility
        else {
            if binding.is_some() {
                return Err(delta_invariant(
                    "instance binding targets an operation without same-base eligibility",
                ));
            }
            return Ok(());
        };
        self.ensure_executable_template_reachable(instance.identity.job, instance.template)?;
        let active = matches!(
            instance.status,
            InstanceStatus::Queued | InstanceStatus::Running
        );
        if active && binding.is_none() {
            return Err(delta_invariant(
                "active same-base instance has no concrete resource binding",
            ));
        }
        if !active && binding.is_some() {
            return Err(delta_invariant(
                "inactive same-base instance retains a concrete resource binding",
            ));
        }
        let Some(resource) = binding else {
            return Ok(());
        };
        if !candidates.contains(&resource) || !self.resources.contains(resource) {
            return Err(delta_invariant(
                "instance binding is outside its exact candidate set",
            ));
        }
        if *sticky && sticky_binding(&instance.identity, base) != Some(resource) {
            return Err(delta_invariant(
                "sticky instance binding disagrees with its job/base binding",
            ));
        }
        Ok(())
    }
}
