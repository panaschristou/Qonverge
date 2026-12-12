use super::{
    AdmissionLifecycle, Allocation, EngineV2Error, InstanceId, StructuralBindingProvenance,
    StructuralLifecycleEdit, TransitionDelta,
};

pub(super) fn structural_binding_provenance(
    state: &super::super::SchedulerState,
    instance: InstanceId,
    lifecycle: &AdmissionLifecycle,
    guard: &super::super::AdmissionGuard,
    admitted: &[Allocation],
    running: &[Allocation],
) -> Result<Option<StructuralBindingProvenance>, EngineV2Error> {
    if state.structural_recurrence.lifecycle(instance).is_none() {
        return Ok(None);
    }

    let ownership = match lifecycle {
        AdmissionLifecycle::Acquire(_) => {
            let ownership_guard =
                guard
                    .ownership
                    .as_ref()
                    .ok_or_else(|| EngineV2Error::KernelInvariant {
                        phase: "dispatch",
                        message: "structural DQC acquire has no ownership guard".to_string(),
                    })?;
            if ownership_guard.expected.is_some() {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "dispatch",
                    message: "structural DQC acquire ownership guard is stale".to_string(),
                });
            }
            Some((ownership_guard.key.clone(), instance, admitted.to_vec()))
        }
        AdmissionLifecycle::Service | AdmissionLifecycle::Release => guard
            .ownership
            .as_ref()
            .and_then(|ownership_guard| ownership_guard.expected.as_ref())
            .map(|record| {
                (
                    record.key.clone(),
                    record.owner_instance,
                    record.allocations.clone(),
                )
            }),
    };

    let binding = match (running.is_empty(), ownership) {
        (true, None) => StructuralBindingProvenance::unbound(),
        (false, None) => StructuralBindingProvenance::direct(running.to_vec()),
        (true, Some((key, owner, allocations))) => {
            StructuralBindingProvenance::owned(key, owner, allocations)
        }
        (false, Some((key, owner, allocations))) => {
            StructuralBindingProvenance::composite(running.to_vec(), key, owner, allocations)
        }
    };
    Ok(Some(binding))
}

pub(super) fn append_structural_start(
    state: &super::super::SchedulerState,
    delta: &mut TransitionDelta,
    instance: InstanceId,
    binding: Option<StructuralBindingProvenance>,
) -> Result<(), EngineV2Error> {
    let Some(before) = state.structural_recurrence.lifecycle(instance).cloned() else {
        if binding.is_some() {
            return Err(EngineV2Error::KernelInvariant {
                phase: "dispatch",
                message: "structural binding has no lifecycle authority".to_string(),
            });
        }
        return Ok(());
    };
    let binding = binding.ok_or_else(|| EngineV2Error::KernelInvariant {
        phase: "dispatch",
        message: "structural lifecycle start omitted binding provenance".to_string(),
    })?;
    let after = before.start(binding)?;
    delta
        .structural_lifecycles
        .push(StructuralLifecycleEdit::replace(before, after)?);
    Ok(())
}
