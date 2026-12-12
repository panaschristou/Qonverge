use crate::engine_v2::foundation::{DurationTick, EngineV2Error, ResourceId, TemplateId};
use crate::engine_v2::qec::QecProfile;
use crate::engine_v2::resource::{
    CandidateClass, CapacityVector, ResourceClass, ResourceDemand, WorkAmount,
};

use super::super::{NodeTemplate, OperationScheduling, OperationTemplate, ResourceEligibility};

pub(super) fn decoder_in_flight(
    profile: &QecProfile,
    window_count: u64,
) -> Result<u32, EngineV2Error> {
    u32::try_from(u64::from(profile.parallel_windows).min(window_count))
        .map_err(|_| EngineV2Error::IdentityOverflow("QEC decoder in-flight bound"))
}

pub(super) fn apply_in_flight(profile: &QecProfile) -> Result<u32, EngineV2Error> {
    let required = profile
        .window
        .commit_delay_rounds
        .checked_add(1)
        .ok_or(EngineV2Error::IdentityOverflow("QEC apply in-flight bound"))?
        .min(profile.rounds);
    u32::try_from(required)
        .map_err(|_| EngineV2Error::IdentityOverflow("QEC apply in-flight bound"))
}

pub(super) fn reserve_template_ids(
    next: u32,
    count: usize,
) -> Result<(Vec<TemplateId>, u32), EngineV2Error> {
    let count = u32::try_from(count).map_err(|_| EngineV2Error::IdentityOverflow("template"))?;
    let end = next
        .checked_add(count)
        .ok_or(EngineV2Error::IdentityOverflow("template"))?;
    Ok(((next..end).map(TemplateId).collect(), end))
}

pub(super) fn operation(
    name: &'static str,
    duration: DurationTick,
    resource: ResourceId,
    class: ResourceClass,
) -> NodeTemplate {
    let work = u128::try_from(duration.raw()).expect("DurationTick is nonnegative");
    NodeTemplate::Operation(
        OperationTemplate::new(name, WorkAmount::new(work)).with_scheduling(OperationScheduling {
            demands: vec![ResourceDemand::new(
                resource,
                CapacityVector::new(1, 0, 0, 0, 0),
            )],
            eligibility: ResourceEligibility::Exact(resource),
            duration,
            resource: class,
            class: CandidateClass::Regular,
            task_device_workload: duration,
            ..OperationScheduling::default()
        }),
    )
}

pub(super) fn controller_operation(
    name: &'static str,
    duration: DurationTick,
    resource: ResourceId,
) -> NodeTemplate {
    operation(name, duration, resource, ResourceClass::DqcCtrl)
}

pub(super) fn decode_operation(
    name: &'static str,
    duration: DurationTick,
    resource: ResourceId,
    class: ResourceClass,
) -> NodeTemplate {
    operation(name, duration, resource, class)
}
