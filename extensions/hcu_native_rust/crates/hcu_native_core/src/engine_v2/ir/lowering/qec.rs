use super::{
    increment_resource, resource_class, BTreeSet, BufferOverflowPolicy, DeviceProfile,
    DqcSourceSegment, EngineV2Error, NativeConfig, NativeJobSpec, ProfileCatalog, QecBinding,
    QecBufferBinding, QecProfile, ResourceCatalog, ResourceId, TaskSourceContract, Value,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct QecBufferResources {
    pub(super) syndrome: ResourceId,
    pub(super) feedback: ResourceId,
    pub(super) capacity: u64,
}

pub(super) fn qec_enabled(profiles: &ProfileCatalog) -> bool {
    profiles
        .runtime
        .get("qec")
        .and_then(|qec| qec.get("enabled"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

fn qec_buffer_capacity(profiles: &ProfileCatalog) -> Result<Option<u64>, EngineV2Error> {
    if !qec_enabled(profiles) {
        return Ok(None);
    }
    let backlog = profiles
        .runtime
        .get("qec")
        .and_then(|qec| qec.get("backlog_limit"))
        .and_then(Value::as_i64)
        .unwrap_or(0);
    if backlog < 0 {
        return Err(EngineV2Error::ModelValidation(
            "runtime.qec.backlog_limit must be nonnegative".to_string(),
        ));
    }
    if backlog == 0 {
        return Ok(None);
    }
    let capacity = u64::try_from(backlog)
        .map_err(|_| EngineV2Error::IdentityOverflow("QEC buffer capacity"))?
        .checked_add(1)
        .ok_or(EngineV2Error::IdentityOverflow("QEC buffer capacity"))?;
    Ok(Some(capacity))
}

pub(super) fn next_unallocated_resource(
    resources: &ResourceCatalog,
) -> Result<ResourceId, EngineV2Error> {
    let max = resources
        .resource_ids()
        .map(|resource| resource.0)
        .max()
        .unwrap_or(0);
    max.checked_add(1)
        .map(ResourceId)
        .ok_or(EngineV2Error::IdentityOverflow("synthetic resource"))
}

pub(super) fn allocate_qec_buffer_resources(
    profiles: &ProfileCatalog,
    resources: &mut ResourceCatalog,
    next: &mut ResourceId,
) -> Result<Option<QecBufferResources>, EngineV2Error> {
    let Some(capacity) = qec_buffer_capacity(profiles)? else {
        return Ok(None);
    };
    let syndrome = *next;
    let feedback = increment_resource(syndrome)?;
    let after = increment_resource(feedback)?;
    let physical_capacity = usize::try_from(capacity)
        .map_err(|_| EngineV2Error::IdentityOverflow("QEC buffer capacity"))?;
    resources.insert_buffer(
        syndrome,
        physical_capacity,
        BufferOverflowPolicy::Backpressure,
    )?;
    resources.insert_buffer(
        feedback,
        physical_capacity,
        BufferOverflowPolicy::Backpressure,
    )?;
    *next = after;
    Ok(Some(QecBufferResources {
        syndrome,
        feedback,
        capacity,
    }))
}

pub(super) fn lower_qec_profile(
    config: &NativeConfig,
    native_job: &NativeJobSpec,
    source_ordinal: usize,
    source: &TaskSourceContract,
    profiles: &ProfileCatalog,
    buffers: Option<QecBufferResources>,
) -> Result<QecProfile, EngineV2Error> {
    let controller = qec_controller(native_job, source_ordinal, source, profiles)?;
    let decoder = qec_decoder(config, controller, profiles)?;
    let controller_profile = profile_for_resource(profiles, controller)?;
    let decoder_profile = profile_for_resource(profiles, decoder)?;
    let mut binding = QecBinding::new(
        controller,
        controller_profile.source_id.clone(),
        decoder,
        decoder_profile.source_id.clone(),
        resource_class(&decoder_profile.base),
    );
    if let Some(buffers) = buffers {
        binding = binding.with_buffers(
            QecBufferBinding::new(buffers.syndrome, buffers.capacity),
            QecBufferBinding::new(buffers.feedback, buffers.capacity),
        );
    }
    QecProfile::from_native_interval(config, native_job, binding, source.duration, source_ordinal)
}

pub(super) fn qec_replaces_flat_stage_source(
    qec_is_enabled: bool,
    source_index: usize,
    source: &TaskSourceContract,
    segments: &[DqcSourceSegment],
) -> bool {
    qec_is_enabled
        && source.stage.starts_with("QEC_")
        && segments
            .iter()
            .any(|segment| segment.start < source_index && source_index <= segment.end)
}

fn qec_controller(
    job: &NativeJobSpec,
    source_ordinal: usize,
    source: &TaskSourceContract,
    profiles: &ProfileCatalog,
) -> Result<ResourceId, EngineV2Error> {
    let future_readout = job
        .tasks
        .iter()
        .skip(source_ordinal.saturating_add(1))
        .find(|task| task.stage == "DQC_CTRL_READOUT")
        .map(|task| task.device.as_str());
    let metadata_controller = job
        .meta
        .get("dqc_ctrl_node")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty());
    for candidate in future_readout
        .into_iter()
        .chain(metadata_controller)
        .chain(devices_with_base(profiles, "DQC_CTRL"))
        .chain(std::iter::once(source.device.as_str()))
    {
        if let Some(device) = profiles.devices.get(candidate) {
            return Ok(device.resource);
        }
    }
    Err(EngineV2Error::ModelValidation(format!(
        "job {} DQC source {} has no controller resource",
        source.job.0, source.template.0
    )))
}

fn qec_decoder(
    config: &NativeConfig,
    controller: ResourceId,
    profiles: &ProfileCatalog,
) -> Result<ResourceId, EngineV2Error> {
    let qec = &config.runtime.qec;
    let configured = qec.decode_device.trim();
    let dedicated = qec.compute_mode.trim().eq_ignore_ascii_case("dedicated");
    let mut preferred = Vec::new();
    if dedicated {
        preferred.extend(
            devices_with_base(profiles, "QEC_DEDICATED")
                .filter_map(|name| profiles.devices.get(name).map(|device| device.resource)),
        );
        if preferred.is_empty() {
            return Err(EngineV2Error::ModelValidation(
                "dedicated QEC compute mode requires a QEC_DEDICATED resource".to_string(),
            ));
        }
    } else if configured.eq_ignore_ascii_case("DQC_CTRL") {
        preferred.push(controller);
    } else if !configured.is_empty() {
        preferred.extend(resolve_devices(profiles, configured));
        if preferred.is_empty() {
            return Err(EngineV2Error::ModelValidation(format!(
                "runtime.qec.decode_device {configured:?} names no graph resource or base"
            )));
        }
    }

    let strict = dedicated || !configured.is_empty();
    if !strict {
        preferred.extend(resolve_devices(profiles, "GPU"));
        preferred.extend(resolve_devices(profiles, "CPU"));
        preferred.push(controller);
    }
    preferred.dedup();
    let selected = preferred.into_iter().find(|candidate| {
        profile_for_resource(profiles, *candidate).is_ok()
            && bidirectionally_reachable(profiles, controller, *candidate)
    });
    selected.ok_or_else(|| {
        EngineV2Error::ModelValidation(format!(
            "QEC controller {} has no bidirectionally reachable decoder",
            controller.0
        ))
    })
}

fn resolve_devices(profiles: &ProfileCatalog, exact_or_base: &str) -> Vec<ResourceId> {
    if let Some(device) = profiles.devices.get(exact_or_base) {
        return vec![device.resource];
    }
    profiles
        .devices
        .values()
        .filter(|device| device.base.eq_ignore_ascii_case(exact_or_base))
        .map(|device| device.resource)
        .collect()
}

fn devices_with_base<'a>(
    profiles: &'a ProfileCatalog,
    base: &'a str,
) -> impl Iterator<Item = &'a str> {
    profiles
        .devices
        .values()
        .filter(move |device| device.base.eq_ignore_ascii_case(base))
        .map(|device| device.source_id.as_str())
}

fn profile_for_resource(
    profiles: &ProfileCatalog,
    resource: ResourceId,
) -> Result<&DeviceProfile, EngineV2Error> {
    profiles
        .devices
        .values()
        .find(|device| device.resource == resource)
        .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))
}

fn bidirectionally_reachable(
    profiles: &ProfileCatalog,
    left: ResourceId,
    right: ResourceId,
) -> bool {
    left == right
        || (route_reachable(profiles, left, right) && route_reachable(profiles, right, left))
}

fn route_reachable(profiles: &ProfileCatalog, source: ResourceId, destination: ResourceId) -> bool {
    let mut frontier = vec![source];
    let mut visited = BTreeSet::from([source]);
    while let Some(current) = frontier.pop() {
        for next in profiles
            .routes
            .iter()
            .filter(|route| route.source == current)
            .map(|route| route.destination)
        {
            if next == destination {
                return true;
            }
            if visited.insert(next) {
                frontier.push(next);
            }
        }
    }
    false
}
