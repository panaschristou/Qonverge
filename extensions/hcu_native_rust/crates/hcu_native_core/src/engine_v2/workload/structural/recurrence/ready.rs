use super::{
    append_resources, canonical_resource_cycle, recurrence_invariant, Arc, BTreeMap, EngineV2Error,
    ResourceId, StructuralReadyExposure, StructuralReadyProjectionRun,
    StructuralReadyResourceProjection,
};

impl StructuralReadyResourceProjection {
    pub(crate) fn all(resources: Vec<ResourceId>) -> Result<Self, EngineV2Error> {
        Ok(if resources.is_empty() {
            Self::None
        } else {
            Self::All(canonical_resource_cycle(resources)?)
        })
    }

    pub(crate) fn cycle(
        resources: Vec<ResourceId>,
        binds_instance: bool,
    ) -> Result<Self, EngineV2Error> {
        Ok(Self::Cycle {
            resources: canonical_resource_cycle(resources)?,
            phase: 0,
            binds_instance,
        })
    }

    pub(crate) fn periodic(
        pattern: Vec<ResourceId>,
        binds_instance: bool,
    ) -> Result<Self, EngineV2Error> {
        if pattern.is_empty() {
            return Err(recurrence_invariant(
                "structural periodic ready-resource pattern must be nonempty",
            ));
        }
        Ok(Self::Periodic {
            pattern: pattern.into(),
            phase: 0,
            binds_instance,
        })
    }

    pub(crate) fn validate(&self) -> Result<(), EngineV2Error> {
        let (resources, phase, requires_sorted_unique) = match self {
            Self::None => return Ok(()),
            Self::All(resources) => (resources, None, true),
            Self::Cycle {
                resources, phase, ..
            } => (resources, Some(*phase), true),
            Self::Periodic { pattern, phase, .. } => (pattern, Some(*phase), false),
        };
        if resources.is_empty()
            || (requires_sorted_unique && resources.windows(2).any(|pair| pair[0] >= pair[1]))
            || phase.is_some_and(|phase| phase >= resources.len() as u64)
        {
            return Err(recurrence_invariant(
                "structural ready-resource projection is noncanonical",
            ));
        }
        Ok(())
    }

    pub(crate) fn resources(&self) -> &[ResourceId] {
        match self {
            Self::None => &[],
            Self::All(resources) | Self::Cycle { resources, .. } => resources,
            Self::Periodic { pattern, .. } => pattern,
        }
    }

    pub(crate) fn advance(&self, count: u64) -> Self {
        match self {
            Self::Cycle {
                resources,
                phase,
                binds_instance,
            } => Self::Cycle {
                resources: Arc::clone(resources),
                phase: (phase + count % resources.len() as u64) % resources.len() as u64,
                binds_instance: *binds_instance,
            },
            Self::Periodic {
                pattern,
                phase,
                binds_instance,
            } => Self::Periodic {
                pattern: Arc::clone(pattern),
                phase: (phase + count % pattern.len() as u64) % pattern.len() as u64,
                binds_instance: *binds_instance,
            },
            _ => self.clone(),
        }
    }

    pub(crate) fn binding_hint(&self) -> Option<ResourceId> {
        match self {
            Self::Cycle {
                resources,
                phase,
                binds_instance: true,
            } => resources.get(*phase as usize).copied(),
            Self::Periodic {
                pattern,
                phase,
                binds_instance: true,
            } => pattern.get(*phase as usize).copied(),
            _ => None,
        }
    }

    pub(crate) fn binding_hint_at(&self, offset: u64) -> Option<ResourceId> {
        self.advance(offset).binding_hint()
    }

    pub(crate) fn queue_count(&self, resource: ResourceId, len: u64) -> u64 {
        match self {
            Self::None => 0,
            Self::All(resources) => u64::from(resources.binary_search(&resource).is_ok()) * len,
            Self::Cycle {
                resources, phase, ..
            } => {
                let Ok(index) = resources.binary_search(&resource) else {
                    return 0;
                };
                let cycle_len = resources.len() as u64;
                let full = len / cycle_len;
                let remainder = len % cycle_len;
                let distance = (index as u64 + cycle_len - *phase) % cycle_len;
                full + u64::from(distance < remainder)
            }
            Self::Periodic { pattern, phase, .. } => {
                let cycle_len = pattern.len() as u64;
                let full_cycles = len / cycle_len;
                let remainder = len % cycle_len;
                let per_cycle = pattern
                    .iter()
                    .filter(|candidate| **candidate == resource)
                    .count() as u64;
                let tail = (0..remainder)
                    .filter(|offset| pattern[((phase + offset) % cycle_len) as usize] == resource)
                    .count() as u64;
                full_cycles * per_cycle + tail
            }
        }
    }

    pub(crate) fn can_follow(&self, previous: &Self, previous_len: u64) -> bool {
        match (previous, self) {
            (Self::None, Self::None) => true,
            (Self::All(left), Self::All(right)) => left == right,
            (
                Self::Cycle {
                    resources: left_resources,
                    phase: left_phase,
                    binds_instance: left_binds,
                },
                Self::Cycle {
                    resources: right_resources,
                    phase: right_phase,
                    binds_instance: right_binds,
                },
            ) => {
                left_resources == right_resources
                    && left_binds == right_binds
                    && *right_phase
                        == (*left_phase + previous_len % left_resources.len() as u64)
                            % left_resources.len() as u64
            }
            (
                Self::Periodic {
                    pattern: left_pattern,
                    phase: left_phase,
                    binds_instance: left_binds,
                },
                Self::Periodic {
                    pattern: right_pattern,
                    phase: right_phase,
                    binds_instance: right_binds,
                },
            ) => {
                left_pattern == right_pattern
                    && left_binds == right_binds
                    && *right_phase
                        == (*left_phase + previous_len % left_pattern.len() as u64)
                            % left_pattern.len() as u64
            }
            _ => false,
        }
    }

    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        match self {
            Self::None => bytes.push(0),
            Self::All(resources) => {
                bytes.push(1);
                append_resources(bytes, resources);
            }
            Self::Cycle {
                resources,
                phase,
                binds_instance,
            } => {
                bytes.push(2);
                append_resources(bytes, resources);
                bytes.extend_from_slice(&phase.to_le_bytes());
                bytes.push(u8::from(*binds_instance));
            }
            Self::Periodic {
                pattern,
                phase,
                binds_instance,
            } => {
                bytes.push(3);
                append_resources(bytes, pattern);
                bytes.extend_from_slice(&phase.to_le_bytes());
                bytes.push(u8::from(*binds_instance));
            }
        }
    }

    pub(crate) const fn binds_instance(&self) -> bool {
        matches!(
            self,
            Self::Cycle {
                binds_instance: true,
                ..
            } | Self::Periodic {
                binds_instance: true,
                ..
            }
        )
    }
}

pub(crate) fn plan_same_base_ready_projection_runs(
    levels: Vec<(ResourceId, u64, u64)>,
    count: u64,
) -> Result<Vec<StructuralReadyProjectionRun>, EngineV2Error> {
    if levels.is_empty() || levels.windows(2).any(|pair| pair[0].0 >= pair[1].0) {
        return Err(EngineV2Error::ModelValidation(
            "resource candidate set is empty or noncanonical".to_string(),
        ));
    }
    let minimum_load = levels
        .iter()
        .map(|(_, load, _)| *load)
        .min()
        .ok_or_else(|| {
            EngineV2Error::ModelValidation("resource candidate set is empty".to_string())
        })?;
    let mut queue_levels = levels
        .into_iter()
        .filter_map(|(resource, load, queue)| (load == minimum_load).then_some((resource, queue)))
        .collect::<Vec<_>>();
    let mut remaining = count;
    let mut runs = Vec::new();
    while remaining > 0 {
        let minimum_queue = queue_levels
            .iter()
            .map(|(_, queue)| *queue)
            .min()
            .ok_or_else(|| {
                EngineV2Error::ModelValidation("resource candidate set is empty".to_string())
            })?;
        let active = queue_levels
            .iter()
            .filter_map(|(resource, queue)| (*queue == minimum_queue).then_some(*resource))
            .collect::<Vec<_>>();
        let next_queue = queue_levels
            .iter()
            .filter_map(|(_, queue)| (*queue > minimum_queue).then_some(*queue))
            .min();
        let active_len = u64::try_from(active.len())
            .map_err(|_| EngineV2Error::IdentityOverflow("same-base active candidate count"))?;
        let phase_capacity = next_queue
            .map(|next| {
                next.checked_sub(minimum_queue)
                    .and_then(|gap| gap.checked_mul(active_len))
                    .ok_or(EngineV2Error::IdentityOverflow(
                        "same-base queue equalization range",
                    ))
            })
            .transpose()?
            .unwrap_or(remaining);
        let len = remaining.min(phase_capacity);
        let projection = StructuralReadyResourceProjection::cycle(active, true)?;
        for (resource, queue) in &mut queue_levels {
            *queue = queue
                .checked_add(projection.queue_count(*resource, len))
                .ok_or(EngineV2Error::IdentityOverflow(
                    "same-base projected queue length",
                ))?;
        }
        runs.push(StructuralReadyProjectionRun::new(len, projection)?);
        remaining -= len;
    }
    Ok(runs)
}

impl StructuralReadyProjectionRun {
    pub(crate) fn new(
        len: u64,
        projection: StructuralReadyResourceProjection,
    ) -> Result<Self, EngineV2Error> {
        if len == 0 {
            return Err(recurrence_invariant(
                "structural ready-resource run must be nonempty",
            ));
        }
        projection.validate()?;
        Ok(Self { len, projection })
    }

    pub(crate) const fn len(&self) -> u64 {
        self.len
    }

    pub(crate) const fn projection(&self) -> &StructuralReadyResourceProjection {
        &self.projection
    }
}

impl StructuralReadyExposure {
    pub(crate) fn new(runs: Vec<StructuralReadyProjectionRun>) -> Result<Self, EngineV2Error> {
        let mut len = 0_u64;
        for run in &runs {
            if run.len == 0 {
                return Err(recurrence_invariant(
                    "structural ready exposure contains an empty resource run",
                ));
            }
            run.projection.validate()?;
            len = len
                .checked_add(run.len)
                .ok_or(EngineV2Error::IdentityOverflow(
                    "structural ready exposure length",
                ))?;
        }
        if len == 0 {
            return Err(recurrence_invariant(
                "structural ready exposure must be nonempty",
            ));
        }
        Ok(Self {
            len,
            runs: runs.into(),
        })
    }

    #[cfg(test)]
    pub(crate) fn untracked(len: u64) -> Result<Self, EngineV2Error> {
        Self::new(vec![StructuralReadyProjectionRun::new(
            len,
            StructuralReadyResourceProjection::None,
        )?])
    }

    pub(crate) const fn len(&self) -> u64 {
        self.len
    }

    pub(crate) fn add_queue_counts(
        &self,
        counts: &mut BTreeMap<ResourceId, u64>,
    ) -> Result<(), EngineV2Error> {
        for run in self.runs.iter() {
            for resource in run.projection.resources() {
                let count = run.projection.queue_count(*resource, run.len);
                let total = counts.entry(*resource).or_default();
                *total = total
                    .checked_add(count)
                    .ok_or(EngineV2Error::IdentityOverflow(
                        "projected structural resource queue",
                    ))?;
            }
        }
        Ok(())
    }
}
