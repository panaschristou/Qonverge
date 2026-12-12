use super::{
    projected_structural_authority, resident_structural_authority, transient_structural_descriptor,
    Arc, BTreeMap, BTreeSet, CompletionLocusTable, ControlCoordinate, EngineV2Error, InstanceId,
    ResolvedCompletionOutcome, ResourceId, StructuralCompletionTableEdit,
    StructuralContinuationWitness, StructuralFallbackEdit, StructuralFallbackStore,
    StructuralFamilyDescriptor, StructuralFamilyEdit, StructuralFamilyKey, StructuralFamilyStore,
    StructuralLifecycleWitness, StructuralRecurrenceEdit, StructuralRecurrenceKey,
    StructuralRecurrenceState, StructuralRecurrenceStore,
};

pub(super) fn replace_resident_count(
    counter: &mut usize,
    before: usize,
    after: usize,
    authority: &'static str,
) {
    *counter = counter
        .checked_sub(before)
        .and_then(|resident| resident.checked_add(after))
        .unwrap_or_else(|| panic!("{authority} counter was preflighted"));
}

pub(super) fn remove_recurrence_dependency<K: Ord>(
    index: &mut BTreeMap<K, BTreeSet<StructuralRecurrenceKey>>,
    owner: &K,
    key: &StructuralRecurrenceKey,
) {
    let entries = index
        .get_mut(owner)
        .expect("structural recurrence dependency was preflighted");
    assert!(entries.remove(key));
    if entries.is_empty() {
        index.remove(owner);
    }
}

pub(super) fn directional<T>(edits: &[T], applying: bool) -> Box<dyn Iterator<Item = &T> + '_> {
    if applying {
        Box::new(edits.iter())
    } else {
        Box::new(edits.iter().rev())
    }
}

pub(super) fn directed_endpoints<'a, T>(
    before: &'a Option<T>,
    after: &'a Option<T>,
    applying: bool,
) -> (Option<&'a T>, Option<&'a T>) {
    if applying {
        (before.as_ref(), after.as_ref())
    } else {
        (after.as_ref(), before.as_ref())
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn structural_descriptor_in_journal<'a>(
    families: &'a StructuralFamilyStore,
    fallbacks: &'a StructuralFallbackStore,
    family_edits: &'a [StructuralFamilyEdit],
    fallback_edits: &'a [StructuralFallbackEdit],
    key: &StructuralFamilyKey,
    applying: bool,
) -> Result<Option<&'a StructuralFamilyDescriptor>, EngineV2Error> {
    let resident =
        resident_structural_authority(families, fallbacks, key)?.map(|(descriptor, _)| descriptor);
    let projected = projected_structural_authority(
        families,
        fallbacks,
        family_edits,
        fallback_edits,
        key,
        applying,
    )?
    .map(|(descriptor, _)| descriptor);
    let transient =
        transient_structural_descriptor(families, fallbacks, family_edits, fallback_edits, key)?;
    Ok(resident.or(projected).or(transient))
}

pub(super) fn projected_table<'a>(
    resident: &'a BTreeMap<StructuralFamilyKey, CompletionLocusTable>,
    projected: &'a BTreeMap<StructuralFamilyKey, Option<CompletionLocusTable>>,
    key: &StructuralFamilyKey,
) -> Option<&'a CompletionLocusTable> {
    match projected.get(key) {
        Some(value) => value.as_ref(),
        None => resident.get(key),
    }
}

pub(super) fn completion_table_in_journal<'a>(
    resident: &'a BTreeMap<StructuralFamilyKey, CompletionLocusTable>,
    edits: &'a [StructuralCompletionTableEdit],
    key: &StructuralFamilyKey,
) -> Result<Option<&'a CompletionLocusTable>, EngineV2Error> {
    transient_completion_table(resident, edits, key)
}

pub(super) fn transient_completion_table<'a>(
    resident: &'a BTreeMap<StructuralFamilyKey, CompletionLocusTable>,
    edits: &'a [StructuralCompletionTableEdit],
    key: &StructuralFamilyKey,
) -> Result<Option<&'a CompletionLocusTable>, EngineV2Error> {
    let mut table = resident.get(key);
    for edit in edits.iter().filter(|edit| edit.key() == key) {
        let (before, after) = edit.endpoints();
        for candidate in before.iter().chain(after) {
            if table.is_some_and(|current| current != candidate) {
                return Err(recurrence_invariant(
                    "completion-table journal changes immutable authority",
                ));
            }
            table = Some(candidate);
        }
    }
    Ok(table)
}

pub(super) fn projected_state<'a>(
    resident: &'a BTreeMap<StructuralRecurrenceKey, StructuralRecurrenceState>,
    projected: &'a BTreeMap<StructuralRecurrenceKey, Option<StructuralRecurrenceState>>,
    key: &StructuralRecurrenceKey,
) -> Option<&'a StructuralRecurrenceState> {
    match projected.get(key) {
        Some(value) => value.as_ref(),
        None => resident.get(key),
    }
}

pub(super) fn recurrence_state_in_journal<'a>(
    resident: &'a BTreeMap<StructuralRecurrenceKey, StructuralRecurrenceState>,
    edits: &'a [StructuralRecurrenceEdit],
    key: &StructuralRecurrenceKey,
) -> Result<Option<&'a StructuralRecurrenceState>, EngineV2Error> {
    let mut immutable = resident.get(key);
    let mut latest = immutable;
    for edit in edits.iter().filter(|edit| edit.key() == key) {
        let (before, after) = edit.endpoints();
        for candidate in before.iter().chain(after) {
            candidate.validate()?;
            if immutable.is_some_and(|current| current.locus != candidate.locus) {
                return Err(recurrence_invariant(
                    "recurrence journal changes immutable band authority",
                ));
            }
            immutable = Some(candidate);
            latest = Some(candidate);
        }
    }
    Ok(latest)
}

pub(super) fn projected_lifecycle<'a>(
    resident: &'a BTreeMap<InstanceId, StructuralLifecycleWitness>,
    projected: &'a BTreeMap<InstanceId, Option<StructuralLifecycleWitness>>,
    instance: InstanceId,
) -> Option<&'a StructuralLifecycleWitness> {
    match projected.get(&instance) {
        Some(value) => value.as_ref(),
        None => resident.get(&instance),
    }
}

pub(super) fn projected_continuation<'a>(
    resident: &'a BTreeMap<InstanceId, StructuralContinuationWitness>,
    projected: &'a BTreeMap<InstanceId, Option<StructuralContinuationWitness>>,
    instance: InstanceId,
) -> Option<&'a StructuralContinuationWitness> {
    match projected.get(&instance) {
        Some(value) => value.as_ref(),
        None => resident.get(&instance),
    }
}

pub(super) fn project_count_delta<K: Ord + Clone>(
    resident: &BTreeMap<K, u64>,
    projected: &mut BTreeMap<K, u64>,
    key: K,
    delta: i8,
    authority: &'static str,
) -> Result<(), EngineV2Error> {
    let before = projected
        .get(&key)
        .copied()
        .unwrap_or_else(|| resident.get(&key).copied().unwrap_or(0));
    let after = match delta {
        1 => before
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow(authority))?,
        -1 => before
            .checked_sub(1)
            .ok_or_else(|| recurrence_invariant("structural lifecycle count is stale"))?,
        _ => unreachable!("count projection only applies unit deltas"),
    };
    projected.insert(key, after);
    Ok(())
}

pub(super) fn commit_count_delta<K: Ord>(counts: &mut BTreeMap<K, u64>, key: K, delta: i8) {
    match delta {
        1 => *counts.entry(key).or_default() += 1,
        -1 => {
            let count = counts
                .get_mut(&key)
                .expect("structural lifecycle count was preflighted");
            *count -= 1;
            if *count == 0 {
                counts.remove(&key);
            }
        }
        _ => unreachable!("count commit only applies unit deltas"),
    }
}

pub(super) fn append_bytes(bytes: &mut Vec<u8>, value: &[u8]) {
    bytes.extend_from_slice(&(value.len() as u64).to_le_bytes());
    bytes.extend_from_slice(value);
}

pub(super) fn append_resource_option(bytes: &mut Vec<u8>, resource: Option<ResourceId>) {
    match resource {
        None => bytes.push(0),
        Some(resource) => {
            bytes.push(1);
            bytes.extend_from_slice(&resource.0.to_le_bytes());
        }
    }
}

pub(super) fn append_resources(bytes: &mut Vec<u8>, resources: &[ResourceId]) {
    bytes.extend_from_slice(&(resources.len() as u64).to_le_bytes());
    for resource in resources {
        bytes.extend_from_slice(&resource.0.to_le_bytes());
    }
}

pub(super) fn canonical_resource_cycle(
    mut resources: Vec<ResourceId>,
) -> Result<Arc<[ResourceId]>, EngineV2Error> {
    resources.sort_unstable();
    resources.dedup();
    if resources.is_empty() {
        return Err(recurrence_invariant(
            "structural ready-resource cycle must be nonempty",
        ));
    }
    Ok(resources.into())
}

pub(super) fn append_completion_outcome(bytes: &mut Vec<u8>, outcome: &ResolvedCompletionOutcome) {
    match outcome {
        ResolvedCompletionOutcome::Terminal => bytes.push(0),
        ResolvedCompletionOutcome::Resume { target, path } => {
            bytes.push(1);
            bytes.extend_from_slice(&target.0.to_le_bytes());
            bytes.extend_from_slice(&path.root().0.to_le_bytes());
            bytes.extend_from_slice(&(path.coordinates().len() as u64).to_le_bytes());
            for coordinate in path.coordinates() {
                match coordinate {
                    ControlCoordinate::Sequence { template, index } => {
                        bytes.push(0);
                        bytes.extend_from_slice(&template.0.to_le_bytes());
                        bytes.extend_from_slice(&index.to_le_bytes());
                    }
                    ControlCoordinate::ForkChild { template, index } => {
                        bytes.push(1);
                        bytes.extend_from_slice(&template.0.to_le_bytes());
                        bytes.extend_from_slice(&index.to_le_bytes());
                    }
                    ControlCoordinate::Loop {
                        template,
                        iteration,
                    } => {
                        bytes.push(2);
                        bytes.extend_from_slice(&template.0.to_le_bytes());
                        bytes.extend_from_slice(&iteration.to_le_bytes());
                    }
                    ControlCoordinate::Conditional { template, choice } => {
                        bytes.push(3);
                        bytes.extend_from_slice(&template.0.to_le_bytes());
                        bytes.extend_from_slice(&choice.to_le_bytes());
                    }
                    ControlCoordinate::Retry { template, attempt } => {
                        bytes.push(4);
                        bytes.extend_from_slice(&template.0.to_le_bytes());
                        bytes.extend_from_slice(&attempt.to_le_bytes());
                    }
                    ControlCoordinate::Spawn {
                        template,
                        generation,
                    } => {
                        bytes.push(5);
                        bytes.extend_from_slice(&template.0.to_le_bytes());
                        bytes.extend_from_slice(&generation.to_le_bytes());
                    }
                    ControlCoordinate::Window {
                        template,
                        generation,
                    } => {
                        bytes.push(6);
                        bytes.extend_from_slice(&template.0.to_le_bytes());
                        bytes.extend_from_slice(&generation.to_le_bytes());
                    }
                }
            }
        }
    }
}

pub(super) fn projected_count(
    store: &StructuralRecurrenceStore,
    projected: &BTreeMap<StructuralFamilyKey, u64>,
    family: &StructuralFamilyKey,
) -> u64 {
    projected
        .get(family)
        .copied()
        .unwrap_or_else(|| store.state_counts.get(family).copied().unwrap_or(0))
}

pub(super) fn recurrence_validation(message: &str) -> EngineV2Error {
    EngineV2Error::ModelValidation(message.to_string())
}

pub(super) fn recurrence_invariant(message: &str) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "structural-recurrence",
        message: message.to_string(),
    }
}
