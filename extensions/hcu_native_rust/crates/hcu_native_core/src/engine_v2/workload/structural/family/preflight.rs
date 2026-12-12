use super::{
    edit_endpoints, fallback_edit_endpoints, family_invariant, preflight_interval_insertion,
    validate_descriptor_key, BTreeMap, BTreeSet, CursorId, CursorState, EngineV2Error,
    IntervalOwner, Program, StructuralAuthoritySource, StructuralFallbackEdit,
    StructuralFallbackStore, StructuralFamilyDescriptor, StructuralFamilyEdit, StructuralFamilyKey,
    StructuralFamilyStore, StructuralSourceEnvelope,
};

pub(crate) struct StructuralAuthorityPreflight<'a> {
    certified: &'a StructuralFamilyStore,
    fallback: &'a StructuralFallbackStore,
    family_edits: &'a [StructuralFamilyEdit],
    fallback_edits: &'a [StructuralFallbackEdit],
    applying: bool,
    program: &'a Program,
    cursors: &'a BTreeMap<CursorId, CursorState>,
    projected_cursors: &'a BTreeMap<CursorId, Option<CursorState>>,
    cursor_checkpoints: &'a BTreeMap<CursorId, Vec<CursorState>>,
}

impl<'a> StructuralAuthorityPreflight<'a> {
    pub(crate) fn new(
        stores: (&'a StructuralFamilyStore, &'a StructuralFallbackStore),
        edits: (&'a [StructuralFamilyEdit], &'a [StructuralFallbackEdit]),
        applying: bool,
        program: &'a Program,
        cursors: &'a BTreeMap<CursorId, CursorState>,
        projected_cursors: &'a BTreeMap<CursorId, Option<CursorState>>,
        cursor_checkpoints: &'a BTreeMap<CursorId, Vec<CursorState>>,
    ) -> Self {
        Self {
            certified: stores.0,
            fallback: stores.1,
            family_edits: edits.0,
            fallback_edits: edits.1,
            applying,
            program,
            cursors,
            projected_cursors,
            cursor_checkpoints,
        }
    }
}

pub(crate) fn preflight_structural_authority_edits(
    request: StructuralAuthorityPreflight<'_>,
) -> Result<(), EngineV2Error> {
    let StructuralAuthorityPreflight {
        certified,
        fallback,
        family_edits,
        fallback_edits,
        applying,
        program,
        cursors,
        projected_cursors,
        cursor_checkpoints,
    } = request;
    certified.preflight_edits(
        family_edits,
        applying,
        program,
        cursors,
        projected_cursors,
        cursor_checkpoints,
    )?;
    fallback.preflight_edits(
        fallback_edits,
        applying,
        program,
        cursors,
        projected_cursors,
        cursor_checkpoints,
    )?;

    let certified_transitions = family_edits
        .iter()
        .map(|edit| {
            let (before, after) = edit_endpoints(edit, applying);
            (edit.key, before, after)
        })
        .collect::<Vec<_>>();
    let fallback_transitions = fallback_edits
        .iter()
        .map(|edit| {
            let (before, after) = fallback_edit_endpoints(edit, applying);
            (edit.key, before, after)
        })
        .collect::<Vec<_>>();

    preflight_projected_authority_disjoint(
        certified,
        fallback,
        &certified_transitions,
        &fallback_transitions,
    )
}

type ProjectedSourceTransition<'a> = (
    StructuralFamilyKey,
    Option<&'a StructuralSourceEnvelope>,
    Option<&'a StructuralSourceEnvelope>,
);

fn preflight_projected_authority_disjoint(
    certified: &StructuralFamilyStore,
    fallback: &StructuralFallbackStore,
    certified_transitions: &[ProjectedSourceTransition<'_>],
    fallback_transitions: &[ProjectedSourceTransition<'_>],
) -> Result<(), EngineV2Error> {
    let certified_removed = certified_transitions
        .iter()
        .filter_map(|(key, before, after)| (before.is_some() && after.is_none()).then_some(*key))
        .collect::<BTreeSet<_>>();
    let fallback_removed = fallback_transitions
        .iter()
        .filter_map(|(key, before, after)| (before.is_some() && after.is_none()).then_some(*key))
        .collect::<BTreeSet<_>>();
    let certified_insertions = certified_transitions
        .iter()
        .filter_map(|(key, before, after)| before.is_none().then_some((*key, (*after)?)))
        .collect::<Vec<_>>();
    let fallback_insertions = fallback_transitions
        .iter()
        .filter_map(|(key, before, after)| before.is_none().then_some((*key, (*after)?)))
        .collect::<Vec<_>>();

    for (key, _) in &certified_insertions {
        if fallback.sources.contains_key(key) && !fallback_removed.contains(key) {
            return Err(family_invariant(
                "certified and fallback structural authority repeat an immutable family key",
            ));
        }
    }
    for (key, _) in &fallback_insertions {
        if certified.families.contains_key(key) && !certified_removed.contains(key) {
            return Err(family_invariant(
                "certified and fallback structural authority repeat an immutable family key",
            ));
        }
        if certified_insertions
            .iter()
            .any(|(candidate, _)| candidate == key)
        {
            return Err(family_invariant(
                "certified and fallback structural authority repeat an immutable family key",
            ));
        }
    }

    preflight_cross_interval_insertions(
        &certified.instance_intervals,
        &fallback.instance_intervals,
        &certified_removed,
        &fallback_removed,
        certified_insertions.iter().map(|(key, source)| {
            (
                source.descriptor().instances().first(),
                source.descriptor().instances().end_exclusive(),
                *key,
            )
        }),
        fallback_insertions.iter().map(|(key, source)| {
            (
                source.descriptor().instances().first(),
                source.descriptor().instances().end_exclusive(),
                *key,
            )
        }),
        "certified and fallback structural instance intervals overlap",
    )?;
    preflight_cross_interval_insertions(
        &certified.scheduler_sequence_intervals,
        &fallback.scheduler_sequence_intervals,
        &certified_removed,
        &fallback_removed,
        certified_insertions.iter().map(|(key, source)| {
            (
                source.descriptor().scheduler_sequences().first(),
                source.descriptor().scheduler_sequences().end_exclusive(),
                *key,
            )
        }),
        fallback_insertions.iter().map(|(key, source)| {
            (
                source.descriptor().scheduler_sequences().first(),
                source.descriptor().scheduler_sequences().end_exclusive(),
                *key,
            )
        }),
        "certified and fallback structural scheduler sequence intervals overlap",
    )?;
    preflight_cross_interval_insertions(
        &certified.public_sequence_intervals,
        &fallback.public_sequence_intervals,
        &certified_removed,
        &fallback_removed,
        certified_insertions.iter().filter_map(|(key, source)| {
            source
                .descriptor()
                .public_sequences()
                .map(|(_, public)| (public.first(), public.end_exclusive(), *key))
        }),
        fallback_insertions.iter().filter_map(|(key, source)| {
            source
                .descriptor()
                .public_sequences()
                .map(|(_, public)| (public.first(), public.end_exclusive(), *key))
        }),
        "certified and fallback structural public sequence intervals overlap",
    )
}

#[allow(clippy::too_many_arguments)]
fn preflight_cross_interval_insertions<I, C, F>(
    certified: &BTreeMap<I, IntervalOwner<I>>,
    fallback: &BTreeMap<I, IntervalOwner<I>>,
    certified_removed: &BTreeSet<StructuralFamilyKey>,
    fallback_removed: &BTreeSet<StructuralFamilyKey>,
    certified_insertions: C,
    fallback_insertions: F,
    overlap_message: &'static str,
) -> Result<(), EngineV2Error>
where
    I: Copy + Ord,
    C: IntoIterator<Item = (I, I, StructuralFamilyKey)>,
    F: IntoIterator<Item = (I, I, StructuralFamilyKey)>,
{
    let mut projected_insertions = BTreeMap::new();
    for (first, end_exclusive, family) in certified_insertions {
        preflight_interval_insertion(
            fallback,
            &mut projected_insertions,
            fallback_removed,
            first,
            end_exclusive,
            family,
            overlap_message,
        )?;
    }
    for (first, end_exclusive, family) in fallback_insertions {
        preflight_interval_insertion(
            certified,
            &mut projected_insertions,
            certified_removed,
            first,
            end_exclusive,
            family,
            overlap_message,
        )?;
    }
    Ok(())
}

pub(crate) fn resident_structural_authority<'a>(
    certified: &'a StructuralFamilyStore,
    fallback: &'a StructuralFallbackStore,
    key: &StructuralFamilyKey,
) -> Result<Option<(&'a StructuralFamilyDescriptor, StructuralAuthoritySource)>, EngineV2Error> {
    match (certified.get(key), fallback.get(key)) {
        (Some(_), Some(_)) => Err(family_invariant(
            "structural family is resident in both certified and fallback authority",
        )),
        (Some(source), None) => Ok(Some((
            source.descriptor(),
            StructuralAuthoritySource::Certified,
        ))),
        (None, Some(source)) => Ok(Some((
            source.descriptor(),
            StructuralAuthoritySource::Fallback,
        ))),
        (None, None) => Ok(None),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn projected_structural_authority<'a>(
    certified: &'a StructuralFamilyStore,
    fallback: &'a StructuralFallbackStore,
    family_edits: &'a [StructuralFamilyEdit],
    fallback_edits: &'a [StructuralFallbackEdit],
    key: &StructuralFamilyKey,
    applying: bool,
) -> Result<Option<(&'a StructuralFamilyDescriptor, StructuralAuthoritySource)>, EngineV2Error> {
    let certified = certified.projected_get(family_edits, key, applying)?;
    let fallback = fallback.projected_get(fallback_edits, key, applying)?;
    match (certified, fallback) {
        (Some(_), Some(_)) => Err(family_invariant(
            "structural family projects into both certified and fallback authority",
        )),
        (Some(source), None) => Ok(Some((
            source.descriptor(),
            StructuralAuthoritySource::Certified,
        ))),
        (None, Some(source)) => Ok(Some((
            source.descriptor(),
            StructuralAuthoritySource::Fallback,
        ))),
        (None, None) => Ok(None),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn transient_structural_descriptor<'a>(
    certified: &'a StructuralFamilyStore,
    fallback: &'a StructuralFallbackStore,
    family_edits: &'a [StructuralFamilyEdit],
    fallback_edits: &'a [StructuralFallbackEdit],
    key: &StructuralFamilyKey,
) -> Result<Option<&'a StructuralFamilyDescriptor>, EngineV2Error> {
    let mut descriptor =
        resident_structural_authority(certified, fallback, key)?.map(|(descriptor, _)| descriptor);
    let mut observe = |candidate: &'a StructuralFamilyDescriptor| {
        validate_descriptor_key(key, candidate)?;
        if descriptor.is_some_and(|current| current != candidate) {
            return Err(family_invariant(
                "structural family journal changes an immutable descriptor",
            ));
        }
        descriptor = Some(candidate);
        Ok(())
    };

    for edit in family_edits.iter().filter(|edit| &edit.key == key) {
        for candidate in edit.before.iter().chain(&edit.after) {
            observe(candidate.descriptor())?;
        }
    }
    for edit in fallback_edits.iter().filter(|edit| &edit.key == key) {
        for candidate in edit.before.iter().chain(&edit.after) {
            observe(candidate.descriptor())?;
        }
    }
    Ok(descriptor)
}
