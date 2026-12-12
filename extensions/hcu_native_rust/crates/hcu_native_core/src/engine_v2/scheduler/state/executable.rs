mod admission;
mod completion;
mod materialization;

use super::indexes::{commit_claim_counts, commit_claim_counts_ref};
use super::{
    append_scalar_claim_transition, executable_index_invariant, BTreeMap, BTreeSet, EngineV2Error,
    InstanceFrontierIndex, InstanceId, OwnershipLookupIndex, PreflightedExecutableIndexAuthority,
    ReadyEntry, ReadyResourceIndex, ResourceId, RunningEntry, RunningPublicQueueIndex,
    RuntimeInstance, ScalarSequenceClaims, SchedulerState, SequenceClaimProjection,
    TransitionDelta,
};
#[cfg(test)]
use super::{projected_edit_ref, record_scheduler_preflight_footprint};
use smallvec::SmallVec;

const INLINE_SCALAR_CLAIM_KEYS: usize = 8;
const INLINE_EXECUTABLE_INDEX_TRANSITIONS: usize = 8;
type EditOrdinals = SmallVec<[usize; INLINE_EXECUTABLE_INDEX_TRANSITIONS]>;

#[cfg(test)]
thread_local! {
    static GENERIC_PREPARED_ADMISSION_EXECUTABLE_INDEX_CONTROL: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(in crate::engine_v2) fn set_generic_prepared_admission_executable_index_control_for_test(
    enabled: bool,
) {
    GENERIC_PREPARED_ADMISSION_EXECUTABLE_INDEX_CONTROL.set(enabled);
}

#[cfg(test)]
pub(super) fn generic_prepared_admission_executable_index_control_enabled() -> bool {
    GENERIC_PREPARED_ADMISSION_EXECUTABLE_INDEX_CONTROL.get()
}

#[derive(Clone, Copy)]
struct ReadyResourceMembership {
    instance: InstanceId,
    resource: ResourceId,
    present: bool,
}

type ReadyResourceMemberships =
    SmallVec<[ReadyResourceMembership; INLINE_EXECUTABLE_INDEX_TRANSITIONS]>;

#[cfg_attr(
    test,
    allow(
        clippy::large_enum_variant,
        reason = "the unboxed test-only legacy variant keeps same-binary timing controls allocation-equivalent"
    )
)]
#[derive(Clone)]
pub(super) enum PreflightedExecutableIndexes {
    Compiled(ExecutableIndexPlan),
    #[cfg(test)]
    Legacy(SequenceClaimProjection),
}

#[derive(Clone, Default)]
pub(super) struct ExecutableIndexPlan {
    scalar_sequence_claims: SequenceClaimProjection,
    instance_ordinals: EditOrdinals,
    ready_resource_memberships: ReadyResourceMemberships,
    running_ordinals: EditOrdinals,
    ownership_ordinals: EditOrdinals,
}

#[inline(always)]
fn final_edit_ordinals<E, K: Ord>(
    edits: &[E],
    applying: bool,
    key: impl for<'a> Fn(&'a E) -> &'a K,
) -> EditOrdinals {
    let mut final_ordinals = EditOrdinals::new();
    if edits.is_empty() {
        return final_ordinals;
    }
    final_ordinals.push(0);
    for ordinal in 1..edits.len() {
        let current = *final_ordinals
            .last()
            .expect("the first edit ordinal was inserted");
        match key(&edits[current]).cmp(key(&edits[ordinal])) {
            std::cmp::Ordering::Less => final_ordinals.push(ordinal),
            std::cmp::Ordering::Equal if applying => {
                *final_ordinals
                    .last_mut()
                    .expect("the current key ordinal must be present") = ordinal;
            }
            std::cmp::Ordering::Equal => {}
            std::cmp::Ordering::Greater => {
                return sorted_final_edit_ordinals(edits, applying, key);
            }
        }
    }
    final_ordinals
}

#[cold]
fn sorted_final_edit_ordinals<E, K: Ord>(
    edits: &[E],
    applying: bool,
    key: impl for<'a> Fn(&'a E) -> &'a K,
) -> EditOrdinals {
    let mut ordered = (0..edits.len()).collect::<EditOrdinals>();
    ordered.sort_unstable_by(|left, right| {
        key(&edits[*left])
            .cmp(key(&edits[*right]))
            .then_with(|| left.cmp(right))
    });
    let mut final_ordinals = EditOrdinals::new();
    for ordinal in ordered {
        if final_ordinals
            .last()
            .is_some_and(|current| key(&edits[*current]) == key(&edits[ordinal]))
        {
            if applying {
                *final_ordinals
                    .last_mut()
                    .expect("matching final edit ordinal must be present") = ordinal;
            }
        } else {
            final_ordinals.push(ordinal);
        }
    }
    final_ordinals
}

#[cfg(test)]
pub(super) fn final_edit_ordinals_for_test<K: Ord>(
    keys: &[K],
    applying: bool,
) -> (Vec<usize>, bool) {
    let ordinals = final_edit_ordinals(keys, applying, |key| key);
    (ordinals.to_vec(), ordinals.spilled())
}

fn target_endpoint<'a, T>(
    before: &'a Option<T>,
    after: &'a Option<T>,
    applying: bool,
) -> Option<&'a T> {
    if applying {
        after.as_ref()
    } else {
        before.as_ref()
    }
}

fn projected_compiled_ref<'a, K: Ord, V, E>(
    store: &'a BTreeMap<K, V>,
    edits: &'a [E],
    final_ordinals: &[usize],
    key: &K,
    applying: bool,
    edit_key: impl for<'b> Fn(&'b E) -> &'b K,
    endpoints: impl for<'b> Fn(&'b E) -> (&'b Option<V>, &'b Option<V>),
) -> Option<&'a V> {
    let Ok(index) = final_ordinals.binary_search_by(|ordinal| edit_key(&edits[*ordinal]).cmp(key))
    else {
        return store.get(key);
    };
    let edit = &edits[final_ordinals[index]];
    let (before, after) = endpoints(edit);
    target_endpoint(before, after, applying)
}

#[cfg(test)]
fn executable_index_plan_control_enabled() -> bool {
    use std::sync::OnceLock;

    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("HYBRIDQC_TEST_EXECUTABLE_INDEX_PLAN_CONTROL")
            .is_some_and(|value| value == "1")
    })
}

fn sorted_unique_claim_keys<'a, T: Ord + 'a>(
    keys: impl Iterator<Item = &'a T>,
) -> SmallVec<[&'a T; INLINE_SCALAR_CLAIM_KEYS]> {
    let mut keys = keys.collect::<SmallVec<[&'a T; INLINE_SCALAR_CLAIM_KEYS]>>();
    keys.sort_unstable();
    keys.dedup();
    #[cfg(test)]
    if keys.spilled() {
        record_scheduler_preflight_footprint(|footprint| {
            footprint.scalar_claim_key_heap_indexes += 1;
        });
    }
    keys
}

impl SchedulerState {
    #[cfg(test)]
    pub(super) fn commit_executable_indexes(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        let executable_indexes = self.preflight_executable_indexes(delta, applying)?;
        self.commit_preflighted_executable_indexes(delta, applying, executable_indexes)
    }

    pub(super) fn preflight_empty_executable_indexes(&self) -> PreflightedExecutableIndexes {
        #[cfg(test)]
        if executable_index_plan_control_enabled() {
            return PreflightedExecutableIndexes::Legacy(Default::default());
        }
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.executable_index_plan_compilations += 1;
        });
        PreflightedExecutableIndexes::Compiled(ExecutableIndexPlan::default())
    }

    pub(super) fn preflight_executable_indexes(
        &self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> Result<PreflightedExecutableIndexes, EngineV2Error> {
        #[cfg(test)]
        if executable_index_plan_control_enabled() {
            return self
                .preflight_scalar_sequence_occupancy(delta, applying)
                .map(PreflightedExecutableIndexes::Legacy);
        }

        let instance_ordinals =
            final_edit_ordinals(&delta.instances, applying, |edit| &edit.instance);
        let ready_ordinals = final_edit_ordinals(&delta.ready, applying, |edit| &edit.instance);
        let running_ordinals = final_edit_ordinals(&delta.running, applying, |edit| &edit.instance);
        let ownership_ordinals = final_edit_ordinals(&delta.ownerships, applying, |edit| &edit.key);
        let batch_formation_ordinals =
            final_edit_ordinals(&delta.batch_formations, applying, |edit| &edit.key);
        let batch_completion_anchor_ordinals =
            final_edit_ordinals(&delta.batch_completion_anchors, applying, |edit| &edit.key);
        let batch_completion_issuance_ordinals =
            final_edit_ordinals(&delta.batch_completion_issuances, applying, |edit| {
                &edit.key
            });
        let batch_completion_dependency_ordinals =
            final_edit_ordinals(&delta.batch_completion_dependencies, applying, |edit| {
                &edit.key
            });

        let mut outgoing = ScalarSequenceClaims::default();
        let mut incoming = ScalarSequenceClaims::default();
        for ordinal in &ready_ordinals {
            let edit = &delta.ready[*ordinal];
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                self.ready.0.get(&edit.instance),
                target_endpoint(&edit.before, &edit.after, applying),
                true,
                ScalarSequenceClaims::ready,
            );
        }
        for ordinal in &running_ordinals {
            let edit = &delta.running[*ordinal];
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                self.running.0.get(&edit.instance),
                target_endpoint(&edit.before, &edit.after, applying),
                true,
                ScalarSequenceClaims::running,
            );
        }
        for ordinal in &ownership_ordinals {
            let edit = &delta.ownerships[*ordinal];
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                self.ownerships.0.get(&edit.key),
                target_endpoint(&edit.before, &edit.after, applying),
                true,
                ScalarSequenceClaims::ownership,
            );
        }
        for ordinal in batch_formation_ordinals {
            let edit = &delta.batch_formations[ordinal];
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                self.batch_formations.0.get(&edit.key),
                target_endpoint(&edit.before, &edit.after, applying),
                true,
                ScalarSequenceClaims::batch_formation,
            );
        }
        for ordinal in batch_completion_anchor_ordinals {
            let edit = &delta.batch_completion_anchors[ordinal];
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                self.batch_completion_anchors.0.get(&edit.key),
                target_endpoint(&edit.before, &edit.after, applying),
                true,
                ScalarSequenceClaims::batch_completion_anchor,
            );
        }
        for ordinal in batch_completion_issuance_ordinals {
            let edit = &delta.batch_completion_issuances[ordinal];
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                self.batch_completion_issuances.0.get(&edit.key),
                target_endpoint(&edit.before, &edit.after, applying),
                true,
                ScalarSequenceClaims::batch_completion_issuance,
            );
        }
        for ordinal in batch_completion_dependency_ordinals {
            let edit = &delta.batch_completion_dependencies[ordinal];
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                self.batch_completion_dependencies.0.get(&edit.key),
                target_endpoint(&edit.before, &edit.after, applying),
                true,
                ScalarSequenceClaims::batch_completion_dependency,
            );
        }
        let scalar_sequence_claims = self.scalar_sequence_occupancy.projected_transition_claims(
            &outgoing.scheduler,
            &incoming.scheduler,
            &outgoing.public,
            &incoming.public,
        )?;

        let instance_binding_ordinals =
            final_edit_ordinals(&delta.instance_bindings, applying, |edit| &edit.instance);
        let touched_ready = sorted_unique_claim_keys(
            instance_ordinals
                .iter()
                .map(|ordinal| &delta.instances[*ordinal].instance)
                .chain(
                    ready_ordinals
                        .iter()
                        .map(|ordinal| &delta.ready[*ordinal].instance),
                )
                .chain(
                    instance_binding_ordinals
                        .iter()
                        .map(|ordinal| &delta.instance_bindings[*ordinal].instance),
                ),
        );
        let mut ready_resource_memberships = ReadyResourceMemberships::new();
        for instance in touched_ready {
            let before = self.ready_resources_for_endpoint(
                *instance,
                self.instances.0.get(instance),
                self.ready.0.get(instance),
                self.instance_bindings.get(instance).copied(),
            )?;
            let runtime = projected_compiled_ref(
                &self.instances.0,
                &delta.instances,
                &instance_ordinals,
                instance,
                applying,
                |edit| &edit.instance,
                |edit| (&edit.before, &edit.after),
            );
            let ready = projected_compiled_ref(
                &self.ready.0,
                &delta.ready,
                &ready_ordinals,
                instance,
                applying,
                |edit| &edit.instance,
                |edit| (&edit.before, &edit.after),
            );
            let binding = projected_compiled_ref(
                &self.instance_bindings,
                &delta.instance_bindings,
                &instance_binding_ordinals,
                instance,
                applying,
                |edit| &edit.instance,
                |edit| (&edit.before, &edit.after),
            )
            .copied();
            let after = self.ready_resources_for_endpoint(*instance, runtime, ready, binding)?;
            ready_resource_memberships.extend(before.difference(&after).copied().map(|resource| {
                ReadyResourceMembership {
                    instance: *instance,
                    resource,
                    present: false,
                }
            }));
            ready_resource_memberships.extend(after.difference(&before).copied().map(|resource| {
                ReadyResourceMembership {
                    instance: *instance,
                    resource,
                    present: true,
                }
            }));
        }

        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.executable_index_plan_compilations += 1;
        });
        Ok(PreflightedExecutableIndexes::Compiled(
            ExecutableIndexPlan {
                scalar_sequence_claims,
                instance_ordinals,
                ready_resource_memberships,
                running_ordinals,
                ownership_ordinals,
            },
        ))
    }

    pub(super) fn preflight_prepared_admission_executable_indexes(
        &self,
        delta: &TransitionDelta,
        instance: &RuntimeInstance,
        ready: &ReadyEntry,
        running: &RunningEntry,
    ) -> Result<PreflightedExecutableIndexes, EngineV2Error> {
        #[cfg(test)]
        if GENERIC_PREPARED_ADMISSION_EXECUTABLE_INDEX_CONTROL.get() {
            return self.preflight_executable_indexes(delta, true);
        }

        let ownership = match delta.ownerships.as_slice() {
            [] => None,
            [edit] => Some(edit),
            _ => {
                return Err(executable_index_invariant(
                    "prepared admission has multiple ownership edits",
                ));
            }
        };

        let mut outgoing = ScalarSequenceClaims::default();
        let mut incoming = ScalarSequenceClaims::default();
        append_scalar_claim_transition(
            &mut outgoing,
            &mut incoming,
            Some(ready),
            None,
            true,
            ScalarSequenceClaims::ready,
        );
        append_scalar_claim_transition(
            &mut outgoing,
            &mut incoming,
            None,
            Some(running),
            true,
            ScalarSequenceClaims::running,
        );
        if let Some(edit) = ownership {
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                edit.before.as_ref(),
                edit.after.as_ref(),
                true,
                ScalarSequenceClaims::ownership,
            );
        }
        let scalar_sequence_claims = self.scalar_sequence_occupancy.projected_transition_claims(
            &outgoing.scheduler,
            &incoming.scheduler,
            &outgoing.public,
            &incoming.public,
        )?;

        let binding = self.instance_bindings.get(&instance.id).copied();
        let ready_resources =
            self.ready_resources_for_endpoint(instance.id, Some(instance), Some(ready), binding)?;
        let mut ready_resource_memberships = ReadyResourceMemberships::new();
        ready_resource_memberships.extend(ready_resources.into_iter().map(|resource| {
            ReadyResourceMembership {
                instance: instance.id,
                resource,
                present: false,
            }
        }));

        let mut instance_ordinals = EditOrdinals::new();
        instance_ordinals.push(0);
        let mut running_ordinals = EditOrdinals::new();
        running_ordinals.push(0);
        let mut ownership_ordinals = EditOrdinals::new();
        if ownership.is_some() {
            ownership_ordinals.push(0);
        }

        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.prepared_admission_executable_index_plan_compilations += 1;
        });
        Ok(PreflightedExecutableIndexes::Compiled(
            ExecutableIndexPlan {
                scalar_sequence_claims,
                instance_ordinals,
                ready_resource_memberships,
                running_ordinals,
                ownership_ordinals,
            },
        ))
    }

    pub(super) fn commit_preflighted_executable_indexes(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
        executable_indexes: PreflightedExecutableIndexes,
    ) -> Result<(), EngineV2Error> {
        self.commit_preflighted_executable_indexes_ref(delta, applying, &executable_indexes)
    }

    pub(super) fn commit_preflighted_executable_index_authority(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
        executable_indexes: PreflightedExecutableIndexAuthority,
    ) -> Result<(), EngineV2Error> {
        match executable_indexes {
            PreflightedExecutableIndexAuthority::Owned(indexes) => {
                self.commit_preflighted_executable_indexes(delta, applying, indexes)
            }
        }
    }

    fn commit_preflighted_executable_indexes_ref(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
        executable_indexes: &PreflightedExecutableIndexes,
    ) -> Result<(), EngineV2Error> {
        match executable_indexes {
            PreflightedExecutableIndexes::Compiled(plan) => {
                self.commit_compiled_executable_indexes(delta, applying, plan);
                Ok(())
            }
            #[cfg(test)]
            PreflightedExecutableIndexes::Legacy(scalar_sequence_claims) => self
                .commit_legacy_executable_indexes(delta, applying, scalar_sequence_claims.clone()),
        }
    }

    fn commit_compiled_executable_indexes(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
        plan: &ExecutableIndexPlan,
    ) {
        for &ordinal in &plan.instance_ordinals {
            let edit = &delta.instances[ordinal];
            self.instance_frontiers.transition(
                self.instances.0.get(&edit.instance),
                target_endpoint(&edit.before, &edit.after, applying),
            );
        }
        for membership in &plan.ready_resource_memberships {
            self.ready_resources.transition_membership(
                membership.instance,
                membership.resource,
                membership.present,
            );
        }
        for &ordinal in &plan.running_ordinals {
            let edit = &delta.running[ordinal];
            self.running_public_queues.transition(
                edit.instance,
                self.running.0.get(&edit.instance),
                target_endpoint(&edit.before, &edit.after, applying),
            );
        }
        for &ordinal in &plan.ownership_ordinals {
            let edit = &delta.ownerships[ordinal];
            self.ownership_lookup
                .transition(self.ownerships.0.get(&edit.key), None);
        }
        for &ordinal in &plan.ownership_ordinals {
            let edit = &delta.ownerships[ordinal];
            self.ownership_lookup
                .transition(None, target_endpoint(&edit.before, &edit.after, applying));
        }
        commit_claim_counts_ref(
            &mut self.scalar_sequence_occupancy.scheduler,
            &plan.scalar_sequence_claims.0,
        );
        commit_claim_counts_ref(
            &mut self.scalar_sequence_occupancy.public,
            &plan.scalar_sequence_claims.1,
        );
    }

    #[cfg(test)]
    fn commit_legacy_executable_indexes(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
        scalar_sequence_claims: SequenceClaimProjection,
    ) -> Result<(), EngineV2Error> {
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.executable_index_commit_rescans += 1;
        });
        let (scheduler_claims, public_claims) = scalar_sequence_claims;

        let touched_ready = sorted_unique_claim_keys(
            delta
                .instances
                .iter()
                .map(|edit| &edit.instance)
                .chain(delta.ready.iter().map(|edit| &edit.instance))
                .chain(delta.instance_bindings.iter().map(|edit| &edit.instance)),
        );
        let mut ready_transitions = SmallVec::<
            [(InstanceId, BTreeSet<ResourceId>, BTreeSet<ResourceId>);
                INLINE_EXECUTABLE_INDEX_TRANSITIONS],
        >::new();
        for instance in touched_ready {
            let transition = (|| {
                let before = self.ready_resources_for_endpoint(
                    *instance,
                    self.instances.0.get(instance),
                    self.ready.0.get(instance),
                    self.instance_bindings.get(instance).copied(),
                )?;
                let runtime = projected_edit_ref(
                    &self.instances.0,
                    &delta.instances,
                    instance,
                    applying,
                    |edit| &edit.instance,
                    |edit| (&edit.before, &edit.after),
                );
                let ready = projected_edit_ref(
                    &self.ready.0,
                    &delta.ready,
                    instance,
                    applying,
                    |edit| &edit.instance,
                    |edit| (&edit.before, &edit.after),
                );
                let binding = projected_edit_ref(
                    &self.instance_bindings,
                    &delta.instance_bindings,
                    instance,
                    applying,
                    |edit| &edit.instance,
                    |edit| (&edit.before, &edit.after),
                )
                .copied();
                let after =
                    self.ready_resources_for_endpoint(*instance, runtime, ready, binding)?;
                Ok((*instance, before, after))
            })()?;
            ready_transitions.push(transition);
        }

        for instance in sorted_unique_claim_keys(delta.instances.iter().map(|edit| &edit.instance))
        {
            let before = self.instances.0.get(instance);
            let after = projected_edit_ref(
                &self.instances.0,
                &delta.instances,
                instance,
                applying,
                |edit| &edit.instance,
                |edit| (&edit.before, &edit.after),
            );
            self.instance_frontiers.transition(before, after);
        }
        for (instance, before, after) in ready_transitions {
            self.ready_resources.transition(instance, &before, &after);
        }
        for instance in sorted_unique_claim_keys(delta.running.iter().map(|edit| &edit.instance)) {
            let before = self.running.0.get(instance);
            let after = projected_edit_ref(
                &self.running.0,
                &delta.running,
                instance,
                applying,
                |edit| &edit.instance,
                |edit| (&edit.before, &edit.after),
            );
            self.running_public_queues
                .transition(*instance, before, after);
        }
        let ownership_keys =
            sorted_unique_claim_keys(delta.ownerships.iter().map(|edit| &edit.key));
        for key in &ownership_keys {
            self.ownership_lookup
                .transition(self.ownerships.0.get(*key), None);
        }
        for key in ownership_keys {
            let after = projected_edit_ref(
                &self.ownerships.0,
                &delta.ownerships,
                key,
                applying,
                |edit| &edit.key,
                |edit| (&edit.before, &edit.after),
            );
            self.ownership_lookup.transition(None, after);
        }
        commit_claim_counts(
            &mut self.scalar_sequence_occupancy.scheduler,
            scheduler_claims,
        );
        commit_claim_counts(&mut self.scalar_sequence_occupancy.public, public_claims);
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn scalar_sequence_claim_transition(
        &self,
        delta: &TransitionDelta,
        applying: bool,
    ) -> (ScalarSequenceClaims, ScalarSequenceClaims) {
        let mut outgoing = ScalarSequenceClaims::default();
        let mut incoming = ScalarSequenceClaims::default();
        for instance in sorted_unique_claim_keys(delta.ready.iter().map(|edit| &edit.instance)) {
            let projected = projected_edit_ref(
                &self.ready.0,
                &delta.ready,
                instance,
                applying,
                |edit| &edit.instance,
                |edit| (&edit.before, &edit.after),
            );
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                self.ready.0.get(instance),
                projected,
                true,
                ScalarSequenceClaims::ready,
            );
        }
        for instance in sorted_unique_claim_keys(delta.running.iter().map(|edit| &edit.instance)) {
            let projected = projected_edit_ref(
                &self.running.0,
                &delta.running,
                instance,
                applying,
                |edit| &edit.instance,
                |edit| (&edit.before, &edit.after),
            );
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                self.running.0.get(instance),
                projected,
                true,
                ScalarSequenceClaims::running,
            );
        }
        for key in sorted_unique_claim_keys(delta.ownerships.iter().map(|edit| &edit.key)) {
            let projected = projected_edit_ref(
                &self.ownerships.0,
                &delta.ownerships,
                key,
                applying,
                |edit| &edit.key,
                |edit| (&edit.before, &edit.after),
            );
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                self.ownerships.0.get(key),
                projected,
                true,
                ScalarSequenceClaims::ownership,
            );
        }
        for key in sorted_unique_claim_keys(delta.batch_formations.iter().map(|edit| &edit.key)) {
            let projected = projected_edit_ref(
                &self.batch_formations.0,
                &delta.batch_formations,
                key,
                applying,
                |edit| &edit.key,
                |edit| (&edit.before, &edit.after),
            );
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                self.batch_formations.0.get(key),
                projected,
                true,
                ScalarSequenceClaims::batch_formation,
            );
        }
        for key in
            sorted_unique_claim_keys(delta.batch_completion_anchors.iter().map(|edit| &edit.key))
        {
            let projected = projected_edit_ref(
                &self.batch_completion_anchors.0,
                &delta.batch_completion_anchors,
                key,
                applying,
                |edit| &edit.key,
                |edit| (&edit.before, &edit.after),
            );
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                self.batch_completion_anchors.0.get(key),
                projected,
                true,
                ScalarSequenceClaims::batch_completion_anchor,
            );
        }
        for key in sorted_unique_claim_keys(
            delta
                .batch_completion_issuances
                .iter()
                .map(|edit| &edit.key),
        ) {
            let projected = projected_edit_ref(
                &self.batch_completion_issuances.0,
                &delta.batch_completion_issuances,
                key,
                applying,
                |edit| &edit.key,
                |edit| (&edit.before, &edit.after),
            );
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                self.batch_completion_issuances.0.get(key),
                projected,
                true,
                ScalarSequenceClaims::batch_completion_issuance,
            );
        }
        for key in sorted_unique_claim_keys(
            delta
                .batch_completion_dependencies
                .iter()
                .map(|edit| &edit.key),
        ) {
            let projected = projected_edit_ref(
                &self.batch_completion_dependencies.0,
                &delta.batch_completion_dependencies,
                key,
                applying,
                |edit| &edit.key,
                |edit| (&edit.before, &edit.after),
            );
            append_scalar_claim_transition(
                &mut outgoing,
                &mut incoming,
                self.batch_completion_dependencies.0.get(key),
                projected,
                true,
                ScalarSequenceClaims::batch_completion_dependency,
            );
        }
        (outgoing, incoming)
    }

    pub(crate) fn validate_executable_indexes(&self) -> Result<(), EngineV2Error> {
        self.events.validate_indexes()?;
        let mut frontiers = InstanceFrontierIndex::default();
        for instance in self.instances.0.values() {
            frontiers.transition(None, Some(instance));
        }
        let mut ready_resources = ReadyResourceIndex::default();
        for instance in self.ready.0.keys().copied() {
            let resources = self.ready_resources_for_endpoint(
                instance,
                self.instances.0.get(&instance),
                self.ready.0.get(&instance),
                self.instance_bindings.get(&instance).copied(),
            )?;
            ready_resources.transition(instance, &BTreeSet::new(), &resources);
        }
        let mut running_public_queues = RunningPublicQueueIndex::default();
        for running in self.running.0.values() {
            running_public_queues.transition(running.instance, None, Some(running));
        }
        let mut ownership_lookup = OwnershipLookupIndex::default();
        for record in self.ownerships.0.values() {
            ownership_lookup.transition(None, Some(record));
        }
        let scalar_sequence_occupancy = self.rebuilt_scalar_sequence_occupancy()?;
        if self.instance_frontiers != frontiers {
            return Err(executable_index_invariant(
                "instance frontier index diverges from canonical instances",
            ));
        }
        if self.ready_resources != ready_resources {
            return Err(executable_index_invariant(
                "ready-resource index diverges from canonical ready entries",
            ));
        }
        if self.running_public_queues != running_public_queues {
            return Err(executable_index_invariant(
                "running public-queue index diverges from canonical running entries",
            ));
        }
        if self.ownership_lookup != ownership_lookup {
            return Err(executable_index_invariant(
                "ownership lookup index diverges from canonical ownership records",
            ));
        }
        if self.scalar_sequence_occupancy != scalar_sequence_occupancy {
            return Err(executable_index_invariant(
                "scalar sequence occupancy index diverges from canonical scheduler stores",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn executable_indexes_for_test(
        &self,
    ) -> (
        InstanceFrontierIndex,
        ReadyResourceIndex,
        OwnershipLookupIndex,
    ) {
        (
            self.instance_frontiers.clone(),
            self.ready_resources.clone(),
            self.ownership_lookup.clone(),
        )
    }

    #[cfg(test)]
    pub(crate) fn rebuild_executable_indexes_for_setup(&mut self) {
        self.rebuild_executable_indexes_from_state()
            .expect("test setup has valid executable indexes");
        self.scheduler_choice_frontier.advance();
    }

    pub(in crate::engine_v2::scheduler::state) fn rebuild_executable_indexes_from_state(
        &mut self,
    ) -> Result<(), EngineV2Error> {
        self.instance_frontiers = InstanceFrontierIndex::default();
        self.ready_resources = ReadyResourceIndex::default();
        self.running_public_queues = RunningPublicQueueIndex::default();
        self.ownership_lookup = OwnershipLookupIndex::default();
        self.rebuild_scalar_sequence_occupancy()?;
        for instance in self.instances.0.values() {
            self.instance_frontiers.transition(None, Some(instance));
        }
        for instance in self.ready.0.keys().copied().collect::<Vec<_>>() {
            let resources = self.ready_resources_for_endpoint(
                instance,
                self.instances.0.get(&instance),
                self.ready.0.get(&instance),
                self.instance_bindings.get(&instance).copied(),
            )?;
            self.ready_resources
                .transition(instance, &BTreeSet::new(), &resources);
        }
        for running in self.running.0.values() {
            self.running_public_queues
                .transition(running.instance, None, Some(running));
        }
        for record in self.ownerships.0.values() {
            self.ownership_lookup.transition(None, Some(record));
        }
        self.running_allocation_count = self
            .running
            .0
            .values()
            .map(|running| running.allocations.len())
            .try_fold(0_usize, |total, count| total.checked_add(count))
            .ok_or(EngineV2Error::IdentityOverflow("running allocation count"))?;
        self.ownership_allocation_count = self
            .ownerships
            .0
            .values()
            .map(|ownership| ownership.allocations.len())
            .try_fold(0_usize, |total, count| total.checked_add(count))
            .ok_or(EngineV2Error::IdentityOverflow(
                "ownership allocation count",
            ))?;
        Ok(())
    }
}
