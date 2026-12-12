#[cfg(test)]
use super::record_scheduler_preflight_footprint;
use super::{
    commit_change, commit_map_edits, EngineV2Error, PreflightedScalarState, ScalarSequenceClaims,
    ScalarSequenceOccupancyIndex, SchedulerState, TransitionDelta,
};
use crate::engine_v2::scheduler::kernel::{CompactCompletionFrame, CompactMaterializationFrame};
impl SchedulerState {
    #[cfg(test)]
    pub(super) fn commit_delta(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
        commit_resources: bool,
    ) {
        let scalar_commit = {
            let executable_indexes = self
                .preflight_executable_indexes(delta, applying)
                .expect("commit_delta requires preflighted executable index endpoints");
            let scheduler_choice_authority = self
                .scheduler_choice_authority_edit(delta, applying)
                .expect("commit_delta requires a valid scheduler-choice authority");
            Some(
                self.preflight_scalar_commit_state(
                    delta,
                    applying,
                    executable_indexes,
                    scheduler_choice_authority,
                )
                .expect("commit_delta requires projected allocation counts"),
            )
        };
        self.commit_preflighted_delta(delta, applying, commit_resources, scalar_commit);
    }

    pub(super) fn commit_preflighted_delta(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
        commit_resources: bool,
        scalar_commit: Option<PreflightedScalarState>,
    ) {
        self.commit_preflighted_delta_with_qec_endpoints(
            delta,
            applying,
            commit_resources,
            scalar_commit,
            true,
        );
    }

    pub(super) fn commit_preflighted_delta_with_qec_endpoints(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
        commit_resources: bool,
        scalar_commit: Option<PreflightedScalarState>,
        commit_qec_process_endpoints: bool,
    ) {
        let PreflightedScalarState {
            executable_indexes,
            scheduler_choice_authority,
            running_allocation_count,
            ownership_allocation_count,
        } = scalar_commit.expect("ordinary commit requires preflighted scalar state");
        self.commit_preflighted_executable_index_authority(delta, applying, executable_indexes)
            .expect("preflight_delta validated executable index endpoints");
        if applying {
            commit_change(&mut self.now, delta.time.as_ref(), true);
            commit_change(
                &mut self.next_instance,
                delta.instance_frontier.as_ref(),
                true,
            );
            commit_change(
                &mut self.topology_epoch,
                delta.topology_epoch.as_ref(),
                true,
            );
            if commit_resources {
                self.commit_resources(delta, true);
            }
            self.structural_families
                .commit_preflighted(&delta.structural_families, true);
            self.structural_fallbacks
                .commit_fallback_preflighted(&delta.structural_fallbacks, true);
            self.structural_recurrence.commit_preflighted(
                &delta.structural_completion_tables,
                &delta.structural_recurrences,
                &delta.structural_lifecycles,
                &delta.structural_continuations,
                true,
            );
            self.structural_sticky_bindings
                .commit_preflighted(&delta.structural_sticky_bindings, true);
            if commit_qec_process_endpoints {
                self.qec.commit_preflighted(&delta.qec_processes, true);
            }
            self.qec
                .commit_buffer_token_preflighted(&delta.qec_buffer_tokens, true);
            commit_map_edits(&mut self.instances.0, &delta.instances, true, |edit| {
                (edit.instance, &edit.before, &edit.after)
            });
            commit_map_edits(&mut self.ready.0, &delta.ready, true, |edit| {
                (edit.instance, &edit.before, &edit.after)
            });
            commit_map_edits(&mut self.running.0, &delta.running, true, |edit| {
                (edit.instance, &edit.before, &edit.after)
            });
            commit_map_edits(&mut self.cursors.0, &delta.cursors, true, |edit| {
                (edit.cursor, &edit.before, &edit.after)
            });
            commit_map_edits(&mut self.ownerships.0, &delta.ownerships, true, |edit| {
                (edit.key.clone(), &edit.before, &edit.after)
            });
            commit_map_edits(
                &mut self.batch_formations.0,
                &delta.batch_formations,
                true,
                |edit| (edit.key, &edit.before, &edit.after),
            );
            commit_map_edits(
                &mut self.batch_completion_anchors.0,
                &delta.batch_completion_anchors,
                true,
                |edit| (edit.key, &edit.before, &edit.after),
            );
            commit_map_edits(
                &mut self.batch_completion_dependencies.0,
                &delta.batch_completion_dependencies,
                true,
                |edit| (edit.key, &edit.before, &edit.after),
            );
            self.commit_batch_completion_issuances(delta, true);
            commit_map_edits(
                &mut self.resource_bindings,
                &delta.resource_bindings,
                true,
                |edit| (edit.key.clone(), &edit.before, &edit.after),
            );
            commit_map_edits(
                &mut self.instance_bindings,
                &delta.instance_bindings,
                true,
                |edit| (edit.instance, &edit.before, &edit.after),
            );
            self.commit_events(delta, true);
            self.commit_sequence(delta, true);
            self.commit_diagnostics(delta, true);
        } else {
            self.commit_diagnostics(delta, false);
            self.commit_sequence(delta, false);
            self.commit_events(delta, false);
            commit_map_edits(
                &mut self.instance_bindings,
                &delta.instance_bindings,
                false,
                |edit| (edit.instance, &edit.before, &edit.after),
            );
            commit_map_edits(
                &mut self.resource_bindings,
                &delta.resource_bindings,
                false,
                |edit| (edit.key.clone(), &edit.before, &edit.after),
            );
            self.commit_batch_completion_issuances(delta, false);
            commit_map_edits(
                &mut self.batch_completion_dependencies.0,
                &delta.batch_completion_dependencies,
                false,
                |edit| (edit.key, &edit.before, &edit.after),
            );
            commit_map_edits(
                &mut self.batch_completion_anchors.0,
                &delta.batch_completion_anchors,
                false,
                |edit| (edit.key, &edit.before, &edit.after),
            );
            commit_map_edits(
                &mut self.batch_formations.0,
                &delta.batch_formations,
                false,
                |edit| (edit.key, &edit.before, &edit.after),
            );
            commit_map_edits(&mut self.ownerships.0, &delta.ownerships, false, |edit| {
                (edit.key.clone(), &edit.before, &edit.after)
            });
            commit_map_edits(&mut self.cursors.0, &delta.cursors, false, |edit| {
                (edit.cursor, &edit.before, &edit.after)
            });
            commit_map_edits(&mut self.running.0, &delta.running, false, |edit| {
                (edit.instance, &edit.before, &edit.after)
            });
            commit_map_edits(&mut self.ready.0, &delta.ready, false, |edit| {
                (edit.instance, &edit.before, &edit.after)
            });
            commit_map_edits(&mut self.instances.0, &delta.instances, false, |edit| {
                (edit.instance, &edit.before, &edit.after)
            });
            self.qec
                .commit_buffer_token_preflighted(&delta.qec_buffer_tokens, false);
            debug_assert!(
                commit_qec_process_endpoints,
                "rollback requires materialized QEC endpoints"
            );
            self.qec.commit_preflighted(&delta.qec_processes, false);
            self.structural_sticky_bindings
                .commit_preflighted(&delta.structural_sticky_bindings, false);
            self.structural_recurrence.commit_preflighted(
                &delta.structural_completion_tables,
                &delta.structural_recurrences,
                &delta.structural_lifecycles,
                &delta.structural_continuations,
                false,
            );
            self.structural_fallbacks
                .commit_fallback_preflighted(&delta.structural_fallbacks, false);
            self.structural_families
                .commit_preflighted(&delta.structural_families, false);
            self.commit_resources(delta, false);
            commit_change(
                &mut self.topology_epoch,
                delta.topology_epoch.as_ref(),
                false,
            );
            commit_change(
                &mut self.next_instance,
                delta.instance_frontier.as_ref(),
                false,
            );
            commit_change(&mut self.now, delta.time.as_ref(), false);
        }
        self.running_allocation_count = running_allocation_count;
        self.ownership_allocation_count = ownership_allocation_count;
        self.scheduler_choice_frontier
            .commit_preflighted(&scheduler_choice_authority, applying);
    }

    pub(super) fn commit_preflighted_prepared_admission_delta(
        &mut self,
        delta: &TransitionDelta,
        scalar_commit: PreflightedScalarState,
    ) {
        let PreflightedScalarState {
            executable_indexes,
            scheduler_choice_authority,
            running_allocation_count,
            ownership_allocation_count,
        } = scalar_commit;
        self.commit_preflighted_executable_index_authority(delta, true, executable_indexes)
            .expect("prepared admission preflight validated executable index endpoints");
        self.structural_recurrence.commit_preflighted(
            &[],
            &[],
            &delta.structural_lifecycles,
            &[],
            true,
        );
        self.qec.commit_preflighted(&delta.qec_processes, true);
        self.qec
            .commit_buffer_token_preflighted(&delta.qec_buffer_tokens, true);
        commit_map_edits(&mut self.instances.0, &delta.instances, true, |edit| {
            (edit.instance, &edit.before, &edit.after)
        });
        commit_map_edits(&mut self.ready.0, &delta.ready, true, |edit| {
            (edit.instance, &edit.before, &edit.after)
        });
        commit_map_edits(&mut self.running.0, &delta.running, true, |edit| {
            (edit.instance, &edit.before, &edit.after)
        });
        commit_map_edits(&mut self.ownerships.0, &delta.ownerships, true, |edit| {
            (edit.key.clone(), &edit.before, &edit.after)
        });
        self.commit_events(delta, true);
        self.commit_sequence(delta, true);
        self.commit_diagnostics(delta, true);
        self.running_allocation_count = running_allocation_count;
        self.ownership_allocation_count = ownership_allocation_count;
        self.scheduler_choice_frontier
            .commit_preflighted(&scheduler_choice_authority, true);
    }

    pub(super) fn commit_preflighted_sealed_completion_delta(
        &mut self,
        delta: &TransitionDelta,
        scalar_commit: PreflightedScalarState,
    ) {
        let PreflightedScalarState {
            executable_indexes,
            scheduler_choice_authority,
            running_allocation_count,
            ownership_allocation_count,
        } = scalar_commit;
        self.commit_preflighted_executable_index_authority(delta, true, executable_indexes)
            .expect("sealed completion preflight validated executable index endpoints");
        self.qec.commit_preflighted(&delta.qec_processes, true);
        self.qec
            .commit_buffer_token_preflighted(&delta.qec_buffer_tokens, true);
        commit_map_edits(&mut self.instances.0, &delta.instances, true, |edit| {
            (edit.instance, &edit.before, &edit.after)
        });
        commit_map_edits(&mut self.running.0, &delta.running, true, |edit| {
            (edit.instance, &edit.before, &edit.after)
        });
        self.commit_events(delta, true);
        self.commit_sequence(delta, true);
        let count = self
            .diagnostics
            .boundary_reasons
            .entry(delta.boundary.clone())
            .or_default();
        *count = count
            .checked_add(1)
            .expect("sealed completion preflight validated diagnostic addition");
        self.running_allocation_count = running_allocation_count;
        self.ownership_allocation_count = ownership_allocation_count;
        self.scheduler_choice_frontier
            .commit_preflighted(&scheduler_choice_authority, true);
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.prepared_completion_direct_commits += 1;
        });
    }

    pub(super) fn commit_preflighted_sealed_materialization_delta(
        &mut self,
        delta: &TransitionDelta,
        scalar_commit: PreflightedScalarState,
    ) {
        let PreflightedScalarState {
            executable_indexes,
            scheduler_choice_authority,
            running_allocation_count,
            ownership_allocation_count,
        } = scalar_commit;
        self.commit_preflighted_executable_index_authority(delta, true, executable_indexes)
            .expect("sealed materialization preflight validated executable index endpoints");
        commit_change(
            &mut self.next_instance,
            delta.instance_frontier.as_ref(),
            true,
        );
        commit_map_edits(&mut self.instances.0, &delta.instances, true, |edit| {
            (edit.instance, &edit.before, &edit.after)
        });
        commit_map_edits(&mut self.ready.0, &delta.ready, true, |edit| {
            (edit.instance, &edit.before, &edit.after)
        });
        commit_map_edits(&mut self.cursors.0, &delta.cursors, true, |edit| {
            (edit.cursor, &edit.before, &edit.after)
        });
        self.commit_events(delta, true);
        self.commit_sequence(delta, true);
        self.commit_diagnostics(delta, true);
        self.running_allocation_count = running_allocation_count;
        self.ownership_allocation_count = ownership_allocation_count;
        self.scheduler_choice_frontier
            .commit_preflighted(&scheduler_choice_authority, true);
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.prepared_materialization_direct_commits += 1;
        });
    }

    pub(super) fn commit_preflighted_compact_completion_frame(
        &mut self,
        frame: &mut CompactCompletionFrame,
        scalar_commit: PreflightedScalarState,
    ) {
        let PreflightedScalarState {
            executable_indexes,
            scheduler_choice_authority,
            running_allocation_count,
            ownership_allocation_count,
        } = scalar_commit;
        self.commit_preflighted_compact_completion_executable_indexes(
            frame,
            executable_indexes.into_owned(),
        )
        .expect("sealed completion preflight validated compact executable index endpoints");
        if let Some(prepared) = frame.prepared_qec_process.as_ref() {
            debug_assert!(frame.qec_processes.is_empty());
            self.qec
                .commit_preflighted(std::slice::from_ref(prepared.edit()), true);
        } else {
            self.qec.commit_preflighted(&frame.qec_processes, true);
        }
        self.qec
            .commit_buffer_token_preflighted(&frame.qec_buffer_tokens, true);
        let instance = frame
            .instance
            .as_ref()
            .expect("sealed compact completion owns one instance endpoint");
        instance.commit_preflighted(self);
        let running = frame
            .running
            .as_mut()
            .expect("sealed compact completion owns one running endpoint");
        let resident = self
            .running
            .0
            .remove(&running.instance)
            .expect("sealed completion preflight validated the running endpoint");
        debug_assert!(running
            .before
            .as_ref()
            .is_none_or(|planned| planned == &resident));
        running.before = Some(resident);
        if let Some(scheduled) = frame.scheduled.as_ref() {
            self.events.push(scheduled.clone());
        }
        if let Some(consumed) = frame.consumed.as_ref() {
            let removed = self.events.remove_exact(consumed);
            debug_assert!(removed);
        }
        if let Some(sequence) = frame.sequence.as_ref() {
            self.next_sequence = sequence.after;
        }
        let reason =
            crate::engine_v2::BoundaryReason::Event(crate::engine_v2::EventPhase::Completion);
        let count = self.diagnostics.boundary_reasons.entry(reason).or_default();
        *count = count
            .checked_add(1)
            .expect("sealed completion preflight validated diagnostic addition");
        self.running_allocation_count = running_allocation_count;
        self.ownership_allocation_count = ownership_allocation_count;
        self.scheduler_choice_frontier
            .commit_preflighted(&scheduler_choice_authority, true);
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.prepared_completion_direct_commits += 1;
        });
    }

    pub(super) fn commit_preflighted_compact_materialization_frame(
        &mut self,
        frame: &mut CompactMaterializationFrame,
        scalar_commit: PreflightedScalarState,
    ) {
        let PreflightedScalarState {
            executable_indexes,
            scheduler_choice_authority,
            running_allocation_count,
            ownership_allocation_count,
        } = scalar_commit;
        self.commit_preflighted_compact_materialization_executable_indexes(
            frame,
            executable_indexes.into_owned(),
        )
        .expect("sealed materialization preflight validated compact executable index endpoints");
        commit_change(
            &mut self.next_instance,
            frame.instance_frontier.as_ref(),
            true,
        );
        commit_map_edits(&mut self.instances.0, &frame.instances, true, |edit| {
            (edit.instance, &edit.before, &edit.after)
        });
        commit_map_edits(&mut self.ready.0, &frame.ready, true, |edit| {
            (edit.instance, &edit.before, &edit.after)
        });
        commit_map_edits(&mut self.cursors.0, &frame.cursors, true, |edit| {
            (edit.cursor, &edit.before, &edit.after)
        });
        if let Some(consumed) = frame.consumed.as_ref() {
            let removed = self.events.remove_exact(consumed);
            debug_assert!(removed);
        }
        if let Some(sequence) = frame.sequence.as_ref() {
            self.next_sequence = sequence.after;
        }
        if let Some(queue_sequence) = frame.queue_sequence.as_ref() {
            self.next_queue_sequence = queue_sequence.after;
        }
        let reason =
            crate::engine_v2::BoundaryReason::Event(crate::engine_v2::EventPhase::Materialization);
        let count = self.diagnostics.boundary_reasons.entry(reason).or_default();
        *count = count
            .checked_add(1)
            .expect("sealed materialization preflight validated diagnostic addition");
        self.running_allocation_count = running_allocation_count;
        self.ownership_allocation_count = ownership_allocation_count;
        self.scheduler_choice_frontier
            .commit_preflighted(&scheduler_choice_authority, true);
        #[cfg(test)]
        record_scheduler_preflight_footprint(|footprint| {
            footprint.prepared_materialization_direct_commits += 1;
        });
    }

    pub(super) fn rebuilt_scalar_sequence_occupancy(
        &self,
    ) -> Result<ScalarSequenceOccupancyIndex, EngineV2Error> {
        let mut claims = ScalarSequenceClaims::default();
        for ready in self.ready.0.values() {
            claims.ready(ready);
        }
        for running in self.running.0.values() {
            claims.running(running);
        }
        for ownership in self.ownerships.0.values() {
            claims.ownership(ownership);
        }
        for formation in self.batch_formations.0.values() {
            claims.batch_formation(formation);
        }
        for anchor in self.batch_completion_anchors.0.values() {
            claims.batch_completion_anchor(anchor);
        }
        for issuance in self.batch_completion_issuances.0.values() {
            claims.batch_completion_issuance(issuance);
        }
        for dependency in self.batch_completion_dependencies.0.values() {
            claims.batch_completion_dependency(dependency);
        }
        let mut occupancy = ScalarSequenceOccupancyIndex::default();
        occupancy.transition_claims(&[], &claims.scheduler, &[], &claims.public)?;
        Ok(occupancy)
    }

    pub(crate) fn rebuild_scalar_sequence_occupancy(&mut self) -> Result<(), EngineV2Error> {
        self.scalar_sequence_occupancy = self.rebuilt_scalar_sequence_occupancy()?;
        Ok(())
    }

    pub(super) fn commit_batch_completion_issuances(
        &mut self,
        delta: &TransitionDelta,
        applying: bool,
    ) {
        commit_map_edits(
            &mut self.batch_completion_issuances.0,
            &delta.batch_completion_issuances,
            applying,
            |edit| (edit.key, &edit.before, &edit.after),
        );
    }

    pub(super) fn commit_resources(&mut self, delta: &TransitionDelta, applying: bool) {
        let mut operations = delta.resource_operations.iter().collect::<Vec<_>>();
        if !applying {
            operations.reverse();
        }
        self.resources
            .commit_preflighted_bundle_operation_chain(&operations, !applying);
    }

    pub(super) fn commit_events(&mut self, delta: &TransitionDelta, applying: bool) {
        if applying {
            for event in &delta.scheduled {
                self.events.push(event.clone());
            }
            for event in &delta.consumed {
                let removed = self.events.remove_exact(event);
                debug_assert!(removed);
            }
        } else {
            for event in delta.consumed.iter().rev() {
                self.events.push(event.clone());
            }
            for event in delta.scheduled.iter().rev() {
                let removed = self.events.remove_exact(event);
                debug_assert!(removed);
            }
        }
    }

    pub(super) fn commit_sequence(&mut self, delta: &TransitionDelta, applying: bool) {
        if let Some(change) = &delta.sequence {
            self.next_sequence = if applying {
                change.after
            } else {
                change.before
            };
        }
        if let Some(change) = &delta.queue_sequence {
            self.next_queue_sequence = if applying {
                change.after
            } else {
                change.before
            };
        }
    }

    pub(super) fn commit_diagnostics(&mut self, delta: &TransitionDelta, applying: bool) {
        let reasons = delta.diagnostic_reasons();
        if applying {
            for reason in reasons {
                let count = self
                    .diagnostics
                    .boundary_reasons
                    .entry(reason.clone())
                    .or_default();
                *count = count
                    .checked_add(1)
                    .expect("preflight_delta validated diagnostic addition");
            }
        } else {
            for reason in reasons.rev() {
                let remove = {
                    let count = self
                        .diagnostics
                        .boundary_reasons
                        .get_mut(reason)
                        .expect("preflight_delta validated diagnostic subtraction");
                    if *count == 1 {
                        true
                    } else {
                        *count -= 1;
                        false
                    }
                };
                if remove {
                    self.diagnostics.boundary_reasons.remove(reason);
                }
            }
        }
    }
}
