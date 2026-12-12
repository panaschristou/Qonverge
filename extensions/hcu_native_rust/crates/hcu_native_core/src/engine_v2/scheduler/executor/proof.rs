use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use super::super::SchedulerState;
use super::{DenseEditBinding, DenseSchedulerColumns, DenseSchedulerIndexes, DenseStore};

const DENSE_STORES: [DenseStore; 9] = [
    DenseStore::Cursors,
    DenseStore::Instances,
    DenseStore::Ready,
    DenseStore::Running,
    DenseStore::Ownerships,
    DenseStore::BatchFormations,
    DenseStore::BatchCompletionAnchors,
    DenseStore::BatchCompletionIssuances,
    DenseStore::BatchCompletionDependencies,
];

/// Non-semantic mutation identity for a proof-bearing derived structure.
///
/// A mutable access advances `generation`. Clones share one allocation but
/// receive a unique branch from the family counter, so independently cloned
/// state cannot inherit another state's proof authority. Exhausting either
/// counter rotates to a fresh branch; exhausting the complete branch space
/// poisons the authority so it can never authorize proof reuse.
pub(in crate::engine_v2::scheduler) struct MutationAuthority {
    family: OnceLock<Arc<MutationFamily>>,
    branch: u64,
    generation: u64,
}

struct MutationFamily {
    next_branch: AtomicU64,
}

impl MutationFamily {
    fn next_branch(&self) -> Option<u64> {
        self.next_branch
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                next.checked_add(1)
            })
            .ok()
    }
}

impl Default for MutationAuthority {
    fn default() -> Self {
        Self {
            family: OnceLock::new(),
            branch: 1,
            generation: 0,
        }
    }
}

impl Clone for MutationAuthority {
    fn clone(&self) -> Self {
        let Some(family) = self.family.get() else {
            return Self::default();
        };
        let cloned_family = OnceLock::new();
        let _ = cloned_family.set(Arc::clone(family));
        Self {
            branch: family.next_branch().unwrap_or(0),
            family: cloned_family,
            generation: 0,
        }
    }
}

impl fmt::Debug for MutationAuthority {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("MutationAuthority(..)")
    }
}

// Mutation authority is derived cache state and must not alter semantic or
// test-oracle equality of canonical/dense values.
impl PartialEq for MutationAuthority {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for MutationAuthority {}

impl MutationAuthority {
    fn family(&self) -> &Arc<MutationFamily> {
        self.family.get_or_init(|| {
            Arc::new(MutationFamily {
                next_branch: AtomicU64::new(2),
            })
        })
    }

    pub(in crate::engine_v2::scheduler) fn mark_mutated(&mut self) {
        if self.branch == 0 {
            return;
        }
        let _ = self.family();
        match self.generation.checked_add(1) {
            Some(generation) => self.generation = generation,
            None => {
                let branch = self.family().next_branch().unwrap_or(0);
                self.branch = branch;
                self.generation = 0;
            }
        }
    }

    fn version(&self) -> MutationVersion {
        MutationVersion {
            family: Arc::clone(self.family()),
            branch: self.branch,
            generation: self.generation,
        }
    }

    fn matches(&self, version: &MutationVersion) -> bool {
        let Some(family) = self.family.get() else {
            return false;
        };
        self.branch != 0
            && Arc::ptr_eq(family, &version.family)
            && self.branch == version.branch
            && self.generation == version.generation
    }
}

#[derive(Clone)]
struct MutationVersion {
    family: Arc<MutationFamily>,
    branch: u64,
    generation: u64,
}

impl MutationVersion {
    fn refresh(&mut self, authority: &MutationAuthority) {
        let same_branch = authority.family.get().is_some_and(|family| {
            self.branch != 0
                && authority.branch != 0
                && Arc::ptr_eq(&self.family, family)
                && self.branch == authority.branch
        });
        if same_branch {
            self.generation = authority.generation;
        } else {
            *self = authority.version();
        }
    }
}

#[derive(Clone)]
struct DensePartitionProof {
    store: DenseStore,
    canonical: MutationVersion,
    identity: MutationVersion,
    value: MutationVersion,
}

impl DensePartitionProof {
    fn capture(
        store: DenseStore,
        state: &SchedulerState,
        indexes: &DenseSchedulerIndexes,
        columns: &DenseSchedulerColumns,
    ) -> Self {
        let (canonical, identity, value) = partition_authorities(store, state, indexes, columns);
        Self {
            store,
            canonical: canonical.version(),
            identity: identity.version(),
            value: value.version(),
        }
    }

    fn refresh(
        &mut self,
        state: &SchedulerState,
        indexes: &DenseSchedulerIndexes,
        columns: &DenseSchedulerColumns,
    ) {
        let (canonical, identity, value) =
            partition_authorities(self.store, state, indexes, columns);
        self.canonical.refresh(canonical);
        self.identity.refresh(identity);
        self.value.refresh(value);
    }

    fn matches(
        &self,
        state: &SchedulerState,
        indexes: &DenseSchedulerIndexes,
        columns: &DenseSchedulerColumns,
    ) -> bool {
        let (canonical, identity, value) =
            partition_authorities(self.store, state, indexes, columns);
        canonical.matches(&self.canonical)
            && identity.matches(&self.identity)
            && value.matches(&self.value)
    }
}

#[derive(Clone, Default)]
pub(crate) struct DenseInvariantProofLedger {
    dense_mirror: Option<[DensePartitionProof; DENSE_STORES.len()]>,
}

impl fmt::Debug for DenseInvariantProofLedger {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DenseInvariantProofLedger")
            .field("certified", &self.dense_mirror.is_some())
            .finish()
    }
}

impl DenseInvariantProofLedger {
    pub(crate) fn certify_dense_mirror(
        &mut self,
        state: &SchedulerState,
        indexes: &DenseSchedulerIndexes,
        columns: &DenseSchedulerColumns,
    ) {
        match &mut self.dense_mirror {
            Some(partitions) => {
                for partition in partitions {
                    partition.refresh(state, indexes, columns);
                }
            }
            None => {
                self.dense_mirror = Some(
                    DENSE_STORES
                        .map(|store| DensePartitionProof::capture(store, state, indexes, columns)),
                );
            }
        }
        record_proof_updates(DENSE_STORES.len());
    }

    pub(in crate::engine_v2::scheduler) fn refresh_after_checked_commit(
        &mut self,
        state: &SchedulerState,
        indexes: &DenseSchedulerIndexes,
        columns: &DenseSchedulerColumns,
        bindings: &[DenseEditBinding],
        replaced_all: bool,
    ) {
        let Some(partitions) = &mut self.dense_mirror else {
            self.certify_dense_mirror(state, indexes, columns);
            return;
        };
        let touched = if replaced_all {
            u16::MAX
        } else {
            bindings
                .iter()
                .fold(0_u16, |mask, binding| mask | dense_store_bit(binding.store))
        };
        let mut updated = 0_usize;
        for partition in partitions {
            if touched & dense_store_bit(partition.store) != 0 {
                partition.refresh(state, indexes, columns);
                updated = updated
                    .checked_add(1)
                    .expect("proof partition update count overflowed");
            }
        }
        record_proof_updates(updated);
    }

    pub(crate) fn proves_dense_mirror(
        &self,
        state: &SchedulerState,
        indexes: &DenseSchedulerIndexes,
        columns: &DenseSchedulerColumns,
    ) -> bool {
        let mut checked = 0_usize;
        let matches = self.dense_mirror.as_ref().is_some_and(|partitions| {
            for partition in partitions {
                checked = checked
                    .checked_add(1)
                    .expect("proof partition check count overflowed");
                if !partition.matches(state, indexes, columns) {
                    return false;
                }
            }
            true
        });
        record_proof_match(matches, checked);
        matches
    }
}

fn dense_store_bit(store: DenseStore) -> u16 {
    match store {
        DenseStore::Cursors => 1 << 0,
        DenseStore::Instances => 1 << 1,
        DenseStore::Ready => 1 << 2,
        DenseStore::Running => 1 << 3,
        DenseStore::Ownerships => 1 << 4,
        DenseStore::BatchFormations => 1 << 5,
        DenseStore::BatchCompletionAnchors => 1 << 6,
        DenseStore::BatchCompletionIssuances => 1 << 7,
        DenseStore::BatchCompletionDependencies => 1 << 8,
    }
}

fn partition_authorities<'a>(
    store: DenseStore,
    state: &'a SchedulerState,
    indexes: &'a DenseSchedulerIndexes,
    columns: &'a DenseSchedulerColumns,
) -> (
    &'a MutationAuthority,
    &'a MutationAuthority,
    &'a MutationAuthority,
) {
    match store {
        DenseStore::Cursors => (
            state.cursors.0.mutation_authority(),
            indexes.cursors.mutation_authority(),
            columns.cursors.mutation_authority(),
        ),
        DenseStore::Instances => (
            state.instances.0.mutation_authority(),
            indexes.instances.mutation_authority(),
            columns.instances.mutation_authority(),
        ),
        DenseStore::Ready => (
            state.ready.0.mutation_authority(),
            indexes.ready.mutation_authority(),
            columns.ready.mutation_authority(),
        ),
        DenseStore::Running => (
            state.running.0.mutation_authority(),
            indexes.running.mutation_authority(),
            columns.running.mutation_authority(),
        ),
        DenseStore::Ownerships => (
            state.ownerships.0.mutation_authority(),
            indexes.ownerships.mutation_authority(),
            columns.ownerships.mutation_authority(),
        ),
        DenseStore::BatchFormations => (
            state.batch_formations.0.mutation_authority(),
            indexes.batch_formations.mutation_authority(),
            columns.batch_formations.mutation_authority(),
        ),
        DenseStore::BatchCompletionAnchors => (
            state.batch_completion_anchors.0.mutation_authority(),
            indexes.batch_completion_anchors.mutation_authority(),
            columns.batch_completion_anchors.mutation_authority(),
        ),
        DenseStore::BatchCompletionIssuances => (
            state.batch_completion_issuances.0.mutation_authority(),
            indexes.batch_completion_issuances.mutation_authority(),
            columns.batch_completion_issuances.mutation_authority(),
        ),
        DenseStore::BatchCompletionDependencies => (
            state.batch_completion_dependencies.0.mutation_authority(),
            indexes.batch_completion_dependencies.mutation_authority(),
            columns.batch_completion_dependencies.mutation_authority(),
        ),
    }
}

fn record_proof_match(hit: bool, partition_checks: usize) {
    crate::engine_v2::foundation::performance_instrumentation::record_ccee_telemetry(|telemetry| {
        let counter = if hit {
            &mut telemetry.proof_token_hits
        } else {
            &mut telemetry.proof_token_misses
        };
        *counter = counter
            .checked_add(1)
            .expect("proof-token match telemetry overflowed");
        telemetry.proof_partition_checks = telemetry
            .proof_partition_checks
            .checked_add(
                u64::try_from(partition_checks).expect("proof partition check count exceeds u64"),
            )
            .expect("proof partition check telemetry overflowed");
    });
}

fn record_proof_updates(partitions: usize) {
    crate::engine_v2::foundation::performance_instrumentation::record_ccee_telemetry(|telemetry| {
        telemetry.proof_token_updates = telemetry
            .proof_token_updates
            .checked_add(
                u64::try_from(partitions).expect("proof partition update count exceeds u64"),
            )
            .expect("proof-token update telemetry overflowed");
    });
}

pub(crate) fn record_dense_mirror_audit(entries_visited: usize, mismatch: bool) {
    crate::engine_v2::foundation::performance_instrumentation::record_ccee_telemetry(|telemetry| {
        telemetry.proof_token_audits = telemetry
            .proof_token_audits
            .checked_add(1)
            .expect("proof-token audit telemetry overflowed");
        telemetry.proof_audit_entries_visited = telemetry
            .proof_audit_entries_visited
            .checked_add(
                u64::try_from(entries_visited).expect("proof audit entry count exceeds u64"),
            )
            .expect("proof audit entry telemetry overflowed");
        if mismatch {
            telemetry.proof_audit_mismatches = telemetry
                .proof_audit_mismatches
                .checked_add(1)
                .expect("proof audit mismatch telemetry overflowed");
        }
    });
}
