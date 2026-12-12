//! Test-only resource-catalog work counters used by exact performance diagnostics.

use std::cell::Cell;

use super::{ResourceArbiter, ResourceBundleOperation, ResourceOperationKind};
use crate::test_allocator::AllocationSnapshot;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct CatalogHotPathFootprint {
    pub full_catalog_scans: usize,
    pub resource_entry_visits: usize,
    pub allocation_owner_visits: usize,
    pub catalog_clones: usize,
    pub catalog_clone_resource_entries: usize,
    pub catalog_clone_allocation_owners: usize,
    pub arbiter_clones: usize,
    pub before_endpoint_validations: usize,
    pub after_endpoint_validations: usize,
    pub structural_validation_tree_indexes: usize,
    pub admission_validation_calls: usize,
    pub admission_validation_resource_lookups: usize,
    pub admission_validation_arbiter_calls: usize,
    pub admission_planning_calls: usize,
    pub admission_planning_resource_lookups: usize,
    /// Capacity, exclusive, replicated, divisible, preemptive, partitioned,
    /// route, buffer, batch, and lock planning visits, respectively.
    pub admission_planning_arbiter_kinds: [usize; 10],
    pub admission_structure_validations: usize,
    pub admission_structure_allocation_visits: usize,
    pub admission_endpoint_validations: usize,
    pub admission_endpoint_effect_visits: usize,
    pub admission_endpoint_mapping_visits: usize,
    pub boundary_index_set_calls: usize,
    pub boundary_index_unchanged_sets: usize,
    pub boundary_index_mutations: usize,
    /// Validation/prescreen, scratch reset, family planning, sealing, and
    /// prepared-authority construction for flat compact admissions.
    pub compact_admission_stage_allocated_bytes: [u64; 5],
    pub compact_admission_stage_allocation_calls: [u64; 5],
    pub compact_admission_stage_calls: [u64; 5],
}

thread_local! {
    static CATALOG_HOT_PATH_FOOTPRINT: Cell<CatalogHotPathFootprint> =
        const { Cell::new(CatalogHotPathFootprint {
            full_catalog_scans: 0,
            resource_entry_visits: 0,
            allocation_owner_visits: 0,
            catalog_clones: 0,
            catalog_clone_resource_entries: 0,
            catalog_clone_allocation_owners: 0,
            arbiter_clones: 0,
            before_endpoint_validations: 0,
            after_endpoint_validations: 0,
            structural_validation_tree_indexes: 0,
            admission_validation_calls: 0,
            admission_validation_resource_lookups: 0,
            admission_validation_arbiter_calls: 0,
            admission_planning_calls: 0,
            admission_planning_resource_lookups: 0,
            admission_planning_arbiter_kinds: [0; 10],
            admission_structure_validations: 0,
            admission_structure_allocation_visits: 0,
            admission_endpoint_validations: 0,
            admission_endpoint_effect_visits: 0,
            admission_endpoint_mapping_visits: 0,
            boundary_index_set_calls: 0,
            boundary_index_unchanged_sets: 0,
            boundary_index_mutations: 0,
            compact_admission_stage_allocated_bytes: [0; 5],
            compact_admission_stage_allocation_calls: [0; 5],
            compact_admission_stage_calls: [0; 5],
        }) };
    static COMPACT_ADMISSION_STAGE_TRACKING: Cell<bool> = const { Cell::new(false) };
}

pub(crate) fn reset_catalog_hot_path_footprint() {
    CATALOG_HOT_PATH_FOOTPRINT.set(CatalogHotPathFootprint::default());
}

pub(crate) fn catalog_hot_path_footprint() -> CatalogHotPathFootprint {
    CATALOG_HOT_PATH_FOOTPRINT.get()
}

pub(crate) fn set_compact_admission_stage_tracking(enabled: bool) {
    COMPACT_ADMISSION_STAGE_TRACKING.set(enabled);
}

pub(super) fn compact_admission_stage_snapshot() -> Option<AllocationSnapshot> {
    COMPACT_ADMISSION_STAGE_TRACKING
        .get()
        .then(crate::test_allocator::snapshot)
}

pub(super) fn record_resource_entry_visit() {
    CATALOG_HOT_PATH_FOOTPRINT.set(CATALOG_HOT_PATH_FOOTPRINT.get().with_resource_entry_visit());
}

pub(super) fn record_full_catalog_scan() {
    CATALOG_HOT_PATH_FOOTPRINT.set(CATALOG_HOT_PATH_FOOTPRINT.get().with_full_catalog_scan());
}

pub(super) fn record_allocation_owner_visit() {
    CATALOG_HOT_PATH_FOOTPRINT.set(
        CATALOG_HOT_PATH_FOOTPRINT
            .get()
            .with_allocation_owner_visit(),
    );
}

pub(super) fn record_catalog_clone(resource_entries: usize, allocation_owners: usize) {
    CATALOG_HOT_PATH_FOOTPRINT.set(
        CATALOG_HOT_PATH_FOOTPRINT
            .get()
            .with_catalog_clone(resource_entries, allocation_owners),
    );
}

pub(super) fn record_arbiter_clone() {
    CATALOG_HOT_PATH_FOOTPRINT.set(CATALOG_HOT_PATH_FOOTPRINT.get().with_arbiter_clone());
}

pub(super) fn record_endpoint_validation(operation: &ResourceBundleOperation, applied: bool) {
    CATALOG_HOT_PATH_FOOTPRINT.set(
        CATALOG_HOT_PATH_FOOTPRINT
            .get()
            .with_endpoint_validation(operation, applied),
    );
}

pub(super) fn record_bundle_structure_validation(operation: &ResourceBundleOperation) {
    CATALOG_HOT_PATH_FOOTPRINT.set(
        CATALOG_HOT_PATH_FOOTPRINT
            .get()
            .with_bundle_structure_validation(operation),
    );
}

pub(super) fn record_structural_validation_tree_index() {
    CATALOG_HOT_PATH_FOOTPRINT.set(
        CATALOG_HOT_PATH_FOOTPRINT
            .get()
            .with_structural_validation_tree_index(),
    );
}

pub(super) fn record_admission_validation_call() {
    CATALOG_HOT_PATH_FOOTPRINT.set(
        CATALOG_HOT_PATH_FOOTPRINT
            .get()
            .with_admission_validation_call(),
    );
}

pub(super) fn record_admission_validation_resource_lookup() {
    CATALOG_HOT_PATH_FOOTPRINT.set(
        CATALOG_HOT_PATH_FOOTPRINT
            .get()
            .with_admission_validation_resource_lookup(),
    );
}

pub(super) fn record_admission_validation_arbiter_call() {
    CATALOG_HOT_PATH_FOOTPRINT.set(
        CATALOG_HOT_PATH_FOOTPRINT
            .get()
            .with_admission_validation_arbiter_call(),
    );
}

pub(super) fn record_admission_planning_call() {
    CATALOG_HOT_PATH_FOOTPRINT.set(
        CATALOG_HOT_PATH_FOOTPRINT
            .get()
            .with_admission_planning_call(),
    );
}

pub(super) fn record_admission_planning_resource_lookup() {
    CATALOG_HOT_PATH_FOOTPRINT.set(
        CATALOG_HOT_PATH_FOOTPRINT
            .get()
            .with_admission_planning_resource_lookup(),
    );
}

pub(super) fn record_admission_planning_arbiter(arbiter: &ResourceArbiter) {
    CATALOG_HOT_PATH_FOOTPRINT.set(
        CATALOG_HOT_PATH_FOOTPRINT
            .get()
            .with_admission_planning_arbiter(arbiter),
    );
}

pub(super) fn record_boundary_index_set(unchanged: bool) {
    CATALOG_HOT_PATH_FOOTPRINT.set(
        CATALOG_HOT_PATH_FOOTPRINT
            .get()
            .with_boundary_index_set(unchanged),
    );
}

pub(super) fn record_boundary_index_mutation() {
    CATALOG_HOT_PATH_FOOTPRINT.set(
        CATALOG_HOT_PATH_FOOTPRINT
            .get()
            .with_boundary_index_mutation(),
    );
}

pub(super) fn record_compact_admission_stage(
    stage: usize,
    before: Option<AllocationSnapshot>,
    after: Option<AllocationSnapshot>,
) {
    let (Some(before), Some(after)) = (before, after) else {
        return;
    };
    let allocation = after.delta_since(before);
    CATALOG_HOT_PATH_FOOTPRINT.set(
        CATALOG_HOT_PATH_FOOTPRINT
            .get()
            .with_compact_admission_stage(stage, allocation),
    );
}

impl CatalogHotPathFootprint {
    const fn with_resource_entry_visit(mut self) -> Self {
        self.resource_entry_visits += 1;
        self
    }

    const fn with_full_catalog_scan(mut self) -> Self {
        self.full_catalog_scans += 1;
        self
    }

    const fn with_allocation_owner_visit(mut self) -> Self {
        self.allocation_owner_visits += 1;
        self
    }

    const fn with_catalog_clone(
        mut self,
        resource_entries: usize,
        allocation_owners: usize,
    ) -> Self {
        self.full_catalog_scans += 1;
        self.resource_entry_visits += resource_entries;
        self.allocation_owner_visits += allocation_owners;
        self.catalog_clones += 1;
        self.catalog_clone_resource_entries += resource_entries;
        self.catalog_clone_allocation_owners += allocation_owners;
        self
    }

    const fn with_arbiter_clone(mut self) -> Self {
        self.arbiter_clones += 1;
        self
    }

    fn with_endpoint_validation(
        mut self,
        operation: &ResourceBundleOperation,
        applied: bool,
    ) -> Self {
        if applied {
            self.after_endpoint_validations += 1;
        } else {
            self.before_endpoint_validations += 1;
        }
        if operation.kind == ResourceOperationKind::Admit {
            self.admission_endpoint_validations += 1;
            self.admission_endpoint_effect_visits += operation.effects.len();
            self.admission_endpoint_mapping_visits += operation.mappings.len();
        }
        self
    }

    fn with_bundle_structure_validation(mut self, operation: &ResourceBundleOperation) -> Self {
        if operation.kind == ResourceOperationKind::Admit {
            self.admission_structure_validations += 1;
            self.admission_structure_allocation_visits += operation.allocations().len();
        }
        self
    }

    const fn with_structural_validation_tree_index(mut self) -> Self {
        self.structural_validation_tree_indexes += 1;
        self
    }

    const fn with_admission_validation_call(mut self) -> Self {
        self.admission_validation_calls += 1;
        self
    }

    const fn with_admission_validation_resource_lookup(mut self) -> Self {
        self.admission_validation_resource_lookups += 1;
        self
    }

    const fn with_admission_validation_arbiter_call(mut self) -> Self {
        self.admission_validation_arbiter_calls += 1;
        self
    }

    const fn with_admission_planning_call(mut self) -> Self {
        self.admission_planning_calls += 1;
        self
    }

    const fn with_admission_planning_resource_lookup(mut self) -> Self {
        self.admission_planning_resource_lookups += 1;
        self
    }

    fn with_admission_planning_arbiter(mut self, arbiter: &ResourceArbiter) -> Self {
        let index = match arbiter {
            ResourceArbiter::Capacity(_) => 0,
            ResourceArbiter::Exclusive(_) => 1,
            ResourceArbiter::Replicated(_) => 2,
            ResourceArbiter::Divisible(_) => 3,
            ResourceArbiter::Preemptive(_) => 4,
            ResourceArbiter::Partitioned(_) => 5,
            ResourceArbiter::Route(_) => 6,
            ResourceArbiter::Buffer(_) => 7,
            ResourceArbiter::Batch(_) => 8,
            ResourceArbiter::Lock(_) => 9,
        };
        self.admission_planning_arbiter_kinds[index] += 1;
        self
    }

    const fn with_boundary_index_set(mut self, unchanged: bool) -> Self {
        self.boundary_index_set_calls += 1;
        self.boundary_index_unchanged_sets += unchanged as usize;
        self
    }

    const fn with_boundary_index_mutation(mut self) -> Self {
        self.boundary_index_mutations += 1;
        self
    }

    fn with_compact_admission_stage(
        mut self,
        stage: usize,
        allocation: AllocationSnapshot,
    ) -> Self {
        self.compact_admission_stage_allocated_bytes[stage] += allocation.allocated_bytes;
        self.compact_admission_stage_allocation_calls[stage] += allocation.allocation_calls;
        self.compact_admission_stage_calls[stage] += 1;
        self
    }
}
