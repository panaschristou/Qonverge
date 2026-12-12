//! Reversible structural transition data shared by structural authorities.
//!
//! This module owns data contracts only. Construction, validation, and store
//! mutation remain with the family, recurrence, and sticky-binding owners.

use super::completion_locus::CompletionLocusTable;
use super::family::{StructuralFamilyKey, StructuralSourceEnvelope};
use super::recurrence::{
    StructuralContinuationWitness, StructuralLifecycleWitness, StructuralRecurrenceKey,
    StructuralRecurrenceState,
};
use super::sticky_binding::{
    StructuralStickyBindingAuthority, StructuralStickyBindingKey, StructuralStickyBindingRange,
};
use crate::engine_v2::foundation::InstanceId;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StructuralFamilyEdit {
    pub(crate) key: StructuralFamilyKey,
    pub(crate) before: Option<StructuralSourceEnvelope>,
    pub(crate) after: Option<StructuralSourceEnvelope>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StructuralFallbackEdit {
    pub(crate) key: StructuralFamilyKey,
    pub(crate) before: Option<StructuralSourceEnvelope>,
    pub(crate) after: Option<StructuralSourceEnvelope>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StructuralLifecycleEdit {
    pub(in crate::engine_v2::workload::structural) instance: InstanceId,
    pub(in crate::engine_v2::workload::structural) before: Option<StructuralLifecycleWitness>,
    pub(in crate::engine_v2::workload::structural) after: Option<StructuralLifecycleWitness>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StructuralContinuationEdit {
    pub(in crate::engine_v2::workload::structural) instance: InstanceId,
    pub(in crate::engine_v2::workload::structural) before: Option<StructuralContinuationWitness>,
    pub(in crate::engine_v2::workload::structural) after: Option<StructuralContinuationWitness>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StructuralCompletionTableEdit {
    pub(in crate::engine_v2::workload::structural) key: StructuralFamilyKey,
    pub(in crate::engine_v2::workload::structural) before: Option<CompletionLocusTable>,
    pub(in crate::engine_v2::workload::structural) after: Option<CompletionLocusTable>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StructuralRecurrenceEdit {
    pub(in crate::engine_v2::workload::structural) key: StructuralRecurrenceKey,
    pub(in crate::engine_v2::workload::structural) before: Option<StructuralRecurrenceState>,
    pub(in crate::engine_v2::workload::structural) after: Option<StructuralRecurrenceState>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StructuralStickyBindingEdit {
    pub(in crate::engine_v2::workload::structural) key: StructuralStickyBindingKey,
    pub(in crate::engine_v2::workload::structural) before: Option<StructuralStickyBindingAuthority>,
    pub(in crate::engine_v2::workload::structural) after: Option<StructuralStickyBindingAuthority>,
    pub(in crate::engine_v2::workload::structural) added: StructuralStickyBindingRange,
}
