//! Typed, reversible scheduler effects and their independent shadow validator.

mod dense;
mod effect;
mod interner;
mod lowering;
mod opcode;
#[cfg(test)]
mod proof;
mod scratch;
mod shape;
mod slot;
mod tape;
mod validator;

pub(in crate::engine_v2::scheduler) use dense::{
    DenseBindingList, DenseDeltaPlan, DenseEditBinding, DenseIndex, DenseStore,
};
pub(crate) use dense::{DenseColumn, DenseSchedulerColumns, DenseSchedulerIndexes};
pub(crate) use effect::{
    AccountingEffect, EffectAccess, EffectAccessKind, EffectDeclaration, EffectDirection,
    EffectFailurePoint, EffectGuard, EffectInstruction, EffectInstructionId, EffectInverse,
    EffectOperand, EffectPartition, EffectProgram, EffectSurface, LifecycleReceiptDirection,
    SchedulerChoiceDirection, TraceEffect,
};
#[cfg(test)]
pub(crate) use interner::reset_shadow_effect_interner;
pub(crate) use interner::{InternerStats, StructuralInterner};
#[cfg(test)]
pub(in crate::engine_v2::scheduler) use proof::MutationAuthority;
#[cfg(test)]
pub(crate) use proof::{record_dense_mirror_audit, DenseInvariantProofLedger};
pub(crate) use shape::{
    EffectDeclarationShape, EffectFailureSet, EffectOperandCoverage, ShapeHandle, StructuralShape,
};
pub(crate) use slot::{SlotId, SlotIdList, INLINE_SLOT_IDS};

pub(in crate::engine_v2::scheduler) use lowering::lower_shadow_effects_with_dense;
#[cfg(test)]
pub(crate) use lowering::{
    expanded_shadow_declaration, mutate_shadow_declaration_shape, reintern_shadow_declarations,
    shadow_declaration_shape,
};
pub(crate) use lowering::{lower_shadow_effects, lower_shadow_effects_with_interner};
pub(crate) use scratch::KernelExecutor;
pub(in crate::engine_v2::scheduler) use validator::validate_shadow_effects_with_dense;
pub(crate) use validator::{validate_shadow_effects, validate_shadow_effects_with_interner};
pub(in crate::engine_v2::scheduler) use validator::{
    validate_shadow_tape, validate_shadow_tape_with_dense,
};

#[cfg(test)]
pub(in crate::engine_v2::scheduler) use validator::{
    validate_shadow_tape_with_injected_failure, TapeValidationFailurePhase,
};

#[cfg(test)]
pub(in crate::engine_v2::scheduler) use tape::INLINE_TAPE_OPCODES;

#[cfg(test)]
#[path = "../../tests/scheduler/executor/mod.rs"]
mod tests;
