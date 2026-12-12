use std::hash::{Hash, Hasher};

use super::{
    AccountingEffect, EffectInstruction, EffectInverse, EffectPartition, EffectSurface, TraceEffect,
};

/// A compact reference to one exact immutable structural shape.
///
/// `slot` is never authoritative by itself. Both the generation and semantic
/// revision must match the live interner entry before the handle can resolve.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct ShapeHandle {
    pub(crate) slot: u32,
    pub(crate) generation: u32,
    pub(crate) revision: u64,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum EffectOperandCoverage {
    /// The schema projects every dynamic operand, including every member of an
    /// arbitrary-cardinality resource bundle.
    All,
    /// Reserved for schemas whose semantics explicitly name only the primary
    /// operand. It is also useful for adversarial completeness tests.
    PrimaryOnly,
}

/// Compact, exact representation of the three scheduler failure boundaries.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct EffectFailureSet(u8);

impl EffectFailureSet {
    const PREFLIGHT: u8 = 1 << 0;
    const COMMIT: u8 = 1 << 1;
    const ROLLBACK: u8 = 1 << 2;

    pub(crate) const ALL: Self = Self(Self::PREFLIGHT | Self::COMMIT | Self::ROLLBACK);

    #[cfg(test)]
    pub(crate) fn without_rollback(self) -> Self {
        Self(self.0 & !Self::ROLLBACK)
    }
}

/// Immutable declaration and validation plan shared by typed instructions.
///
/// Dynamic identities and values stay in `EffectInstruction`; this shape says
/// how *all* such operands are projected and guarded. Consequently one schema
/// covers arbitrary resource, lane, topology, and QEC cardinalities without
/// embedding workload-specific identities in the cache.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct EffectDeclarationShape {
    pub(crate) surface: EffectSurface,
    pub(crate) partition: EffectPartition,
    pub(crate) operand_coverage: EffectOperandCoverage,
    pub(crate) reads: bool,
    pub(crate) writes: bool,
    pub(crate) before_value_guard: bool,
    pub(crate) ordered_after_previous: bool,
    pub(crate) inverse: Option<EffectInverse>,
    pub(crate) accounting: Option<AccountingEffect>,
    pub(crate) trace: Option<TraceEffect>,
    pub(crate) failure_points: EffectFailureSet,
}

impl EffectDeclarationShape {
    pub(super) fn lower(effect: &EffectInstruction, ordered_after_previous: bool) -> Self {
        let (accounting, trace) = effect.accounting_and_trace();
        Self {
            surface: effect.surface(),
            partition: effect.partition(),
            operand_coverage: EffectOperandCoverage::All,
            reads: true,
            writes: true,
            before_value_guard: true,
            ordered_after_previous,
            inverse: Some(effect.inverse_declaration()),
            accounting: Some(accounting),
            trace: Some(trace),
            failure_points: EffectFailureSet::ALL,
        }
    }
}

/// All shape families share one collision-safe bounded interner. More families
/// can be added without changing handle semantics.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum StructuralShape {
    EffectDeclaration(EffectDeclarationShape),
    /// Private B11 runtime-projection bitset:
    /// active-resource accounting, and cursor edits.
    BoundaryProjection(u8),
    #[cfg(test)]
    Test(u64),
}

impl StructuralShape {
    pub(super) fn fingerprint(&self) -> u64 {
        let mut hasher = StableFingerprint::default();
        self.hash(&mut hasher);
        hasher.finish()
    }

    #[cfg(test)]
    pub(crate) const fn test(key: u64) -> Self {
        Self::Test(key)
    }
}

/// Fixed, deterministic FNV-1a candidate fingerprint. Fingerprints only locate
/// a bucket; exact `StructuralShape` equality always authorizes reuse.
struct StableFingerprint(u64);

impl Default for StableFingerprint {
    fn default() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }
}

impl Hasher for StableFingerprint {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 ^= u64::from(*byte);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
}
