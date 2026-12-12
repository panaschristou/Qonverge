//! Exact accounting, compact trace authority, and native summary projection.
//!
//! # Owns
//!
//! Reversible accounting deltas, ledgers, trace sinks and digests, compact trace
//! ranges, metric projections, and final native summaries.
//!
//! # Depends on
//!
//! Foundation identities and time plus read-only IR, resource, and QEC facts
//! carried by committed transitions.
//!
//! # Does not own
//!
//! Event ordering, resource admission, QEC evolution, scheduling policy, or
//! recurrence eligibility. Accounting observes committed semantics; it does not
//! choose them.
//!
//! # Extension points
//!
//! Add reversible metrics in `delta` and `ledger`, trace representations under
//! `trace`, and public result projection in `summary`. Compressed traces must
//! preserve scalar aggregates, coverage, conflict queries, and endpoint state.

#[cfg(test)]
mod columnar;
#[cfg(test)]
mod columns;
mod delta;
mod ledger;
mod summary;
mod trace;

#[cfg(test)]
use columnar::{ColumnarAccountingDelta, ColumnarAccountingLedger, ValidatedAccountingDelta};
#[cfg(test)]
use columns::AccountingColumnRegistry;
pub(in crate::engine_v2) use delta::CompletedRecordAccounting;
pub use delta::{AccountingDelta, TraceCoverage};
pub use ledger::AccountingLedger;
pub use summary::{build_native_summary, ResourceSummaryMetadata, SummaryStateView};
pub(in crate::engine_v2) use trace::expanded_legacy_trace_hashes;
pub(crate) use trace::TracePlan;
pub use trace::{
    BufferedTraceSink, CompactTraceRange, StructuralTraceRange, TraceAggregate, TraceAggregation,
    TraceConfig, TraceConflict, TraceConflictQuery, TraceDigest, TraceMetadata, TraceMode,
    TraceRecord, TraceSink, TraceSpan,
};
pub(crate) use trace::{
    StructuralTraceAllocationFormula, StructuralTraceLaneFormula, TraceMetricProjection,
};

#[cfg(test)]
#[path = "../tests/accounting/ledger.rs"]
mod tests;

#[cfg(test)]
#[path = "../tests/accounting/columnar.rs"]
mod columnar_tests;
