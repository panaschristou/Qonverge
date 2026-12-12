use std::{
    collections::{BTreeMap, VecDeque},
    fmt::Debug,
    fs::{self, File},
    io::{BufWriter, Write},
    ops::Range,
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::api::NativeReservationTraceRow;
use crate::engine_v2::foundation::queue::QueueIdentity;
use crate::engine_v2::foundation::{
    AllocationId, DurationTick, EngineV2Error, InstanceId, InstanceRange, JobId, LaneId,
    ResourceId, SequenceId, SequenceRange, Tick,
};
use crate::engine_v2::resource::RouteLinkId;

use super::{AccountingDelta, TraceCoverage};

const FNV_OFFSET: u64 = 14_695_981_039_346_656_037;
const FNV_PRIME: u64 = 1_099_511_628_211;
const TRACE_DIGEST_SCHEMA: &str = "hybridqc.reservation_trace_digest.v1";
const TRACE_DIGEST_ALGORITHM: &str = "field_moments_mod2_128_v1";
const TRACE_AUTHORITY_ROW_SCHEMA: &str = "hybridqc.reservation_trace_authority.v1";

mod digest;
mod io;
mod model;
mod monoid;
mod projection;
mod query;
mod sink;
mod structural;

use digest::{
    fnv1a64_update, trace_record_digest_token, wrapping_sum_first_n, wrapping_sum_squares_first_n,
};
use io::trace_record_authority_value;
#[cfg(test)]
use io::trace_staging_capacity;
pub use model::{TraceConfig, TraceMode, TraceRecord, TraceSpan};
pub(super) use monoid::validate_record_trace_conservation;
pub(crate) use projection::TraceMetricProjection;
use projection::{checked_aggregate_add, checked_projection_add_i128, checked_projection_add_u128};
pub use projection::{TraceAggregate, TraceMetadata};
use query::{
    append_time_range_in_range, enforce_expansion_limit, first_conflict_in_span,
    validate_index_range, validate_time_range, TraceOrderProof,
};
pub use query::{TraceAggregation, TraceConflict, TraceConflictQuery};
#[cfg(test)]
use sink::TraceFlushFailure;
pub(crate) use sink::TracePlan;
pub use sink::{BufferedTraceSink, TraceSink};
#[cfg(test)]
use structural::TraceRangeDigest;
pub use structural::{CompactTraceRange, StructuralTraceRange, TraceDigest};
pub(crate) use structural::{StructuralTraceAllocationFormula, StructuralTraceLaneFormula};

pub(in crate::engine_v2) fn expanded_legacy_trace_hashes(
    records: &[TraceRecord],
) -> Result<(String, String), EngineV2Error> {
    let mut ordered = FNV_OFFSET;
    let mut unordered = 0_u64;
    for (index, record) in records.iter().enumerate() {
        let index = u64::try_from(index)
            .map_err(|_| EngineV2Error::IdentityOverflow("trace commit index"))?;
        let row_hash = record.legacy_row_hash(index)?;
        ordered = fnv1a64_update(ordered, &row_hash.to_le_bytes());
        unordered = unordered.wrapping_add(row_hash);
    }
    Ok((format!("{ordered:016x}"), format!("{unordered:016x}")))
}

fn trace_invariant(message: impl Into<String>) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "trace",
        message: message.into(),
    }
}

fn trace_io(error: impl ToString) -> EngineV2Error {
    EngineV2Error::ModelValidation(format!("trace I/O failed: {}", error.to_string()))
}

#[cfg(test)]
#[path = "../tests/accounting/trace/acceptance_repair.rs"]
mod acceptance_repair_tests;

#[cfg(test)]
#[path = "../tests/accounting/trace/query.rs"]
mod query_tests;
