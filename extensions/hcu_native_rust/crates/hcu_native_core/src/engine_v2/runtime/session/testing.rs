//! Exact runtime-session projections used only by differential tests.

use std::collections::{BTreeMap, BTreeSet};

use crate::engine_v2::accounting::{AccountingLedger, TraceMetadata, TraceRecord, TraceSink};
use crate::engine_v2::foundation::error::EngineV2Error;
use crate::engine_v2::foundation::ids::JobId;
use crate::engine_v2::foundation::time::Tick;
use crate::engine_v2::scheduler::event::EventKey;
use crate::engine_v2::scheduler::Diagnostics;

use super::model::PartialBoundaryContinuation;
use super::SimulationSession;

#[derive(Debug, Eq, PartialEq)]
pub(in crate::engine_v2::runtime) struct SessionExactTestSnapshot {
    canonical_signature: Vec<u8>,
    diagnostic_signature: Vec<u8>,
    pub(in crate::engine_v2::runtime) diagnostics: Diagnostics,
    accounting: AccountingLedger,
    trace_rows: Vec<TraceRecord>,
    trace_metadata: TraceMetadata,
    job_end: BTreeMap<JobId, Tick>,
    base_busy_wall: BTreeMap<String, i128>,
    boundary_ordinal: u64,
    partial_boundary: Option<PartialBoundaryContinuation>,
    processed_event_tick: Option<Tick>,
    processed_events_at_tick: BTreeSet<EventKey>,
    processed_phase_counts: [u64; 7],
}

#[derive(Debug, Eq, PartialEq)]
pub(in crate::engine_v2::runtime) struct SessionDigestTestSnapshot {
    canonical_signature: Vec<u8>,
    diagnostic_signature: Vec<u8>,
    pub(in crate::engine_v2::runtime) diagnostics: Diagnostics,
    accounting: AccountingLedger,
    trace_metadata: TraceMetadata,
    job_end: BTreeMap<JobId, Tick>,
    base_busy_wall: BTreeMap<String, i128>,
    boundary_ordinal: u64,
    partial_boundary: Option<PartialBoundaryContinuation>,
    processed_event_tick: Option<Tick>,
    processed_events_at_tick: BTreeSet<EventKey>,
    processed_phase_counts: [u64; 7],
}

impl SessionDigestTestSnapshot {
    pub(in crate::engine_v2::runtime) fn differing_fields(
        &self,
        other: &Self,
    ) -> Vec<&'static str> {
        let mut fields = Vec::new();
        macro_rules! differing {
            ($field:ident) => {
                if self.$field != other.$field {
                    fields.push(stringify!($field));
                }
            };
        }
        differing!(canonical_signature);
        differing!(diagnostic_signature);
        differing!(diagnostics);
        differing!(accounting);
        differing!(trace_metadata);
        differing!(job_end);
        differing!(base_busy_wall);
        differing!(boundary_ordinal);
        differing!(partial_boundary);
        differing!(processed_event_tick);
        differing!(processed_events_at_tick);
        differing!(processed_phase_counts);
        fields
    }
}

impl SessionExactTestSnapshot {
    pub(in crate::engine_v2::runtime) fn differing_fields(
        &self,
        other: &Self,
    ) -> Vec<&'static str> {
        let mut fields = Vec::new();
        macro_rules! differing {
            ($field:ident) => {
                if self.$field != other.$field {
                    fields.push(stringify!($field));
                }
            };
        }
        differing!(canonical_signature);
        differing!(diagnostic_signature);
        differing!(diagnostics);
        differing!(accounting);
        differing!(trace_rows);
        differing!(trace_metadata);
        differing!(job_end);
        differing!(base_busy_wall);
        differing!(boundary_ordinal);
        differing!(partial_boundary);
        differing!(processed_event_tick);
        differing!(processed_events_at_tick);
        differing!(processed_phase_counts);
        fields
    }
}

impl SimulationSession {
    pub(in crate::engine_v2::runtime) fn exact_snapshot_for_test(
        &self,
    ) -> Result<SessionExactTestSnapshot, EngineV2Error> {
        Ok(SessionExactTestSnapshot {
            canonical_signature: self.state.normalized_signature(),
            diagnostic_signature: self.state.diagnostics_signature(),
            diagnostics: self.state.diagnostics.clone(),
            accounting: self.state.accounting.clone(),
            trace_rows: self.state.trace.expand_range(Tick::ZERO..Tick::MAX)?,
            trace_metadata: self.state.trace.metadata(),
            job_end: self.job_end.clone(),
            base_busy_wall: self.base_busy_wall.clone(),
            boundary_ordinal: self.boundary_ordinal,
            partial_boundary: self.partial_boundary.clone(),
            processed_event_tick: self.processed_event_tick,
            processed_events_at_tick: self.processed_events_at_tick.iter().copied().collect(),
            processed_phase_counts: self.processed_phase_counts,
        })
    }

    pub(in crate::engine_v2::runtime) fn exact_digest_snapshot_for_test(
        &self,
    ) -> SessionDigestTestSnapshot {
        SessionDigestTestSnapshot {
            canonical_signature: self.state.normalized_signature(),
            diagnostic_signature: self.state.diagnostics_signature(),
            diagnostics: self.state.diagnostics.clone(),
            accounting: self.state.accounting.clone(),
            trace_metadata: self.state.trace.metadata(),
            job_end: self.job_end.clone(),
            base_busy_wall: self.base_busy_wall.clone(),
            boundary_ordinal: self.boundary_ordinal,
            partial_boundary: self.partial_boundary.clone(),
            processed_event_tick: self.processed_event_tick,
            processed_events_at_tick: self.processed_events_at_tick.iter().copied().collect(),
            processed_phase_counts: self.processed_phase_counts,
        }
    }

    pub(in crate::engine_v2::runtime) fn step_forced_scalar_for_test(
        &mut self,
    ) -> Result<super::SessionStep, EngineV2Error> {
        self.step()
    }
}
