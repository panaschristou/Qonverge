//! Terminal-session integration for bounded exact observation archives.

use std::ops::Range;

use crate::api::{NativeJobSpec, NativeObservationAccounting};
use crate::engine_v2::accounting::{BufferedTraceSink, TraceConfig, TraceRecord, TraceSink};
use crate::engine_v2::foundation::error::EngineV2Error;

use super::super::archive::{ArchiveIndexCursor, ObservationArchive, ObservationArchiveOptions};
use super::super::observation::{accounting_view, next_boundary_descriptor};
use super::SimulationSession;

impl SimulationSession {
    pub fn archive(&self) -> Result<ObservationArchive, EngineV2Error> {
        self.archive_with_options(ObservationArchiveOptions::default())
    }

    pub fn archive_with_options(
        &self,
        options: ObservationArchiveOptions,
    ) -> Result<ObservationArchive, EngineV2Error> {
        if !self.is_terminal() {
            return Err(EngineV2Error::ObservationArchive(
                "a post-run archive requires a terminal session".to_string(),
            ));
        }
        ObservationArchive::build(self.config.clone(), self.archive_source_jobs()?, options)
    }

    pub(in crate::engine_v2::runtime) fn archive_index_cursor(
        &self,
    ) -> Result<ArchiveIndexCursor, EngineV2Error> {
        ArchiveIndexCursor::new(
            self.boundary_ordinal,
            self.state.now,
            next_boundary_descriptor(
                &self.state,
                self.partial_boundary
                    .as_ref()
                    .map(|continuation| continuation.at),
            ),
            self.state.trace.metadata().row_count,
            accounting_view(&self.state, &self.base_busy_wall)?,
            &self.state.normalized_signature(),
        )
    }

    pub(in crate::engine_v2::runtime) fn enable_exact_archive_trace(&mut self) {
        self.state.trace = BufferedTraceSink::new(TraceConfig::default());
    }

    pub(in crate::engine_v2::runtime) fn archive_trace_row_count(&self) -> u64 {
        self.state.trace.metadata().row_count
    }

    pub(in crate::engine_v2::runtime) fn archive_accounting(
        &self,
    ) -> Result<NativeObservationAccounting, EngineV2Error> {
        accounting_view(&self.state, &self.base_busy_wall)
    }

    pub(in crate::engine_v2::runtime) fn archive_trace_rows(
        &self,
        range: Range<u64>,
    ) -> Result<Vec<TraceRecord>, EngineV2Error> {
        self.state.trace.expand_index_range(range)
    }

    #[cfg(test)]
    pub(in crate::engine_v2::runtime) fn archive_with_limits_for_test(
        &self,
        max_resident_entries: usize,
        chunk_entries: usize,
    ) -> Result<ObservationArchive, EngineV2Error> {
        self.archive_with_limits_and_cache_for_test(
            max_resident_entries,
            chunk_entries,
            ObservationArchiveOptions::default().checkpoint_capacity,
        )
    }

    #[cfg(test)]
    pub(in crate::engine_v2::runtime) fn archive_with_limits_and_cache_for_test(
        &self,
        max_resident_entries: usize,
        chunk_entries: usize,
        checkpoint_capacity: usize,
    ) -> Result<ObservationArchive, EngineV2Error> {
        if !self.is_terminal() {
            return Err(EngineV2Error::ObservationArchive(
                "a post-run archive requires a terminal session".to_string(),
            ));
        }
        ObservationArchive::build(
            self.config.clone(),
            self.archive_source_jobs()?,
            ObservationArchiveOptions {
                max_resident_entries,
                chunk_entries,
                checkpoint_capacity,
            },
        )
    }

    fn archive_source_jobs(&self) -> Result<Vec<NativeJobSpec>, EngineV2Error> {
        self.source_jobs
            .as_ref()
            .map(|jobs| jobs.to_vec())
            .ok_or_else(|| {
                EngineV2Error::ObservationArchive(
                    "this one-shot session did not retain post-run replay inputs".to_string(),
                )
            })
    }

    #[cfg(test)]
    pub(in crate::engine_v2::runtime) fn trace_rows_for_test(
        &self,
    ) -> Result<Vec<TraceRecord>, EngineV2Error> {
        self.archive_trace_rows(0..self.archive_trace_row_count())
    }
}
