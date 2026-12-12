//! Bounded, mode-independent post-run observation index.

use std::{
    collections::VecDeque,
    fs::{self, File},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Mutex,
    },
};

use serde::{Deserialize, Serialize};

use crate::api::{
    NativeBoundaryDescriptor, NativeConfig, NativeJobSpec, NativeObservationAccounting,
    NativeObservationSnapshot, NativeReservationTraceRow,
};
use crate::engine_v2::accounting::TraceRecord;
use crate::engine_v2::foundation::error::EngineV2Error;
use crate::engine_v2::foundation::time::Tick;

use super::observation::ObservationTarget;
use super::session::SimulationSession;

mod metrics;

use metrics::subtract_accounting;

const ARCHIVE_MAGIC: &[u8; 8] = b"HQOAIDX1";
const HEADER_BYTES: usize = 24;
const DEFAULT_MAX_RESIDENT_ENTRIES: usize = 128;
const DEFAULT_CHUNK_ENTRIES: usize = 64;
const DEFAULT_CHECKPOINT_CAPACITY: usize = 8;
static NEXT_ARCHIVE_ID: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ObservationArchiveOptions {
    pub max_resident_entries: usize,
    pub chunk_entries: usize,
    pub checkpoint_capacity: usize,
}

impl Default for ObservationArchiveOptions {
    fn default() -> Self {
        Self {
            max_resident_entries: DEFAULT_MAX_RESIDENT_ENTRIES,
            chunk_entries: DEFAULT_CHUNK_ENTRIES,
            checkpoint_capacity: DEFAULT_CHECKPOINT_CAPACITY,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObservationRange {
    pub start: ObservationTarget,
    pub end: ObservationTarget,
}

impl ObservationRange {
    pub const fn new(start: ObservationTarget, end: ObservationTarget) -> Self {
        Self { start, end }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ObservationMetrics {
    pub schema: String,
    pub start_boundary_ordinal: u64,
    pub end_boundary_ordinal: u64,
    pub accounting: NativeObservationAccounting,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SegmentIndexEntry {
    start_boundary_ordinal: u64,
    end_boundary_ordinal: u64,
    start_tick: String,
    end_tick: String,
    start_next_boundary: Option<NativeBoundaryDescriptor>,
    end_next_boundary: Option<NativeBoundaryDescriptor>,
    certificate_kind: String,
    certificate_digest: String,
    trace_start_row: u64,
    trace_end_row: u64,
    accounting_start_digest: String,
    accounting_end_digest: String,
    replay_seed: u64,
}

impl SegmentIndexEntry {
    pub const fn start_boundary_ordinal(&self) -> u64 {
        self.start_boundary_ordinal
    }

    pub const fn end_boundary_ordinal(&self) -> u64 {
        self.end_boundary_ordinal
    }

    pub fn start_tick(&self) -> &str {
        &self.start_tick
    }

    pub fn end_tick(&self) -> &str {
        &self.end_tick
    }

    pub fn start_tick_raw(&self) -> i128 {
        self.start_tick
            .parse()
            .expect("archive index stores canonical tick strings")
    }

    pub fn end_tick_raw(&self) -> i128 {
        self.end_tick
            .parse()
            .expect("archive index stores canonical tick strings")
    }

    pub const fn trace_start_row(&self) -> u64 {
        self.trace_start_row
    }

    pub const fn trace_end_row(&self) -> u64 {
        self.trace_end_row
    }

    pub fn certificate_digest(&self) -> &str {
        &self.certificate_digest
    }

    pub const fn replay_seed(&self) -> u64 {
        self.replay_seed
    }

    fn from_cursors(
        start: ArchiveIndexCursor,
        end: ArchiveIndexCursor,
        replay_seed: u64,
    ) -> Result<Self, EngineV2Error> {
        if end.boundary_ordinal <= start.boundary_ordinal {
            return Err(archive_error(
                "an index segment must advance at least one logical boundary",
            ));
        }
        if end.tick < start.tick {
            return Err(archive_error("an index segment regressed simulated time"));
        }
        if end.trace_row_count < start.trace_row_count {
            return Err(archive_error("an index segment regressed trace rows"));
        }
        let _logical_boundaries = end.boundary_ordinal - start.boundary_ordinal;
        let certificate_kind = "scalar".to_string();
        let certificate_digest = digest_parts(&[
            &start.boundary_ordinal.to_string(),
            &end.boundary_ordinal.to_string(),
            &start.tick.raw().to_string(),
            &end.tick.raw().to_string(),
            &start.canonical_digest,
            &end.canonical_digest,
            &start.accounting_digest,
            &end.accounting_digest,
        ]);
        Ok(Self {
            start_boundary_ordinal: start.boundary_ordinal,
            end_boundary_ordinal: end.boundary_ordinal,
            start_tick: start.tick.raw().to_string(),
            end_tick: end.tick.raw().to_string(),
            start_next_boundary: start.next_boundary,
            end_next_boundary: end.next_boundary,
            certificate_kind,
            certificate_digest,
            trace_start_row: start.trace_row_count,
            trace_end_row: end.trace_row_count,
            accounting_start_digest: start.accounting_digest,
            accounting_end_digest: end.accounting_digest,
            replay_seed,
        })
    }
}

pub(super) struct ArchiveIndexCursor {
    boundary_ordinal: u64,
    tick: Tick,
    next_boundary: Option<NativeBoundaryDescriptor>,
    trace_row_count: u64,
    accounting_digest: String,
    canonical_digest: String,
}

impl ArchiveIndexCursor {
    pub(super) fn new(
        boundary_ordinal: u64,
        tick: Tick,
        next_boundary: Option<NativeBoundaryDescriptor>,
        trace_row_count: u64,
        accounting: NativeObservationAccounting,
        canonical_signature: &[u8],
    ) -> Result<Self, EngineV2Error> {
        let accounting = serde_json::to_vec(&accounting)
            .map_err(|error| archive_error(format!("accounting encoding failed: {error}")))?;
        Ok(Self {
            boundary_ordinal,
            tick,
            next_boundary,
            trace_row_count,
            accounting_digest: format!("{:016x}", fnv1a64(&accounting)),
            canonical_digest: format!("{:016x}", fnv1a64(canonical_signature)),
        })
    }
}

pub struct ObservationArchive {
    replay_config: NativeConfig,
    source_jobs: Vec<NativeJobSpec>,
    index: SegmentIndexStorage,
    terminal_boundary_ordinal: u64,
    checkpoints: Mutex<CheckpointCache>,
}

impl ObservationArchive {
    pub(super) fn build(
        mut config: NativeConfig,
        jobs: Vec<NativeJobSpec>,
        options: ObservationArchiveOptions,
    ) -> Result<Self, EngineV2Error> {
        options.validate()?;
        config.runtime.scheduler.parallel_domains = false;
        let replay_seed = config.sim.seed;
        let mut replay =
            SimulationSession::new_without_archive_inputs(config.clone(), jobs.clone())?;
        replay.enable_exact_archive_trace();
        let mut index = SegmentIndexStorage::new(options)?;
        while !replay.is_terminal() {
            let start = replay.archive_index_cursor()?;
            replay.step()?;
            let end = replay.archive_index_cursor()?;
            index.push(SegmentIndexEntry::from_cursors(start, end, replay_seed)?)?;
        }
        index.finish_sealing()?;
        Ok(Self {
            replay_config: config,
            source_jobs: jobs,
            terminal_boundary_ordinal: replay.boundary_ordinal(),
            index,
            checkpoints: Mutex::new(CheckpointCache::new(options.checkpoint_capacity)),
        })
    }

    pub const fn terminal_boundary_ordinal(&self) -> u64 {
        self.terminal_boundary_ordinal
    }

    pub fn state_at(
        &self,
        target: &ObservationTarget,
    ) -> Result<NativeObservationSnapshot, EngineV2Error> {
        self.replay_at(target)?.snapshot()
    }

    pub fn metrics_between(
        &self,
        range: &ObservationRange,
    ) -> Result<ObservationMetrics, EngineV2Error> {
        let (start, end) = self.replay_range(range)?;
        Ok(ObservationMetrics {
            schema: "hybridqc.observation_metrics.v1".to_string(),
            start_boundary_ordinal: start.boundary_ordinal(),
            end_boundary_ordinal: end.boundary_ordinal(),
            accounting: subtract_accounting(
                &end.archive_accounting()?,
                &start.archive_accounting()?,
            )?,
        })
    }

    pub fn trace_between(
        &self,
        range: &ObservationRange,
    ) -> Result<Vec<TraceRecord>, EngineV2Error> {
        self.trace_slice(range).map(|(_, records)| records)
    }

    pub fn native_trace_between(
        &self,
        range: &ObservationRange,
    ) -> Result<Vec<NativeReservationTraceRow>, EngineV2Error> {
        let (start_row, records) = self.trace_slice(range)?;
        records
            .iter()
            .enumerate()
            .map(|(offset, record)| {
                let offset = u64::try_from(offset).map_err(|_| {
                    EngineV2Error::IdentityOverflow("observation trace-range row offset")
                })?;
                let index =
                    start_row
                        .checked_add(offset)
                        .ok_or(EngineV2Error::IdentityOverflow(
                            "observation trace-range commit index",
                        ))?;
                record.to_native_row(index)
            })
            .collect()
    }

    fn trace_slice(
        &self,
        range: &ObservationRange,
    ) -> Result<(u64, Vec<TraceRecord>), EngineV2Error> {
        let (start, end) = self.replay_range(range)?;
        let start_row = start.archive_trace_row_count();
        let end_row = end.archive_trace_row_count();
        if end_row < start_row {
            return Err(archive_error(
                "observation range regresses the exact trace-row prefix",
            ));
        }
        Ok((start_row, end.archive_trace_rows(start_row..end_row)?))
    }

    fn replay_range(
        &self,
        range: &ObservationRange,
    ) -> Result<(SimulationSession, SimulationSession), EngineV2Error> {
        let start = self.replay_at(&range.start)?;
        let mut end = start.observation_probe_fork()?;
        if range.start != range.end {
            end.advance_until(&range.end).map_err(|error| {
                archive_error(format!(
                    "observation range end is not reachable from its exact start: {error}"
                ))
            })?;
        }
        Ok((start, end))
    }

    fn replay_at(&self, target: &ObservationTarget) -> Result<SimulationSession, EngineV2Error> {
        match target {
            ObservationTarget::BoundaryOrdinal(ordinal) => self.replay_at_ordinal(*ordinal),
            ObservationTarget::Event { key, .. } => {
                let origin_ordinal = self.index.segment_origin_for_tick(key.at)?;
                let mut replay = self.replay_from_origin(origin_ordinal)?;
                replay.advance_until(target)?;
                Ok(replay)
            }
            ObservationTarget::TimePhase { tick, .. } => {
                let origin_ordinal = self.index.segment_origin_for_tick(*tick)?;
                let mut replay = self.replay_from_origin(origin_ordinal)?;
                replay.advance_until(target)?;
                Ok(replay)
            }
        }
    }

    fn replay_at_ordinal(&self, target_ordinal: u64) -> Result<SimulationSession, EngineV2Error> {
        if target_ordinal > self.terminal_boundary_ordinal {
            return Err(EngineV2Error::ObservationTargetUnreachable(format!(
                "boundary ordinal {target_ordinal} exceeds terminal boundary {}",
                self.terminal_boundary_ordinal
            )));
        }
        let origin_ordinal = self
            .index
            .segment_origin_for_boundary(target_ordinal, self.terminal_boundary_ordinal)?;
        let mut replay = self.replay_from_origin(origin_ordinal)?;
        if target_ordinal > origin_ordinal {
            replay.advance_until(&ObservationTarget::BoundaryOrdinal(target_ordinal))?;
        }
        Ok(replay)
    }

    fn replay_from_origin(&self, origin_ordinal: u64) -> Result<SimulationSession, EngineV2Error> {
        let cached = self
            .checkpoints
            .lock()
            .map_err(|_| archive_error("checkpoint cache lock is poisoned"))?
            .fork(origin_ordinal)?;
        let replay = if let Some(cached) = cached {
            cached
        } else {
            let mut replay = self.fresh_replay()?;
            if origin_ordinal > 0 {
                replay.advance_until(&ObservationTarget::BoundaryOrdinal(origin_ordinal))?;
            }
            self.checkpoints
                .lock()
                .map_err(|_| archive_error("checkpoint cache lock is poisoned"))?
                .insert(origin_ordinal, &replay)?;
            replay
        };
        if replay.boundary_ordinal() != origin_ordinal {
            return Err(archive_error(
                "a replay checkpoint does not match its indexed segment origin",
            ));
        }
        Ok(replay)
    }

    #[cfg(test)]
    pub(super) fn index_entries_for_test(&self) -> Result<Vec<SegmentIndexEntry>, EngineV2Error> {
        self.index.all_entries()
    }

    #[cfg(test)]
    pub(super) fn resident_entry_count_for_test(&self) -> usize {
        self.index.resident.len()
    }

    #[cfg(test)]
    pub(super) fn sealed_chunk_count_for_test(&self) -> usize {
        self.index.sealed.len()
    }

    #[cfg(test)]
    pub(super) fn checkpoint_count_for_test(&self) -> usize {
        self.checkpoints
            .lock()
            .expect("test checkpoint cache lock is healthy")
            .entries
            .len()
    }

    #[cfg(test)]
    pub(super) fn index_entry_containing_boundary_for_test(
        &self,
        ordinal: u64,
    ) -> Result<SegmentIndexEntry, EngineV2Error> {
        self.index
            .entry_containing_boundary(ordinal)?
            .ok_or_else(|| archive_error(format!("no index entry contains boundary {ordinal}")))
    }

    #[cfg(test)]
    pub(super) fn index_segment_origin_for_tick_for_test(
        &self,
        tick: Tick,
    ) -> Result<u64, EngineV2Error> {
        self.index.segment_origin_for_tick(tick)
    }

    #[cfg(test)]
    pub(super) fn corrupt_first_sealed_chunk_for_test(&self) -> Result<(), EngineV2Error> {
        let descriptor = self
            .index
            .sealed
            .first()
            .ok_or_else(|| archive_error("the test archive has no sealed index chunk"))?;
        let mut bytes = fs::read(&descriptor.path).map_err(archive_io)?;
        let payload_byte = bytes
            .get_mut(HEADER_BYTES)
            .ok_or_else(|| archive_error("the test archive chunk has no payload"))?;
        *payload_byte ^= 0x80;
        fs::write(&descriptor.path, bytes).map_err(archive_io)
    }

    #[cfg(test)]
    pub(super) fn truncate_first_sealed_chunk_for_test(&self) -> Result<(), EngineV2Error> {
        let descriptor = self
            .index
            .sealed
            .first()
            .ok_or_else(|| archive_error("the test archive has no sealed index chunk"))?;
        let bytes = fs::read(&descriptor.path).map_err(archive_io)?;
        if bytes.len() < HEADER_BYTES {
            return Err(archive_error(
                "the test archive chunk is already shorter than its header",
            ));
        }
        fs::write(&descriptor.path, &bytes[..HEADER_BYTES - 1]).map_err(archive_io)
    }

    fn fresh_replay(&self) -> Result<SimulationSession, EngineV2Error> {
        let mut replay = SimulationSession::new_without_archive_inputs(
            self.replay_config.clone(),
            self.source_jobs.clone(),
        )?;
        replay.enable_exact_archive_trace();
        Ok(replay)
    }
}

impl ObservationArchiveOptions {
    fn validate(self) -> Result<(), EngineV2Error> {
        if self.max_resident_entries == 0 || self.chunk_entries == 0 {
            return Err(archive_error(
                "resident and chunk entry limits must both be positive",
            ));
        }
        Ok(())
    }
}

struct SegmentIndexStorage {
    directory: PathBuf,
    sealed: Vec<ChunkDescriptor>,
    resident: Vec<SegmentIndexEntry>,
    options: ObservationArchiveOptions,
}

impl SegmentIndexStorage {
    fn new(options: ObservationArchiveOptions) -> Result<Self, EngineV2Error> {
        Ok(Self {
            directory: unique_archive_directory()?,
            sealed: Vec::new(),
            resident: Vec::new(),
            options,
        })
    }

    fn push(&mut self, entry: SegmentIndexEntry) -> Result<(), EngineV2Error> {
        if let Some(previous) = self.resident.last() {
            validate_adjacent(previous, &entry)?;
        } else if let Some(previous) = self.sealed.last() {
            if previous.end_boundary_ordinal != entry.start_boundary_ordinal
                || previous.end_tick != entry.start_tick
            {
                return Err(archive_error(
                    "sealed and resident index ranges are not contiguous",
                ));
            }
        } else if entry.start_boundary_ordinal != 0 {
            return Err(archive_error(
                "the first index range must start at boundary zero",
            ));
        }
        self.resident.push(entry);
        let spill_threshold = self
            .options
            .max_resident_entries
            .checked_add(self.options.chunk_entries)
            .ok_or(EngineV2Error::IdentityOverflow(
                "observation archive resident entry bound",
            ))?;
        if self.resident.len() >= spill_threshold {
            self.seal_oldest(self.options.chunk_entries)?;
        }
        Ok(())
    }

    fn finish_sealing(&mut self) -> Result<(), EngineV2Error> {
        while self.resident.len() > self.options.max_resident_entries {
            let excess = self.resident.len() - self.options.max_resident_entries;
            self.seal_oldest(excess.min(self.options.chunk_entries))?;
        }
        Ok(())
    }

    fn seal_oldest(&mut self, count: usize) -> Result<(), EngineV2Error> {
        if count == 0 || count > self.resident.len() {
            return Err(archive_error("invalid archive chunk seal count"));
        }
        let entries = self.resident.drain(..count).collect::<Vec<_>>();
        let descriptor = write_chunk(&self.directory, self.sealed.len(), &entries)?;
        self.sealed.push(descriptor);
        Ok(())
    }

    #[cfg(test)]
    fn all_entries(&self) -> Result<Vec<SegmentIndexEntry>, EngineV2Error> {
        let total = self
            .sealed
            .iter()
            .try_fold(self.resident.len(), |total, chunk| {
                total.checked_add(chunk.entry_count)
            })
            .ok_or(EngineV2Error::IdentityOverflow(
                "observation archive index entry count",
            ))?;
        let mut entries = Vec::with_capacity(total);
        for chunk in &self.sealed {
            entries.extend(read_chunk(chunk)?);
        }
        entries.extend(self.resident.iter().cloned());
        validate_index(&entries)?;
        Ok(entries)
    }

    fn entry_containing_boundary(
        &self,
        ordinal: u64,
    ) -> Result<Option<SegmentIndexEntry>, EngineV2Error> {
        let chunk_position = self
            .sealed
            .partition_point(|chunk| chunk.end_boundary_ordinal <= ordinal);
        if let Some(chunk) = self.sealed.get(chunk_position).filter(|chunk| {
            chunk.start_boundary_ordinal <= ordinal && ordinal < chunk.end_boundary_ordinal
        }) {
            return Ok(read_chunk(chunk)?.into_iter().find(|entry| {
                entry.start_boundary_ordinal <= ordinal && ordinal < entry.end_boundary_ordinal
            }));
        }
        Ok(self
            .resident
            .iter()
            .find(|entry| {
                entry.start_boundary_ordinal <= ordinal && ordinal < entry.end_boundary_ordinal
            })
            .cloned())
    }

    fn segment_origin_for_boundary(
        &self,
        ordinal: u64,
        terminal_ordinal: u64,
    ) -> Result<u64, EngineV2Error> {
        if terminal_ordinal == 0 {
            return Ok(0);
        }
        if ordinal == terminal_ordinal {
            if let Some(entry) = self.resident.last() {
                return Ok(entry.start_boundary_ordinal);
            }
            let chunk = self
                .sealed
                .last()
                .ok_or_else(|| archive_error("terminal archive has no segment index entry"))?;
            return read_chunk(chunk)?
                .last()
                .map(|entry| entry.start_boundary_ordinal)
                .ok_or_else(|| archive_error("terminal archive has an empty final index chunk"));
        }
        self.entry_containing_boundary(ordinal)?
            .map(|entry| entry.start_boundary_ordinal)
            .ok_or_else(|| {
                archive_error(format!(
                    "no segment index entry contains boundary {ordinal}"
                ))
            })
    }

    fn segment_origin_for_tick(&self, target: Tick) -> Result<u64, EngineV2Error> {
        if self.sealed.is_empty() && self.resident.is_empty() {
            return Ok(0);
        }
        let target = target.raw();
        let chunk_position = self
            .sealed
            .partition_point(|chunk| chunk.end_tick_raw < target);
        if let Some(chunk) = self.sealed.get(chunk_position) {
            return read_chunk(chunk)?
                .into_iter()
                .find(|entry| entry.end_tick_raw() >= target)
                .map(|entry| entry.start_boundary_ordinal)
                .ok_or_else(|| {
                    archive_error(
                        "sealed time-index descriptor does not cover its advertised endpoint",
                    )
                });
        }
        if let Some(entry) = self
            .resident
            .iter()
            .find(|entry| entry.end_tick_raw() >= target)
        {
            return Ok(entry.start_boundary_ordinal);
        }
        if let Some(entry) = self.resident.last() {
            return Ok(entry.start_boundary_ordinal);
        }
        let chunk = self
            .sealed
            .last()
            .ok_or_else(|| archive_error("terminal archive has no segment index entry"))?;
        read_chunk(chunk)?
            .last()
            .map(|entry| entry.start_boundary_ordinal)
            .ok_or_else(|| archive_error("terminal archive has an empty final index chunk"))
    }
}

impl Drop for SegmentIndexStorage {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}

struct ChunkDescriptor {
    path: PathBuf,
    entry_count: usize,
    start_boundary_ordinal: u64,
    end_boundary_ordinal: u64,
    end_tick: String,
    end_tick_raw: i128,
}

struct CheckpointCache {
    capacity: usize,
    entries: VecDeque<Checkpoint>,
}

struct Checkpoint {
    boundary_ordinal: u64,
    session: SimulationSession,
}

impl CheckpointCache {
    const fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: VecDeque::new(),
        }
    }

    fn fork(&mut self, boundary_ordinal: u64) -> Result<Option<SimulationSession>, EngineV2Error> {
        let Some(position) = self
            .entries
            .iter()
            .position(|entry| entry.boundary_ordinal == boundary_ordinal)
        else {
            return Ok(None);
        };
        let fork = self.entries[position].session.observation_probe_fork()?;
        if position + 1 < self.entries.len() {
            let entry = self
                .entries
                .remove(position)
                .expect("checkpoint position was found");
            self.entries.push_back(entry);
        }
        Ok(Some(fork))
    }

    fn insert(
        &mut self,
        boundary_ordinal: u64,
        session: &SimulationSession,
    ) -> Result<(), EngineV2Error> {
        if self.capacity == 0 {
            return Ok(());
        }
        if let Some(position) = self
            .entries
            .iter()
            .position(|entry| entry.boundary_ordinal == boundary_ordinal)
        {
            self.entries.remove(position);
        }
        while self.entries.len() >= self.capacity {
            self.entries.pop_front();
        }
        self.entries.push_back(Checkpoint {
            boundary_ordinal,
            session: session.observation_probe_fork()?,
        });
        Ok(())
    }
}

fn write_chunk(
    directory: &Path,
    chunk_index: usize,
    entries: &[SegmentIndexEntry],
) -> Result<ChunkDescriptor, EngineV2Error> {
    let first = entries
        .first()
        .ok_or_else(|| archive_error("cannot seal an empty index chunk"))?;
    let last = entries
        .last()
        .ok_or_else(|| archive_error("cannot seal an empty index chunk"))?;
    validate_index(entries)?;
    let payload = serde_json::to_vec(entries)
        .map_err(|error| archive_error(format!("index chunk encoding failed: {error}")))?;
    let payload_len = u64::try_from(payload.len())
        .map_err(|_| EngineV2Error::IdentityOverflow("observation archive chunk bytes"))?;
    let checksum = fnv1a64(&payload);
    let final_path = directory.join(format!("chunk-{chunk_index:08}.hqoa"));
    let temporary_path = directory.join(format!(".chunk-{chunk_index:08}.tmp"));
    let result = (|| {
        let mut file = File::create(&temporary_path).map_err(archive_io)?;
        file.write_all(ARCHIVE_MAGIC).map_err(archive_io)?;
        file.write_all(&payload_len.to_le_bytes())
            .map_err(archive_io)?;
        file.write_all(&checksum.to_le_bytes())
            .map_err(archive_io)?;
        file.write_all(&payload).map_err(archive_io)?;
        file.sync_all().map_err(archive_io)?;
        fs::rename(&temporary_path, &final_path).map_err(archive_io)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary_path);
    }
    result?;
    Ok(ChunkDescriptor {
        path: final_path,
        entry_count: entries.len(),
        start_boundary_ordinal: first.start_boundary_ordinal,
        end_boundary_ordinal: last.end_boundary_ordinal,
        end_tick: last.end_tick.clone(),
        end_tick_raw: last.end_tick_raw(),
    })
}

fn read_chunk(descriptor: &ChunkDescriptor) -> Result<Vec<SegmentIndexEntry>, EngineV2Error> {
    let mut bytes = Vec::new();
    File::open(&descriptor.path)
        .map_err(archive_io)?
        .read_to_end(&mut bytes)
        .map_err(archive_io)?;
    if bytes.len() < HEADER_BYTES || &bytes[..ARCHIVE_MAGIC.len()] != ARCHIVE_MAGIC {
        return Err(archive_error("index chunk header is invalid or truncated"));
    }
    let payload_len = u64::from_le_bytes(
        bytes[8..16]
            .try_into()
            .expect("fixed archive payload-length header"),
    );
    let checksum = u64::from_le_bytes(
        bytes[16..24]
            .try_into()
            .expect("fixed archive checksum header"),
    );
    let payload = &bytes[HEADER_BYTES..];
    if usize::try_from(payload_len).ok() != Some(payload.len()) {
        return Err(archive_error(
            "index chunk payload length does not match its header",
        ));
    }
    if fnv1a64(payload) != checksum {
        return Err(archive_error("index chunk checksum mismatch"));
    }
    let entries = serde_json::from_slice::<Vec<SegmentIndexEntry>>(payload)
        .map_err(|error| archive_error(format!("index chunk decoding failed: {error}")))?;
    if entries.len() != descriptor.entry_count {
        return Err(archive_error(
            "index chunk entry count does not match its descriptor",
        ));
    }
    validate_index(&entries)?;
    Ok(entries)
}

fn validate_index(entries: &[SegmentIndexEntry]) -> Result<(), EngineV2Error> {
    for pair in entries.windows(2) {
        validate_adjacent(&pair[0], &pair[1])?;
    }
    Ok(())
}

fn validate_adjacent(
    previous: &SegmentIndexEntry,
    next: &SegmentIndexEntry,
) -> Result<(), EngineV2Error> {
    if previous.end_boundary_ordinal != next.start_boundary_ordinal
        || previous.end_tick != next.start_tick
        || previous.trace_end_row != next.trace_start_row
    {
        return Err(archive_error("observation index ranges are not contiguous"));
    }
    Ok(())
}

fn unique_archive_directory() -> Result<PathBuf, EngineV2Error> {
    let process = std::process::id();
    for _ in 0..1024 {
        let id = NEXT_ARCHIVE_ID.fetch_add(1, Ordering::Relaxed);
        let directory =
            std::env::temp_dir().join(format!("hybridqc-observation-{process}-{id:016x}"));
        match fs::create_dir(&directory) {
            Ok(()) => return Ok(directory),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(archive_io(error)),
        }
    }
    Err(archive_error(
        "could not allocate a unique observation archive directory",
    ))
}

fn digest_parts(parts: &[&str]) -> String {
    let mut hash = 14_695_981_039_346_656_037_u64;
    for part in parts {
        hash = fnv1a64_update(hash, part.as_bytes());
        hash = fnv1a64_update(hash, &[0xff]);
    }
    format!("{hash:016x}")
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    fnv1a64_update(14_695_981_039_346_656_037, bytes)
}

fn fnv1a64_update(mut hash: u64, bytes: &[u8]) -> u64 {
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(1_099_511_628_211);
    }
    hash
}

fn archive_error(message: impl Into<String>) -> EngineV2Error {
    EngineV2Error::ObservationArchive(message.into())
}

fn archive_io(error: impl ToString) -> EngineV2Error {
    archive_error(format!("I/O failed: {}", error.to_string()))
}
