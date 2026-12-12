use std::collections::{BTreeMap, BTreeSet};

use super::process::QecStore;
use super::{QecPhase, QecWindowStreamId};
use crate::engine_v2::foundation::{
    AllocationId, EngineV2Error, InstanceId, LogicalOpId, ResourceId, TokenId,
};
use crate::engine_v2::resource::Allocation;

use super::QecProgramAuthority;

#[cfg(test)]
use crate::engine_v2::foundation::performance_instrumentation::record_performance_footprint;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum QecBufferTokenRole {
    SyndromeRound(u64),
    FeedbackWindow(u64),
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct QecBufferTokenKey {
    pub stream: QecWindowStreamId,
    pub role: QecBufferTokenRole,
}

impl QecBufferTokenKey {
    pub const fn new(stream: QecWindowStreamId, role: QecBufferTokenRole) -> Self {
        Self { stream, role }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QecBufferToken {
    key: QecBufferTokenKey,
    token: TokenId,
    producer: LogicalOpId,
    allocation: Allocation,
}

impl QecBufferToken {
    pub const fn key(&self) -> QecBufferTokenKey {
        self.key
    }

    pub const fn role(&self) -> QecBufferTokenRole {
        self.key.role
    }

    pub const fn token(&self) -> TokenId {
        self.token
    }

    pub const fn producer(&self) -> &LogicalOpId {
        &self.producer
    }

    pub const fn allocation(&self) -> &Allocation {
        &self.allocation
    }

    pub const fn resource(&self) -> ResourceId {
        self.allocation.resource
    }

    fn validate(&self, program: &dyn QecProgramAuthority) -> Result<(), EngineV2Error> {
        let Some((process, phase)) = program.qec_phase_authority(self.producer.template) else {
            return Err(token_invariant(
                "QEC buffer token producer is not an owned process phase",
            ));
        };
        let role = match phase {
            QecPhase::SyndromeTransfer => {
                QecBufferTokenRole::SyndromeRound(self.producer.iteration)
            }
            QecPhase::FeedbackTransfer => {
                QecBufferTokenRole::FeedbackWindow(self.producer.iteration)
            }
            _ => {
                return Err(token_invariant(
                    "QEC buffer token producer is not a transfer phase",
                ))
            }
        };
        let process_authority = program.qec_process_authority(process).ok_or_else(|| {
            token_invariant("QEC buffer token has no immutable process authority")
        })?;
        if self.key
            != QecBufferTokenKey::new(
                QecWindowStreamId::new(self.producer.job, process, self.producer.attempt),
                role,
            )
            || self.producer.job != process_authority.job
            || self.producer.iteration >= process_authority.rounds
            || self.allocation.instance != InstanceId(self.producer.instance)
        {
            return Err(token_invariant(
                "QEC buffer token provenance is not canonical",
            ));
        }
        Ok(())
    }

    fn append_signature(&self, bytes: &mut Vec<u8>) {
        append_key(bytes, self.key);
        bytes.extend_from_slice(&self.token.0.to_le_bytes());
        bytes.extend_from_slice(&self.producer.job.0.to_le_bytes());
        bytes.extend_from_slice(&self.producer.template.0.to_le_bytes());
        self.producer.scope.append_signature(bytes);
        bytes.extend_from_slice(&self.producer.iteration.to_le_bytes());
        bytes.extend_from_slice(&self.producer.branch.to_le_bytes());
        bytes.extend_from_slice(&self.producer.attempt.to_le_bytes());
        bytes.extend_from_slice(&self.producer.instance.to_le_bytes());
        self.allocation.append_signature(bytes);
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QecBufferTokenEdit {
    key: QecBufferTokenKey,
    before: Option<QecBufferToken>,
    after: Option<QecBufferToken>,
}

impl QecBufferTokenEdit {
    pub const fn key(&self) -> &QecBufferTokenKey {
        &self.key
    }

    pub const fn before(&self) -> Option<&QecBufferToken> {
        self.before.as_ref()
    }

    pub const fn after(&self) -> Option<&QecBufferToken> {
        self.after.as_ref()
    }

    pub(crate) const fn endpoints(&self) -> (&Option<QecBufferToken>, &Option<QecBufferToken>) {
        (&self.before, &self.after)
    }

    pub(crate) fn remove(token: QecBufferToken) -> Self {
        Self {
            key: token.key,
            before: Some(token),
            after: None,
        }
    }

    fn validate(&self, program: &dyn QecProgramAuthority) -> Result<(), EngineV2Error> {
        if !matches!(
            (&self.before, &self.after),
            (None, Some(_)) | (Some(_), None)
        ) {
            return Err(token_invariant(
                "QEC buffer token edit must create or remove ownership",
            ));
        }
        for token in [self.before.as_ref(), self.after.as_ref()]
            .into_iter()
            .flatten()
        {
            token.validate(program)?;
            if token.key != self.key {
                return Err(token_invariant(
                    "QEC buffer token edit endpoint has the wrong key",
                ));
            }
        }
        Ok(())
    }
}

impl QecStore {
    pub(crate) fn plan_buffer_token_handoff_with_authority(
        &self,
        program: &dyn QecProgramAuthority,
        producer: &LogicalOpId,
        token: TokenId,
        allocation: Allocation,
    ) -> Result<QecBufferTokenEdit, EngineV2Error> {
        let (process, phase) = program
            .qec_phase_authority(producer.template)
            .ok_or_else(|| {
                token_invariant("QEC buffer handoff producer is not an owned process phase")
            })?;
        let role = match phase {
            QecPhase::SyndromeTransfer => QecBufferTokenRole::SyndromeRound(producer.iteration),
            QecPhase::FeedbackTransfer => QecBufferTokenRole::FeedbackWindow(producer.iteration),
            _ => {
                return Err(token_invariant(
                    "QEC buffer handoff producer is not a transfer phase",
                ))
            }
        };
        let key = QecBufferTokenKey::new(
            QecWindowStreamId::new(producer.job, process, producer.attempt),
            role,
        );
        let record = QecBufferToken {
            key,
            token,
            producer: producer.clone(),
            allocation,
        };
        record.validate(program)?;
        if self.buffer_tokens.contains_key(&key)
            || self.buffer_tokens.values().any(|existing| {
                existing.allocation.id == record.allocation.id
                    || (existing.resource(), existing.token())
                        == (record.resource(), record.token())
            })
        {
            return Err(token_invariant(
                "QEC buffer handoff duplicates active token ownership",
            ));
        }
        Ok(QecBufferTokenEdit {
            key,
            before: None,
            after: Some(record),
        })
    }

    pub fn buffer_token(&self, key: &QecBufferTokenKey) -> Option<&QecBufferToken> {
        self.buffer_tokens.get(key)
    }

    pub fn buffer_allocation_count(&self) -> usize {
        self.buffer_tokens.len()
    }

    pub(crate) fn active_buffer_tokens(&self) -> impl Iterator<Item = &QecBufferToken> {
        self.buffer_tokens.values()
    }

    pub(in crate::engine_v2) fn synchronize_buffer_allocation_clocks<F>(
        &mut self,
        mut authoritative_allocation: F,
    ) -> Result<(), EngineV2Error>
    where
        F: FnMut(AllocationId) -> Option<Allocation>,
    {
        let mut projected_clocks = Vec::with_capacity(self.buffer_tokens.len());
        for (key, token) in &self.buffer_tokens {
            let allocation = authoritative_allocation(token.allocation.id).ok_or_else(|| {
                token_invariant("QEC buffer token lost its authoritative resource allocation")
            })?;
            let mut normalized_mirror = token.allocation.clone();
            normalized_mirror.started_at = allocation.started_at;
            if normalized_mirror != allocation {
                return Err(token_invariant(
                    "QEC buffer token diverges from its authoritative resource allocation",
                ));
            }
            projected_clocks.push((*key, allocation.started_at));
        }
        for (key, started_at) in projected_clocks {
            self.buffer_tokens
                .get_mut(&key)
                .expect("validated QEC buffer token remains resident")
                .allocation
                .started_at = started_at;
        }
        Ok(())
    }

    pub(crate) fn plan_buffer_stream_release(
        &self,
        stream: QecWindowStreamId,
    ) -> Vec<QecBufferTokenEdit> {
        self.buffer_tokens
            .range(
                QecBufferTokenKey::new(stream, QecBufferTokenRole::SyndromeRound(0))
                    ..=QecBufferTokenKey::new(stream, QecBufferTokenRole::FeedbackWindow(u64::MAX)),
            )
            .filter(|(key, _)| key.stream == stream)
            .map(|(_, token)| QecBufferTokenEdit::remove(token.clone()))
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn buffer_token_for_allocation(
        &self,
        allocation: AllocationId,
    ) -> Option<&QecBufferToken> {
        self.buffer_tokens
            .values()
            .find(|token| token.allocation.id == allocation)
    }

    pub(crate) fn buffer_token_for_physical_token(
        &self,
        resource: ResourceId,
        token: TokenId,
    ) -> Option<&QecBufferToken> {
        self.buffer_tokens
            .values()
            .find(|owned| owned.resource() == resource && owned.token() == token)
    }

    pub(crate) fn validate_buffer_tokens(
        &self,
        program: &dyn QecProgramAuthority,
    ) -> Result<(), EngineV2Error> {
        validate_token_map(program, &self.buffer_tokens)
    }

    pub(crate) fn preflight_buffer_token_edits(
        &self,
        program: &dyn QecProgramAuthority,
        edits: &[QecBufferTokenEdit],
        applying: bool,
    ) -> Result<(), EngineV2Error> {
        if edits.is_empty() {
            return Ok(());
        }
        if edits.len() == 1 {
            let (replacement, _) =
                self.project_single_buffer_token_edit(program, &edits[0], applying)?;
            return validate_single_token_projection(
                program,
                &self.buffer_tokens,
                edits[0].key,
                replacement,
            );
        }
        let projected = self.projected_buffer_tokens(program, edits, applying)?;
        validate_token_map(program, &projected)
    }

    pub(crate) fn projected_buffer_allocation_count(
        &self,
        program: &dyn QecProgramAuthority,
        edits: &[QecBufferTokenEdit],
        applying: bool,
    ) -> Result<usize, EngineV2Error> {
        if edits.is_empty() {
            return Ok(self.buffer_tokens.len());
        }
        if edits.len() == 1 {
            return self
                .project_single_buffer_token_edit(program, &edits[0], applying)
                .map(|(_, count)| count);
        }
        Ok(self
            .projected_buffer_tokens(program, edits, applying)?
            .len())
    }

    pub(crate) fn commit_buffer_token_preflighted(
        &mut self,
        edits: &[QecBufferTokenEdit],
        applying: bool,
    ) {
        if applying {
            for edit in edits {
                match &edit.after {
                    Some(token) => {
                        self.buffer_tokens.insert(edit.key, token.clone());
                    }
                    None => {
                        self.buffer_tokens.remove(&edit.key);
                    }
                }
            }
        } else {
            for edit in edits.iter().rev() {
                match &edit.before {
                    Some(token) => {
                        self.buffer_tokens.insert(edit.key, token.clone());
                    }
                    None => {
                        self.buffer_tokens.remove(&edit.key);
                    }
                }
            }
        }
    }

    fn project_single_buffer_token_edit<'a>(
        &self,
        program: &dyn QecProgramAuthority,
        edit: &'a QecBufferTokenEdit,
        applying: bool,
    ) -> Result<(Option<&'a QecBufferToken>, usize), EngineV2Error> {
        edit.validate(program)?;
        let (before, after) = if applying {
            (&edit.before, &edit.after)
        } else {
            (&edit.after, &edit.before)
        };
        if self.buffer_tokens.get(&edit.key) != before.as_ref() {
            return Err(token_invariant(
                "QEC buffer token edit chain has a stale endpoint",
            ));
        }
        let count = match (before.is_some(), after.is_some()) {
            (false, true) => {
                self.buffer_tokens
                    .len()
                    .checked_add(1)
                    .ok_or(EngineV2Error::IdentityOverflow(
                        "QEC buffer token allocation count",
                    ))
            }
            (true, false) => self.buffer_tokens.len().checked_sub(1).ok_or_else(|| {
                token_invariant("QEC buffer token removal underflowed the active allocation count")
            }),
            _ => unreachable!("validated QEC buffer token edits create or remove one token"),
        }?;
        Ok((after.as_ref(), count))
    }

    pub(super) fn append_buffer_token_signature(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&(self.buffer_tokens.len() as u64).to_le_bytes());
        for token in self.buffer_tokens.values() {
            token.append_signature(bytes);
        }
    }

    pub(crate) fn projected_buffer_tokens(
        &self,
        program: &dyn QecProgramAuthority,
        edits: &[QecBufferTokenEdit],
        applying: bool,
    ) -> Result<BTreeMap<QecBufferTokenKey, QecBufferToken>, EngineV2Error> {
        #[cfg(test)]
        record_performance_footprint(|footprint| {
            footprint.qec_buffer_projections += 1;
        });
        let mut projected = self.buffer_tokens.clone();
        let ordered: Box<dyn Iterator<Item = &QecBufferTokenEdit>> = if applying {
            Box::new(edits.iter())
        } else {
            Box::new(edits.iter().rev())
        };
        for edit in ordered {
            edit.validate(program)?;
            let (before, after) = if applying {
                (&edit.before, &edit.after)
            } else {
                (&edit.after, &edit.before)
            };
            if projected.get(&edit.key) != before.as_ref() {
                return Err(token_invariant(
                    "QEC buffer token edit chain has a stale endpoint",
                ));
            }
            match after {
                Some(token) => {
                    projected.insert(edit.key, token.clone());
                }
                None => {
                    projected.remove(&edit.key);
                }
            }
        }
        Ok(projected)
    }
}

fn validate_token_map(
    program: &dyn QecProgramAuthority,
    tokens: &BTreeMap<QecBufferTokenKey, QecBufferToken>,
) -> Result<(), EngineV2Error> {
    let mut allocations = BTreeSet::new();
    let mut physical_tokens = BTreeSet::new();
    for (key, token) in tokens {
        validate_token_entry(program, key, token, &mut allocations, &mut physical_tokens)?;
    }
    Ok(())
}

fn validate_single_token_projection(
    program: &dyn QecProgramAuthority,
    tokens: &BTreeMap<QecBufferTokenKey, QecBufferToken>,
    key: QecBufferTokenKey,
    replacement: Option<&QecBufferToken>,
) -> Result<(), EngineV2Error> {
    let mut allocations = BTreeSet::new();
    let mut physical_tokens = BTreeSet::new();
    for (resident_key, token) in tokens.range(..key) {
        validate_token_entry(
            program,
            resident_key,
            token,
            &mut allocations,
            &mut physical_tokens,
        )?;
    }
    if let Some(token) = replacement {
        validate_token_entry(program, &key, token, &mut allocations, &mut physical_tokens)?;
    }
    for (resident_key, token) in tokens.range(key..) {
        if *resident_key != key {
            validate_token_entry(
                program,
                resident_key,
                token,
                &mut allocations,
                &mut physical_tokens,
            )?;
        }
    }
    Ok(())
}

fn validate_token_entry(
    program: &dyn QecProgramAuthority,
    key: &QecBufferTokenKey,
    token: &QecBufferToken,
    allocations: &mut BTreeSet<AllocationId>,
    physical_tokens: &mut BTreeSet<(ResourceId, TokenId)>,
) -> Result<(), EngineV2Error> {
    token.validate(program)?;
    if token.key != *key
        || !allocations.insert(token.allocation.id)
        || !physical_tokens.insert((token.resource(), token.token()))
    {
        return Err(token_invariant(
            "QEC buffer token store has duplicate physical ownership",
        ));
    }
    Ok(())
}

fn append_key(bytes: &mut Vec<u8>, key: QecBufferTokenKey) {
    bytes.extend_from_slice(&key.stream.job.0.to_le_bytes());
    bytes.extend_from_slice(&key.stream.process.0.to_le_bytes());
    bytes.extend_from_slice(&key.stream.attempt.to_le_bytes());
    match key.role {
        QecBufferTokenRole::SyndromeRound(round) => {
            bytes.push(0);
            bytes.extend_from_slice(&round.to_le_bytes());
        }
        QecBufferTokenRole::FeedbackWindow(window) => {
            bytes.push(1);
            bytes.extend_from_slice(&window.to_le_bytes());
        }
    }
}

fn token_invariant(message: &str) -> EngineV2Error {
    EngineV2Error::KernelInvariant {
        phase: "qec-buffer-token",
        message: message.to_string(),
    }
}
