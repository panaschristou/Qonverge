use std::{cell::Cell, mem::size_of, mem::MaybeUninit, sync::Arc};

use super::error::{ConstructionLimitKind, EngineV2Error};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct MaterializationLimits {
    pub(crate) max_structural_steps_per_poll: u64,
    pub(crate) max_chunks_per_batch: u32,
    pub(crate) max_partition_breakpoints: u32,
    pub(crate) max_structural_atoms: u32,
    pub(crate) max_execution_path_depth: u32,
    pub(crate) max_binding_candidates: u32,
    pub(crate) max_replay_runs_per_poll: u32,
    pub(crate) max_generation_runs: u32,
    pub(crate) max_dependency_guards: u32,
    pub(crate) max_signature_bytes_per_component: u64,
    pub(crate) max_temporary_bytes: u64,
    pub(crate) max_fallback_members_per_poll: u32,
    pub(crate) max_fallback_work_per_kernel_entry: u64,
}

impl Default for MaterializationLimits {
    fn default() -> Self {
        Self {
            max_structural_steps_per_poll: 1_000_000,
            max_chunks_per_batch: 65_536,
            max_partition_breakpoints: 65_536,
            max_structural_atoms: 65_536,
            max_execution_path_depth: 4_096,
            max_binding_candidates: 4_096,
            max_replay_runs_per_poll: 65_536,
            max_generation_runs: 65_536,
            max_dependency_guards: 65_536,
            max_signature_bytes_per_component: 64 * 1024 * 1024,
            max_temporary_bytes: 256 * 1024 * 1024,
            max_fallback_members_per_poll: 4_096,
            max_fallback_work_per_kernel_entry: 1_000_000,
        }
    }
}

impl MaterializationLimits {
    fn validate(&self) -> Result<(), EngineV2Error> {
        let all_nonzero = self.max_structural_steps_per_poll > 0
            && self.max_chunks_per_batch > 0
            && self.max_partition_breakpoints > 0
            && self.max_structural_atoms > 0
            && self.max_execution_path_depth > 0
            && self.max_binding_candidates > 0
            && self.max_replay_runs_per_poll > 0
            && self.max_generation_runs > 0
            && self.max_dependency_guards > 0
            && self.max_signature_bytes_per_component > 0
            && self.max_temporary_bytes > 0
            && self.max_fallback_members_per_poll > 0
            && self.max_fallback_work_per_kernel_entry > 0;
        if !all_nonzero {
            return Err(EngineV2Error::ModelValidation(
                "materialization limits must all be nonzero".to_string(),
            ));
        }
        Ok(())
    }

    fn check_component_signature_bytes(
        &self,
        bytes: u64,
        authority: &'static str,
    ) -> Result<(), EngineV2Error> {
        if bytes > self.max_signature_bytes_per_component {
            return Err(EngineV2Error::ConstructionLimit {
                authority,
                kind: ConstructionLimitKind::ComponentSignatureBytes,
                requested: bytes,
                limit: self.max_signature_bytes_per_component,
            });
        }
        Ok(())
    }
}

pub(crate) trait CanonicalSignatureSink {
    fn write_bytes(&mut self, bytes: &[u8]) -> Result<(), EngineV2Error>;

    fn write_u8(&mut self, value: u8) -> Result<(), EngineV2Error> {
        self.write_bytes(&[value])
    }

    fn write_u16(&mut self, value: u16) -> Result<(), EngineV2Error> {
        self.write_bytes(&value.to_le_bytes())
    }

    fn write_u32(&mut self, value: u32) -> Result<(), EngineV2Error> {
        self.write_bytes(&value.to_le_bytes())
    }

    fn write_u64(&mut self, value: u64) -> Result<(), EngineV2Error> {
        self.write_bytes(&value.to_le_bytes())
    }

    fn write_i64(&mut self, value: i64) -> Result<(), EngineV2Error> {
        self.write_bytes(&value.to_le_bytes())
    }

    fn write_u128(&mut self, value: u128) -> Result<(), EngineV2Error> {
        self.write_bytes(&value.to_le_bytes())
    }

    fn write_i128(&mut self, value: i128) -> Result<(), EngineV2Error> {
        self.write_bytes(&value.to_le_bytes())
    }

    fn write_len(&mut self, len: usize, authority: &'static str) -> Result<(), EngineV2Error> {
        self.write_u64(u64::try_from(len).map_err(|_| EngineV2Error::IdentityOverflow(authority))?)
    }

    fn write_len_prefixed(
        &mut self,
        bytes: &[u8],
        authority: &'static str,
    ) -> Result<(), EngineV2Error> {
        self.write_len(bytes.len(), authority)?;
        self.write_bytes(bytes)
    }
}

impl CanonicalSignatureSink for Vec<u8> {
    fn write_bytes(&mut self, bytes: &[u8]) -> Result<(), EngineV2Error> {
        self.extend_from_slice(bytes);
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[cfg(test)]
pub(crate) struct ConstructionMetrics {
    pub(crate) allocation_attempts: u64,
    pub(crate) signature_components: u64,
    pub(crate) temporary_bytes: u64,
    pub(crate) peak_temporary_bytes: u64,
}

pub(crate) struct ConstructionContext<'limits> {
    limits: &'limits MaterializationLimits,
    allocation_attempts: Cell<u64>,
    signature_components: Cell<u64>,
    temporary_bytes: Cell<u64>,
    peak_temporary_bytes: Cell<u64>,
}

impl<'limits> ConstructionContext<'limits> {
    pub(crate) fn new(limits: &'limits MaterializationLimits) -> Result<Self, EngineV2Error> {
        limits.validate()?;
        Ok(Self {
            limits,
            allocation_attempts: Cell::new(0),
            signature_components: Cell::new(0),
            temporary_bytes: Cell::new(0),
            peak_temporary_bytes: Cell::new(0),
        })
    }

    pub(crate) const fn limits(&self) -> &MaterializationLimits {
        self.limits
    }

    #[cfg(test)]
    pub(crate) fn metrics(&self) -> ConstructionMetrics {
        ConstructionMetrics {
            allocation_attempts: self.allocation_attempts.get(),
            signature_components: self.signature_components.get(),
            temporary_bytes: self.temporary_bytes.get(),
            peak_temporary_bytes: self.peak_temporary_bytes.get(),
        }
    }

    pub(crate) fn build_arc_slice_exact<T, I>(
        &self,
        count: usize,
        values: I,
        maximum: u32,
        authority: &'static str,
    ) -> Result<Arc<[T]>, EngineV2Error>
    where
        I: IntoIterator<Item = T>,
    {
        self.build_arc_slice_with_limit(
            count,
            values,
            u64::from(maximum),
            ConstructionLimitKind::Count,
            authority,
        )
    }

    pub(crate) fn build_execution_path_slice_exact<T, I>(
        &self,
        count: usize,
        values: I,
        authority: &'static str,
    ) -> Result<Arc<[T]>, EngineV2Error>
    where
        I: IntoIterator<Item = T>,
    {
        self.build_arc_slice_with_limit(
            count,
            values,
            u64::from(self.limits.max_execution_path_depth),
            ConstructionLimitKind::Depth,
            authority,
        )
    }

    pub(crate) fn try_build_execution_path_slice_exact<T, I>(
        &self,
        count: usize,
        values: I,
        authority: &'static str,
    ) -> Result<Arc<[T]>, EngineV2Error>
    where
        I: IntoIterator<Item = Result<T, EngineV2Error>>,
    {
        self.try_build_arc_slice_with_limit(
            count,
            values,
            u64::from(self.limits.max_execution_path_depth),
            ConstructionLimitKind::Depth,
            authority,
        )
    }

    fn build_arc_slice_with_limit<T, I>(
        &self,
        count: usize,
        values: I,
        limit: u64,
        kind: ConstructionLimitKind,
        authority: &'static str,
    ) -> Result<Arc<[T]>, EngineV2Error>
    where
        I: IntoIterator<Item = T>,
    {
        self.try_build_arc_slice_with_limit(
            count,
            values.into_iter().map(Ok),
            limit,
            kind,
            authority,
        )
    }

    fn try_build_arc_slice_with_limit<T, I>(
        &self,
        count: usize,
        values: I,
        limit: u64,
        kind: ConstructionLimitKind,
        authority: &'static str,
    ) -> Result<Arc<[T]>, EngineV2Error>
    where
        I: IntoIterator<Item = Result<T, EngineV2Error>>,
    {
        let requested =
            u64::try_from(count).map_err(|_| EngineV2Error::IdentityOverflow(authority))?;
        if requested > limit {
            return Err(EngineV2Error::ConstructionLimit {
                authority,
                kind,
                requested,
                limit,
            });
        }
        let element_bytes = u64::try_from(size_of::<T>())
            .map_err(|_| EngineV2Error::IdentityOverflow(authority))?;
        let bytes = requested
            .checked_mul(element_bytes)
            .ok_or(EngineV2Error::IdentityOverflow(authority))?;
        if bytes > self.limits.max_temporary_bytes {
            return Err(EngineV2Error::ConstructionLimit {
                authority,
                kind: ConstructionLimitKind::TemporaryBytes,
                requested: bytes,
                limit: self.limits.max_temporary_bytes,
            });
        }

        let mut values = values.into_iter();
        if count == 0 {
            if let Some(value) = values.next() {
                value?;
                return Err(EngineV2Error::KernelInvariant {
                    phase: "construction",
                    message: format!("{authority} exact iterator exceeded its declared length"),
                });
            }
            self.record_allocation_attempt()?;
            return Ok(Arc::from([]));
        }

        let _reservation = self.reserve_temporary(bytes, authority)?;
        self.record_allocation_attempt()?;
        let mut storage = Arc::<[T]>::new_uninit_slice(count);
        let target = Arc::get_mut(&mut storage).ok_or(EngineV2Error::KernelInvariant {
            phase: "construction",
            message: format!("fresh {authority} allocation is unexpectedly shared"),
        })?;
        let mut initialized = InitializedPrefixGuard::new(target);
        while initialized.len() < count {
            let Some(value) = values.next() else {
                return Err(EngineV2Error::KernelInvariant {
                    phase: "construction",
                    message: format!("{authority} exact iterator ended before its declared length"),
                });
            };
            initialized.push(value?);
        }
        if let Some(extra) = values.next() {
            drop(extra?);
            return Err(EngineV2Error::KernelInvariant {
                phase: "construction",
                message: format!("{authority} exact iterator exceeded its declared length"),
            });
        }
        initialized.disarm();
        drop(initialized);

        // Every slot was initialized exactly once above and the iterator is exhausted.
        Ok(unsafe { storage.assume_init() })
    }

    pub(crate) fn build_signature<F>(
        &self,
        authority: &'static str,
        encode: F,
    ) -> Result<Arc<[u8]>, EngineV2Error>
    where
        F: Fn(&mut dyn CanonicalSignatureSink) -> Result<(), EngineV2Error>,
    {
        let mut counter = SignatureCounter::new(authority);
        encode(&mut counter)?;
        let encoded_len = counter.finish()?;
        self.limits
            .check_component_signature_bytes(encoded_len, authority)?;
        let capacity = usize::try_from(encoded_len)
            .map_err(|_| EngineV2Error::IdentityOverflow("signature allocation"))?;
        let _reservation = self.reserve_temporary(encoded_len, authority)?;
        self.record_allocation_attempt()?;

        let mut storage = Arc::<[u8]>::new_uninit_slice(capacity);
        let target = Arc::get_mut(&mut storage).ok_or(EngineV2Error::KernelInvariant {
            phase: "construction",
            message: "fresh signature allocation is unexpectedly shared".to_string(),
        })?;
        let mut writer = ExactSignatureWriter::new(target, authority);
        encode(&mut writer)?;
        writer.finish()?;
        drop(writer);

        // ExactSignatureWriter initialized every element before finish accepted it.
        let signature = unsafe { storage.assume_init() };
        self.signature_components
            .set(self.signature_components.get().checked_add(1).ok_or(
                EngineV2Error::IdentityOverflow("constructed signature-component counter"),
            )?);
        Ok(signature)
    }

    pub(crate) fn verify_signature<F>(
        &self,
        signature: &[u8],
        authority: &'static str,
        encode: F,
    ) -> Result<(), EngineV2Error>
    where
        F: Fn(&mut dyn CanonicalSignatureSink) -> Result<(), EngineV2Error>,
    {
        let length = u64::try_from(signature.len())
            .map_err(|_| EngineV2Error::IdentityOverflow("signature verification length"))?;
        self.limits
            .check_component_signature_bytes(length, authority)?;
        let mut verifier = SignatureVerifier::new(signature, authority);
        encode(&mut verifier)?;
        verifier.finish()
    }

    fn reserve_temporary(
        &self,
        bytes: u64,
        authority: &'static str,
    ) -> Result<TemporaryReservation<'_, 'limits>, EngineV2Error> {
        let requested = self.temporary_bytes.get().checked_add(bytes).ok_or(
            EngineV2Error::IdentityOverflow("materialization temporary-byte accounting"),
        )?;
        if requested > self.limits.max_temporary_bytes {
            return Err(EngineV2Error::ConstructionLimit {
                authority,
                kind: ConstructionLimitKind::TemporaryBytes,
                requested,
                limit: self.limits.max_temporary_bytes,
            });
        }
        self.temporary_bytes.set(requested);
        self.peak_temporary_bytes
            .set(self.peak_temporary_bytes.get().max(requested));
        Ok(TemporaryReservation {
            context: self,
            bytes,
        })
    }

    fn record_allocation_attempt(&self) -> Result<(), EngineV2Error> {
        self.allocation_attempts
            .set(self.allocation_attempts.get().checked_add(1).ok_or(
                EngineV2Error::IdentityOverflow("construction allocation-attempt counter"),
            )?);
        Ok(())
    }
}

fn drop_initialized_prefix<T>(target: &mut [MaybeUninit<T>], initialized: usize) {
    for slot in &mut target[..initialized] {
        // Only the prefix counted by `initialized` has been written.
        unsafe { slot.assume_init_drop() };
    }
}

struct InitializedPrefixGuard<'a, T> {
    target: &'a mut [MaybeUninit<T>],
    initialized: usize,
}

impl<'a, T> InitializedPrefixGuard<'a, T> {
    fn new(target: &'a mut [MaybeUninit<T>]) -> Self {
        Self {
            target,
            initialized: 0,
        }
    }

    const fn len(&self) -> usize {
        self.initialized
    }

    fn push(&mut self, value: T) {
        self.target[self.initialized].write(value);
        self.initialized += 1;
    }

    fn disarm(&mut self) {
        self.initialized = 0;
    }
}

impl<T> Drop for InitializedPrefixGuard<'_, T> {
    fn drop(&mut self) {
        drop_initialized_prefix(self.target, self.initialized);
    }
}

struct TemporaryReservation<'context, 'limits> {
    context: &'context ConstructionContext<'limits>,
    bytes: u64,
}

impl Drop for TemporaryReservation<'_, '_> {
    fn drop(&mut self) {
        self.context.temporary_bytes.set(
            self.context
                .temporary_bytes
                .get()
                .checked_sub(self.bytes)
                .expect("temporary reservations release exactly what they acquired"),
        );
    }
}

struct SignatureCounter {
    authority: &'static str,
    len: Option<u64>,
}

impl SignatureCounter {
    const fn new(authority: &'static str) -> Self {
        Self {
            authority,
            len: Some(0),
        }
    }

    fn finish(self) -> Result<u64, EngineV2Error> {
        self.len
            .ok_or(EngineV2Error::IdentityOverflow(self.authority))
    }
}

impl CanonicalSignatureSink for SignatureCounter {
    fn write_bytes(&mut self, bytes: &[u8]) -> Result<(), EngineV2Error> {
        self.len = self.len.and_then(|len| {
            u64::try_from(bytes.len())
                .ok()
                .and_then(|bytes| len.checked_add(bytes))
        });
        if self.len.is_none() {
            return Err(EngineV2Error::IdentityOverflow(self.authority));
        }
        Ok(())
    }
}

struct ExactSignatureWriter<'a> {
    initialized: InitializedPrefixGuard<'a, u8>,
    authority: &'static str,
}

impl<'a> ExactSignatureWriter<'a> {
    fn new(target: &'a mut [MaybeUninit<u8>], authority: &'static str) -> Self {
        Self {
            initialized: InitializedPrefixGuard::new(target),
            authority,
        }
    }

    fn finish(&mut self) -> Result<(), EngineV2Error> {
        if self.initialized.len() != self.initialized.target.len() {
            return Err(EngineV2Error::SignatureLengthMismatch {
                authority: self.authority,
                expected: usize_as_u64(self.initialized.target.len(), "signature expected length")?,
                actual: usize_as_u64(self.initialized.len(), "signature actual length")?,
            });
        }
        self.initialized.disarm();
        Ok(())
    }
}

impl CanonicalSignatureSink for ExactSignatureWriter<'_> {
    fn write_bytes(&mut self, bytes: &[u8]) -> Result<(), EngineV2Error> {
        let end = self
            .initialized
            .len()
            .checked_add(bytes.len())
            .ok_or(EngineV2Error::IdentityOverflow("signature writer position"))?;
        if end > self.initialized.target.len() {
            return Err(EngineV2Error::SignatureLengthMismatch {
                authority: self.authority,
                expected: usize_as_u64(self.initialized.target.len(), "signature expected length")?,
                actual: usize_as_u64(end, "signature actual length")?,
            });
        }
        for value in bytes {
            self.initialized.push(*value);
        }
        Ok(())
    }
}

struct SignatureVerifier<'a> {
    expected: &'a [u8],
    authority: &'static str,
    position: usize,
}

impl<'a> SignatureVerifier<'a> {
    const fn new(expected: &'a [u8], authority: &'static str) -> Self {
        Self {
            expected,
            authority,
            position: 0,
        }
    }

    fn finish(&self) -> Result<(), EngineV2Error> {
        if self.position != self.expected.len() {
            return Err(EngineV2Error::SignatureLengthMismatch {
                authority: self.authority,
                expected: usize_as_u64(
                    self.expected.len(),
                    "signature verification expected length",
                )?,
                actual: usize_as_u64(self.position, "signature verification actual length")?,
            });
        }
        Ok(())
    }
}

impl CanonicalSignatureSink for SignatureVerifier<'_> {
    fn write_bytes(&mut self, bytes: &[u8]) -> Result<(), EngineV2Error> {
        let end = self
            .position
            .checked_add(bytes.len())
            .ok_or(EngineV2Error::IdentityOverflow(
                "signature verifier position",
            ))?;
        if end > self.expected.len() {
            return Err(EngineV2Error::SignatureLengthMismatch {
                authority: self.authority,
                expected: usize_as_u64(
                    self.expected.len(),
                    "signature verification expected length",
                )?,
                actual: usize_as_u64(end, "signature verification actual length")?,
            });
        }
        if let Some(relative) = self.expected[self.position..end]
            .iter()
            .zip(bytes)
            .position(|(expected, actual)| expected != actual)
        {
            let offset = self
                .position
                .checked_add(relative)
                .ok_or(EngineV2Error::IdentityOverflow("signature mismatch offset"))?;
            return Err(EngineV2Error::SignatureMismatch {
                authority: self.authority,
                offset: usize_as_u64(offset, "signature mismatch offset")?,
            });
        }
        self.position = end;
        Ok(())
    }
}

fn usize_as_u64(value: usize, authority: &'static str) -> Result<u64, EngineV2Error> {
    u64::try_from(value).map_err(|_| EngineV2Error::IdentityOverflow(authority))
}

#[cfg(test)]
#[path = "../tests/foundation/limits.rs"]
mod tests;
