use super::super::{CanonicalSignatureSink, DurationTick, EngineV2Error};
use super::FaultAction;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum RetryScope {
    CurrentOperation,
    FullSegment,
    FullJob,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum RetryLockPolicy {
    Preserve,
    Release,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct RetryPolicy {
    scope: RetryScope,
    max_attempts: u32,
    delay: DurationTick,
    lock_policy: RetryLockPolicy,
}

impl RetryPolicy {
    pub fn new(
        scope: RetryScope,
        max_attempts: u32,
        delay: DurationTick,
        lock_policy: RetryLockPolicy,
    ) -> Result<Self, EngineV2Error> {
        let policy = Self {
            scope,
            max_attempts,
            delay,
            lock_policy,
        };
        policy.validate()?;
        Ok(policy)
    }

    pub const fn scope(&self) -> RetryScope {
        self.scope
    }

    pub const fn max_attempts(&self) -> u32 {
        self.max_attempts
    }

    pub const fn delay(&self) -> DurationTick {
        self.delay
    }

    pub const fn lock_policy(&self) -> RetryLockPolicy {
        self.lock_policy
    }

    pub fn permits_retry_after(&self, attempt: u32) -> bool {
        attempt
            .checked_add(1)
            .is_some_and(|next| next < self.max_attempts)
    }

    pub fn next_attempt(&self, attempt: u32) -> Result<Option<u32>, EngineV2Error> {
        let next = attempt
            .checked_add(1)
            .ok_or(EngineV2Error::IdentityOverflow("retry attempt"))?;
        Ok((next < self.max_attempts).then_some(next))
    }

    pub fn fault_action(&self) -> FaultAction {
        FaultAction::Retry {
            scope: self.scope,
            delay: self.delay,
        }
    }

    pub fn validate(&self) -> Result<(), EngineV2Error> {
        if self.max_attempts == 0 {
            return Err(EngineV2Error::ModelValidation(
                "retry policy must permit at least one attempt".to_string(),
            ));
        }
        Ok(())
    }

    pub(crate) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_bytes(b"QRP1")?;
        sink.write_u8(match self.scope {
            RetryScope::CurrentOperation => 0,
            RetryScope::FullSegment => 1,
            RetryScope::FullJob => 2,
        })?;
        sink.write_u32(self.max_attempts)?;
        sink.write_i128(self.delay.raw())?;
        sink.write_u8(match self.lock_policy {
            RetryLockPolicy::Preserve => 0,
            RetryLockPolicy::Release => 1,
        })
    }
}
