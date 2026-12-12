use super::super::{EngineV2Error, TransitionDelta};
use super::tape::TransactionTape;

/// Executor-owned reusable storage for compact forward and inverse programs.
///
/// It contains no scheduler authority. A failed compilation leaves the last
/// complete tape intact, and callers retain the canonical `TransitionDelta` as
/// the public/custom fallback and differential oracle.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct KernelExecutor {
    tape: TransactionTape,
}

impl KernelExecutor {
    pub(in crate::engine_v2::scheduler) fn compile_shadow_tape(
        &mut self,
        delta: &TransitionDelta,
    ) -> Result<&TransactionTape, EngineV2Error> {
        self.tape.compile(delta)?;
        #[cfg(test)]
        crate::engine_v2::foundation::performance_instrumentation::record_ccee_telemetry(
            |telemetry| {
                telemetry.tapes_compiled = telemetry
                    .tapes_compiled
                    .checked_add(1)
                    .expect("transaction-tape compilation telemetry overflowed");
                telemetry.tape_opcodes = telemetry
                    .tape_opcodes
                    .checked_add(
                        u64::try_from(self.tape.forward_len())
                            .expect("transaction-tape opcode count exceeds u64"),
                    )
                    .expect("transaction-tape opcode telemetry overflowed");
                if self.tape.spilled() {
                    telemetry.tape_spills = telemetry
                        .tape_spills
                        .checked_add(1)
                        .expect("transaction-tape spill telemetry overflowed");
                }
            },
        );
        Ok(&self.tape)
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler) fn compiled_tape(&self) -> &TransactionTape {
        &self.tape
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler) fn corrupt_first_reference_for_test(&mut self) {
        self.tape.corrupt_first_reference_for_test();
    }

    #[cfg(test)]
    pub(in crate::engine_v2::scheduler) fn corrupt_first_inverse_for_test(&mut self) {
        self.tape.corrupt_first_inverse_for_test();
    }
}
