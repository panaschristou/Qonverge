use crate::engine_v2::accounting::{AccountingLedger, BufferedTraceSink, SummaryStateView};

use super::SchedulerState;

impl SummaryStateView for SchedulerState {
    fn summary_accounting(&self) -> &AccountingLedger {
        &self.accounting
    }

    fn summary_trace(&self) -> &BufferedTraceSink {
        &self.trace
    }
}
