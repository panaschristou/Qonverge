use crate::engine_v2::accounting::CompletedRecordAccounting;

use super::{
    off, Arc, BufferedTraceSink, EngineV2Error, ReceiptSpans, ReceiptTraceSpan, TraceCoverage,
    TraceKey, TraceMode, TracePlan, TraceRecord,
};

impl TraceKey {
    pub(super) fn from_completed_record(record: &TraceRecord) -> Self {
        let mut spans = ReceiptSpans::new();
        spans.push(ReceiptTraceSpan::Record(Arc::new(record.clone())));
        Self {
            spans,
            ..Self::default()
        }
    }
}

impl BufferedTraceSink {
    pub(in crate::engine_v2) fn plan_completed_record(
        &self,
        completed: &CompletedRecordAccounting,
        applying: bool,
    ) -> Result<TracePlan, EngineV2Error> {
        if !applying {
            let delta = completed.materialize_delta();
            return self.plan_known_valid_delta(&delta, false);
        }
        if self.config.mode == TraceMode::Off {
            return off::plan_completed_record(self, completed.record());
        }
        self.plan_apply_key(
            TraceKey::from_completed_record(completed.record()),
            TraceCoverage::Complete,
        )
    }
}
