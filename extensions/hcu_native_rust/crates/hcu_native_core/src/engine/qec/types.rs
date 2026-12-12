use crate::engine::signature::CalendarLabel;
use crate::engine::stages::StageKind;
#[allow(dead_code)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub(crate) struct QecSegmentKey {
    pub(crate) job_id: i64,
    pub(crate) task_id: usize,
    pub(crate) segment_id: usize,
}

#[allow(dead_code)]
impl QecSegmentKey {
    pub(crate) fn new(job_id: i64, task_id: usize, segment_id: usize) -> Self {
        Self {
            job_id,
            task_id,
            segment_id,
        }
    }

    pub(crate) fn task_key(self) -> (i64, usize) {
        (self.job_id, self.task_id)
    }

    pub(crate) fn stable_string(self) -> String {
        format!("{}:{}:{}", self.job_id, self.task_id, self.segment_id)
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        let mut parts = value.split(':');
        let job_id = parts.next()?.parse::<i64>().ok()?;
        let task_id = parts.next()?.parse::<usize>().ok()?;
        let segment_id = parts.next()?.parse::<usize>().ok()?;
        if parts.next().is_some() {
            return None;
        }
        Some(Self::new(job_id, task_id, segment_id))
    }
}

#[allow(dead_code)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) enum QecCase {
    Shared,
    Split,
    Backpressure,
}

#[allow(dead_code)]
impl QecCase {
    pub(crate) fn from_str(value: &str) -> Option<Self> {
        match value {
            "shared" => Some(Self::Shared),
            "split" => Some(Self::Split),
            "backpressure" => Some(Self::Backpressure),
            _ => None,
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Shared => "shared",
            Self::Split => "split",
            Self::Backpressure => "backpressure",
        }
    }

    pub(crate) fn infer(resources: &QecResourceBinding, backlog_limit: i64, rounds: u64) -> Self {
        let backlog_limit = backlog_limit.max(0) as u64;
        if backlog_limit > 0 && backlog_limit < rounds {
            Self::Backpressure
        } else if resources.uses_split_resources() {
            Self::Split
        } else {
            Self::Shared
        }
    }
}

#[allow(dead_code)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) enum QecIntervalScope {
    Pub,
    Shot,
    PubGroup,
    Stage,
}

#[allow(dead_code)]
impl QecIntervalScope {
    pub(crate) fn from_str(value: &str) -> Option<Self> {
        match value {
            "pub" | "circuit" => Some(Self::Pub),
            "shot" => Some(Self::Shot),
            "pub_group" | "batch" => Some(Self::PubGroup),
            "stage" => Some(Self::Stage),
            _ => None,
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Pub => "pub",
            Self::Shot => "shot",
            Self::PubGroup => "pub_group",
            Self::Stage => "stage",
        }
    }
}

impl Default for QecIntervalScope {
    fn default() -> Self {
        Self::Stage
    }
}

#[allow(dead_code)]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub(crate) enum QecOpKind {
    DqcRound,
    Readout,
    SyndromeTx,
    Decode,
    FeedbackTx,
    CtrlApply,
}

#[allow(dead_code)]
impl QecOpKind {
    pub(crate) fn from_stage_name(stage: &str) -> Option<Self> {
        match stage {
            "DQC" => Some(Self::DqcRound),
            "QEC_READOUT" => Some(Self::Readout),
            "QEC_SYNDROME_TX" => Some(Self::SyndromeTx),
            "QEC_DECODE" => Some(Self::Decode),
            "QEC_FEEDBACK_TX" => Some(Self::FeedbackTx),
            "QEC_CTRL_APPLY" => Some(Self::CtrlApply),
            _ => None,
        }
    }

    pub(crate) fn stage_name(self) -> &'static str {
        match self {
            Self::DqcRound => "DQC",
            Self::Readout => "QEC_READOUT",
            Self::SyndromeTx => "QEC_SYNDROME_TX",
            Self::Decode => "QEC_DECODE",
            Self::FeedbackTx => "QEC_FEEDBACK_TX",
            Self::CtrlApply => "QEC_CTRL_APPLY",
        }
    }

    pub(crate) fn stage_kind(self) -> StageKind {
        match self {
            Self::DqcRound => StageKind::Dqc,
            Self::Readout => StageKind::QecReadout,
            Self::SyndromeTx => StageKind::QecSyndromeTx,
            Self::Decode => StageKind::QecDecode,
            Self::FeedbackTx => StageKind::QecFeedbackTx,
            Self::CtrlApply => StageKind::QecCtrlApply,
        }
    }

    pub(crate) fn calendar_label(self) -> CalendarLabel {
        match self {
            Self::DqcRound => CalendarLabel::QecDqcRound,
            Self::Readout => CalendarLabel::QecReadout,
            Self::SyndromeTx => CalendarLabel::QecSyndromeTx,
            Self::Decode => CalendarLabel::QecDecode,
            Self::FeedbackTx => CalendarLabel::QecFeedbackTx,
            Self::CtrlApply => CalendarLabel::QecApply,
        }
    }

    pub(crate) fn next_qec_op(self) -> Option<Self> {
        match self {
            Self::Readout => Some(Self::SyndromeTx),
            Self::SyndromeTx => Some(Self::Decode),
            Self::Decode => Some(Self::FeedbackTx),
            Self::FeedbackTx => Some(Self::CtrlApply),
            Self::CtrlApply | Self::DqcRound => None,
        }
    }
}

#[allow(dead_code)]
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) struct QecResourceBinding {
    pub(crate) dqc: String,
    pub(crate) ctrl: String,
    pub(crate) decode: String,
    pub(crate) syndrome_link: String,
    pub(crate) feedback_link: String,
}

#[allow(dead_code)]
impl QecResourceBinding {
    pub(crate) fn resource_for(&self, op: QecOpKind) -> &str {
        match op {
            QecOpKind::DqcRound => &self.dqc,
            QecOpKind::Readout | QecOpKind::CtrlApply => &self.ctrl,
            QecOpKind::SyndromeTx => &self.syndrome_link,
            QecOpKind::Decode => &self.decode,
            QecOpKind::FeedbackTx => &self.feedback_link,
        }
    }

    pub(crate) fn uses_split_resources(&self) -> bool {
        self.decode != self.ctrl
            || self.syndrome_link != self.ctrl
            || self.feedback_link != self.ctrl
    }
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct QecProtectedSegment {
    pub(crate) key: QecSegmentKey,
    pub(crate) qec_case: QecCase,
    pub(crate) interval_scope: QecIntervalScope,
    pub(crate) protected_interval_s: f64,
    pub(crate) rounds: u64,
    pub(crate) round_exec_s: f64,
    pub(crate) resources: QecResourceBinding,
    pub(crate) timing: QecTimingProfile,
    pub(crate) syndrome_bytes: i64,
    pub(crate) feedback_bytes: i64,
    pub(crate) backlog_limit: i64,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct CanonicalQecSegmentPlan {
    pub(crate) protected_s: f64,
    pub(crate) rounds: u64,
    pub(crate) round_s: f64,
    pub(crate) pipeline_idx: usize,
    pub(crate) dqc_device: String,
    pub(crate) dqc_qubits: i64,
    pub(crate) resources: QecResourceBinding,
    pub(crate) segment: QecProtectedSegment,
}

#[allow(dead_code)]
impl QecProtectedSegment {
    pub(crate) fn start_key(self_or_ref: &Self) -> String {
        self_or_ref.key.stable_string()
    }

    pub(crate) fn final_apply_key(self_or_ref: &Self) -> String {
        self_or_ref.key.stable_string()
    }
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(crate) struct QecMicroOpTemplate {
    pub(crate) op: QecOpKind,
    pub(crate) resource: String,
    pub(crate) first_duration_s: f64,
    pub(crate) steady_duration_s: f64,
    pub(crate) round_offset: u64,
    pub(crate) depends_on_previous_op: bool,
}

#[allow(dead_code)]
impl QecMicroOpTemplate {
    pub(crate) fn for_segment(segment: &QecProtectedSegment) -> Vec<Self> {
        let timing = &segment.timing;
        [
            (
                QecOpKind::DqcRound,
                segment.round_exec_s,
                segment.round_exec_s,
            ),
            (QecOpKind::Readout, timing.readout_s, timing.readout_s),
            (
                QecOpKind::SyndromeTx,
                timing.syndrome_tx_s,
                timing.syndrome_tx_s,
            ),
            (
                QecOpKind::Decode,
                timing.decode_first_s,
                timing.decode_steady_s,
            ),
            (
                QecOpKind::FeedbackTx,
                timing.feedback_tx_s,
                timing.feedback_tx_s,
            ),
            (QecOpKind::CtrlApply, timing.apply_s, timing.apply_s),
        ]
        .into_iter()
        .map(|(op, first_duration_s, steady_duration_s)| Self {
            op,
            resource: segment.resources.resource_for(op).to_string(),
            first_duration_s: first_duration_s.max(0.0),
            steady_duration_s: steady_duration_s.max(0.0),
            round_offset: 0,
            depends_on_previous_op: true,
        })
        .collect()
    }

    pub(crate) fn duration_for_round(&self, round_idx: u64) -> f64 {
        if round_idx == 0 {
            self.first_duration_s
        } else {
            self.steady_duration_s
        }
        .max(0.0)
    }
}

#[cfg(test)]
mod canonical_ir_tests {
    use super::*;

    fn timing() -> QecTimingProfile {
        QecTimingProfile {
            syndrome_tx_s: 0.2,
            feedback_tx_s: 0.3,
            readout_s: 0.4,
            apply_s: 0.5,
            decode_first_s: 0.6,
            decode_steady_s: 0.7,
        }
    }

    fn segment() -> QecProtectedSegment {
        QecProtectedSegment {
            key: QecSegmentKey::new(7, 8, 0),
            qec_case: QecCase::Split,
            interval_scope: QecIntervalScope::Stage,
            protected_interval_s: 3.0,
            rounds: 3,
            round_exec_s: 1.0,
            resources: QecResourceBinding {
                dqc: "dqc0".to_string(),
                ctrl: "ctrl0".to_string(),
                decode: "gpu0".to_string(),
                syndrome_link: "syn0".to_string(),
                feedback_link: "fb0".to_string(),
            },
            timing: timing(),
            syndrome_bytes: 128,
            feedback_bytes: 64,
            backlog_limit: 4,
        }
    }

    #[test]
    fn protected_segment_uses_stable_boundary_keys() {
        let segment = segment();

        assert_eq!(QecProtectedSegment::start_key(&segment), "7:8:0");
        assert_eq!(QecProtectedSegment::final_apply_key(&segment), "7:8:0");
        assert_eq!(segment.key.task_key(), (7, 8));
    }

    #[test]
    fn segment_key_parser_requires_canonical_three_part_key() {
        assert_eq!(
            QecSegmentKey::parse("7:8:9"),
            Some(QecSegmentKey::new(7, 8, 9))
        );
        assert_eq!(QecSegmentKey::parse("7:8"), None);
        assert_eq!(QecSegmentKey::parse("7:8:9:10"), None);
        assert_eq!(QecSegmentKey::parse("bad:8:9"), None);
    }

    #[test]
    fn micro_op_templates_bind_resources_by_semantic_operation() {
        let segment = segment();
        let templates = QecMicroOpTemplate::for_segment(&segment);

        assert_eq!(templates.len(), 6);
        assert_eq!(templates[0].op, QecOpKind::DqcRound);
        assert_eq!(templates[0].resource, "dqc0");
        assert_eq!(templates[1].op, QecOpKind::Readout);
        assert_eq!(templates[1].resource, "ctrl0");
        assert_eq!(templates[2].op, QecOpKind::SyndromeTx);
        assert_eq!(templates[2].resource, "syn0");
        assert_eq!(templates[3].op, QecOpKind::Decode);
        assert_eq!(templates[3].resource, "gpu0");
        assert!((templates[3].duration_for_round(0) - segment.timing.decode_first_s).abs() < 1e-12);
        assert!(
            (templates[3].duration_for_round(1) - segment.timing.decode_steady_s).abs() < 1e-12
        );
        assert_eq!(templates[4].op, QecOpKind::FeedbackTx);
        assert_eq!(templates[4].resource, "fb0");
        assert_eq!(templates[5].op, QecOpKind::CtrlApply);
        assert_eq!(templates[5].resource, "ctrl0");
    }

    #[test]
    fn canonical_qec_op_transition_order_is_single_source_of_truth() {
        assert_eq!(QecOpKind::DqcRound.next_qec_op(), None);
        assert_eq!(
            QecOpKind::Readout.next_qec_op(),
            Some(QecOpKind::SyndromeTx)
        );
        assert_eq!(QecOpKind::SyndromeTx.next_qec_op(), Some(QecOpKind::Decode));
        assert_eq!(QecOpKind::Decode.next_qec_op(), Some(QecOpKind::FeedbackTx));
        assert_eq!(
            QecOpKind::FeedbackTx.next_qec_op(),
            Some(QecOpKind::CtrlApply)
        );
        assert_eq!(QecOpKind::CtrlApply.next_qec_op(), None);
    }

    #[test]
    fn qec_case_inference_prefers_backpressure_then_split_then_shared() {
        let mut resources = QecResourceBinding {
            dqc: "dqc0".to_string(),
            ctrl: "ctrl0".to_string(),
            decode: "ctrl0".to_string(),
            syndrome_link: "ctrl0".to_string(),
            feedback_link: "ctrl0".to_string(),
        };

        assert!(!resources.uses_split_resources());
        assert_eq!(QecCase::infer(&resources, 0, 10), QecCase::Shared);
        assert_eq!(QecCase::infer(&resources, 100, 10), QecCase::Shared);
        assert_eq!(QecCase::infer(&resources, 4, 10), QecCase::Backpressure);

        resources.decode = "gpu0".to_string();
        assert!(resources.uses_split_resources());
        assert_eq!(QecCase::infer(&resources, 100, 10), QecCase::Split);
        assert_eq!(QecCase::infer(&resources, 4, 10), QecCase::Backpressure);
    }

}

#[derive(Clone, Debug)]
pub(crate) struct QecTimingProfile {
    pub(crate) syndrome_tx_s: f64,
    pub(crate) feedback_tx_s: f64,
    pub(crate) readout_s: f64,
    pub(crate) apply_s: f64,
    pub(crate) decode_first_s: f64,
    pub(crate) decode_steady_s: f64,
}
