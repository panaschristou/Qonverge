#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum StageKind {
    Unknown,
    Pre,
    Mid,
    Transform,
    Post,
    SendQa,
    QaCtrlProgram,
    Qa,
    QaCtrlReadout,
    RecvQa,
    SendDqc,
    DqcCtrlStage,
    Dqc,
    DqcCtrlReadout,
    RecvDqc,
    QecReadout,
    QecSyndromeTx,
    QecDecode,
    QecFeedbackTx,
    QecCtrlApply,
    CompilationAnalyze,
    CompilationRoute,
    CompilationIrTx,
    CutSelect,
    CutMetadataTx,
    CutPrepare,
    CutResultTx,
    CutReconstruct,
    QemCalibrate,
    QemCalibTx,
    QemApply,
}

impl StageKind {
    pub(crate) fn from_name(name: &str) -> Self {
        match name {
            "PRE" => Self::Pre,
            "MID" => Self::Mid,
            "TRANSFORM" => Self::Transform,
            "POST" => Self::Post,
            "SEND_QA" => Self::SendQa,
            "QA_CTRL_PROGRAM" => Self::QaCtrlProgram,
            "QA" => Self::Qa,
            "QA_CTRL_READOUT" => Self::QaCtrlReadout,
            "RECV_QA" => Self::RecvQa,
            "SEND_DQC" => Self::SendDqc,
            "DQC_CTRL_STAGE" => Self::DqcCtrlStage,
            "DQC" => Self::Dqc,
            "DQC_CTRL_READOUT" => Self::DqcCtrlReadout,
            "RECV_DQC" => Self::RecvDqc,
            "QEC_READOUT" => Self::QecReadout,
            "QEC_SYNDROME_TX" => Self::QecSyndromeTx,
            "QEC_DECODE" => Self::QecDecode,
            "QEC_FEEDBACK_TX" => Self::QecFeedbackTx,
            "QEC_CTRL_APPLY" => Self::QecCtrlApply,
            "COMPILATION_ANALYZE" => Self::CompilationAnalyze,
            "COMPILATION_ROUTE" => Self::CompilationRoute,
            "COMPILATION_IR_TX" => Self::CompilationIrTx,
            "CUT_SELECT" => Self::CutSelect,
            "CUT_METADATA_TX" => Self::CutMetadataTx,
            "CUT_PREPARE" => Self::CutPrepare,
            "CUT_RESULT_TX" => Self::CutResultTx,
            "CUT_RECONSTRUCT" => Self::CutReconstruct,
            "QEM_CALIBRATE" => Self::QemCalibrate,
            "QEM_CALIB_TX" => Self::QemCalibTx,
            "QEM_APPLY" => Self::QemApply,
            _ => Self::Unknown,
        }
    }

    pub(crate) fn id(self) -> i32 {
        match self {
            Self::Unknown => 0,
            Self::Pre => 1,
            Self::Mid => 2,
            Self::Transform => 3,
            Self::Post => 4,
            Self::SendQa => 5,
            Self::QaCtrlProgram => 6,
            Self::Qa => 7,
            Self::QaCtrlReadout => 8,
            Self::RecvQa => 9,
            Self::SendDqc => 10,
            Self::DqcCtrlStage => 11,
            Self::Dqc => 12,
            Self::DqcCtrlReadout => 13,
            Self::RecvDqc => 14,
            Self::QecReadout => 15,
            Self::QecSyndromeTx => 16,
            Self::QecDecode => 17,
            Self::QecFeedbackTx => 18,
            Self::QecCtrlApply => 19,
            Self::CompilationAnalyze => 20,
            Self::CompilationRoute => 21,
            Self::CompilationIrTx => 22,
            Self::CutSelect => 23,
            Self::CutMetadataTx => 24,
            Self::CutPrepare => 25,
            Self::CutResultTx => 26,
            Self::CutReconstruct => 27,
            Self::QemCalibrate => 28,
            Self::QemCalibTx => 29,
            Self::QemApply => 30,
        }
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum BaseKind {
    Unknown,
    QaCtrl,
    DqcCtrl,
    Cpu,
    Gpu,
    Qa,
    Dqc,
    QecDedicated,
}

impl BaseKind {
    pub(crate) fn from_name(name: &str) -> Self {
        match name {
            "QA_CTRL" => Self::QaCtrl,
            "DQC_CTRL" => Self::DqcCtrl,
            "CPU" => Self::Cpu,
            "GPU" => Self::Gpu,
            "QA" => Self::Qa,
            "DQC" => Self::Dqc,
            "QEC_DEDICATED" => Self::QecDedicated,
            _ => Self::Unknown,
        }
    }

    pub(crate) fn id(self) -> i32 {
        match self {
            Self::Unknown => 0,
            Self::QaCtrl => 1,
            Self::DqcCtrl => 2,
            Self::Cpu => 3,
            Self::Gpu => 4,
            Self::Qa => 5,
            Self::Dqc => 6,
            Self::QecDedicated => 7,
        }
    }
}
