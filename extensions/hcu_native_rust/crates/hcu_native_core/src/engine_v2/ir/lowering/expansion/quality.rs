use super::{DqcSourceSegment, EngineV2Error, SourceCatalog, TemplateId};

pub(crate) fn quality_continuation_start(
    tasks: &[TemplateId],
    protected_segment: &DqcSourceSegment,
    sources: &SourceCatalog,
) -> Result<usize, EngineV2Error> {
    let mut start = protected_segment
        .end
        .checked_add(1)
        .ok_or(EngineV2Error::IdentityOverflow(
            "quality continuation start",
        ))?;
    while let Some(template) = tasks.get(start) {
        let source = sources.tasks.get(template).ok_or_else(|| {
            EngineV2Error::ModelValidation(format!("missing source task {}", template.0))
        })?;
        if !matches!(
            source.stage.as_str(),
            "TRANSFORM" | "SEND_DQC" | "DQC_CTRL_STAGE" | "DQC" | "DQC_CTRL_READOUT" | "RECV_DQC"
        ) && !source.stage.starts_with("QEC_")
        {
            break;
        }
        start = start.checked_add(1).ok_or(EngineV2Error::IdentityOverflow(
            "quality continuation start",
        ))?;
    }
    Ok(start)
}
