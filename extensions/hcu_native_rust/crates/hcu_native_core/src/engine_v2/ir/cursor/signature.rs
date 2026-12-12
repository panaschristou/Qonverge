use super::{
    CanonicalSignatureSink, CursorFrame, EngineV2Error, SpawnFrameState, TemplateId,
};

impl CursorFrame {
    pub(super) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        match self {
            Self::Node { template } => {
                sink.write_u8(0)?;
                encode_template(sink, *template)?;
            }
            Self::Leaf { template, instance } => {
                sink.write_u8(1)?;
                encode_template(sink, *template)?;
                sink.write_u64(instance.0)?;
            }
            Self::Sequence {
                template,
                children,
                index,
            } => {
                sink.write_u8(2)?;
                encode_template(sink, *template)?;
                encode_templates(sink, children)?;
                sink.write_len(*index, "cursor sequence index")?;
            }
            Self::Fork {
                template,
                join,
                child_templates,
                initialized,
                children,
            } => {
                sink.write_u8(3)?;
                encode_template(sink, *template)?;
                encode_template(sink, *join)?;
                encode_templates(sink, child_templates)?;
                sink.write_u8(u8::from(*initialized))?;
                sink.write_len(children.len(), "cursor fork-child count")?;
                for child in children {
                    child.encode_signature(sink)?;
                }
            }
            Self::Join {
                template,
                completed,
                expected,
            } => {
                sink.write_u8(4)?;
                encode_template(sink, *template)?;
                sink.write_u32(*completed)?;
                sink.write_u32(*expected)?;
            }
            Self::Loop {
                template,
                body,
                iteration,
                iterations,
            } => {
                sink.write_u8(5)?;
                encode_template(sink, *template)?;
                encode_template(sink, *body)?;
                sink.write_u64(*iteration)?;
                encode_option_u64(sink, *iterations)?;
            }
            Self::Conditional {
                template,
                branches,
                choice,
                binding_hints,
            } => {
                sink.write_u8(6)?;
                encode_template(sink, *template)?;
                encode_templates(sink, branches)?;
                encode_option_u32(sink, *choice)?;
                sink.write_len(binding_hints.len(), "cursor binding-hint count")?;
                for (template, resource) in binding_hints {
                    encode_template(sink, *template)?;
                    sink.write_u32(resource.0)?;
                }
            }
            Self::Retry {
                template,
                body,
                attempt,
                max_attempts,
            } => {
                sink.write_u8(7)?;
                encode_template(sink, *template)?;
                encode_template(sink, *body)?;
                sink.write_u32(*attempt)?;
                sink.write_u32(*max_attempts)?;
            }
            Self::Spawn { template, state } => {
                sink.write_u8(8)?;
                encode_template(sink, *template)?;
                state.encode_signature(sink)?;
            }
            Self::Barrier { template } => {
                sink.write_u8(9)?;
                encode_template(sink, *template)?;
            }
            Self::Window {
                template,
                body,
                count,
                next_generation,
                max_in_flight,
                children,
            } => {
                sink.write_u8(10)?;
                encode_template(sink, *template)?;
                encode_template(sink, *body)?;
                sink.write_u64(*count)?;
                sink.write_u64(*next_generation)?;
                sink.write_u32(*max_in_flight)?;
                sink.write_len(children.len(), "cursor window-child count")?;
                for child in children {
                    child.encode_signature(sink)?;
                }
            }
        }
        Ok(())
    }
}

impl SpawnFrameState {
    fn encode_signature(&self, sink: &mut dyn CanonicalSignatureSink) -> Result<(), EngineV2Error> {
        match self {
            Self::Structural { generation } => {
                sink.write_u8(0)?;
                sink.write_u64(*generation)?;
            }
            Self::CuttingFragments {
                child,
                count,
                next_generation,
                max_in_flight,
                children,
            } => {
                sink.write_u8(1)?;
                encode_template(sink, *child)?;
                sink.write_u64(*count)?;
                sink.write_u64(*next_generation)?;
                sink.write_u32(*max_in_flight)?;
                sink.write_len(children.len(), "cursor cutting-child count")?;
                for child in children {
                    child.encode_signature(sink)?;
                }
            }
            Self::CompactFamily {
                child,
                count,
                max_in_flight,
                authority,
            } => {
                sink.write_u8(2)?;
                encode_template(sink, *child)?;
                sink.write_u64(*count)?;
                sink.write_u32(*max_in_flight)?;
                match authority {
                    Some(authority) => {
                        sink.write_u8(1)?;
                        authority.key.encode_signature(sink)?;
                        sink.write_u64(authority.instances.first().0)?;
                        sink.write_u64(authority.instances.len())?;
                    }
                    None => sink.write_u8(0)?,
                }
            }
        }
        Ok(())
    }
}

fn encode_template(
    sink: &mut dyn CanonicalSignatureSink,
    template: TemplateId,
) -> Result<(), EngineV2Error> {
    sink.write_u32(template.0)
}

fn encode_templates(
    sink: &mut dyn CanonicalSignatureSink,
    templates: &[TemplateId],
) -> Result<(), EngineV2Error> {
    sink.write_len(templates.len(), "cursor template count")?;
    for template in templates {
        encode_template(sink, *template)?;
    }
    Ok(())
}

fn encode_option_u64(
    sink: &mut dyn CanonicalSignatureSink,
    value: Option<u64>,
) -> Result<(), EngineV2Error> {
    match value {
        Some(value) => {
            sink.write_u8(1)?;
            sink.write_u64(value)?;
        }
        None => sink.write_u8(0)?,
    }
    Ok(())
}

fn encode_option_u32(
    sink: &mut dyn CanonicalSignatureSink,
    value: Option<u32>,
) -> Result<(), EngineV2Error> {
    match value {
        Some(value) => {
            sink.write_u8(1)?;
            sink.write_u32(value)?;
        }
        None => sink.write_u8(0)?,
    }
    Ok(())
}
