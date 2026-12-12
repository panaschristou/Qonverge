//! Cursor materialization authority.
//!
//! Child modules derive exact decision, execution, cutting, and progress edits. They do not own
//! scheduler commits: callers apply the resulting materialization transaction, so allocation or
//! validation failure can restore the unchanged cursor endpoint.

mod cutting;
mod decision;
mod execution;
mod family;
mod fork;
mod progress;
mod window;

#[cfg(test)]
pub(in crate::engine_v2) use execution::set_legacy_operation_projection_control_for_test;

use super::{
    constant_structural_coordinate, BTreeMap, BranchChoice, CanonicalSignatureSink,
    CompactFamilyCursor, ConstructionContext, ControlCoordinate, CursorFrame, CursorState,
    DecisionIdentity, EngineV2Error, ExecutionPath, ExecutionScope, InstanceId,
    InstanceIdAllocator, InstanceRange, InstanceStatus, JobId, LogicalOpId, LoopBound,
    MaterializationAction, MaterializationBlock, MaterializationLimits, MaterializationMode,
    NodeTemplate, OperationTemplate, Program, ResourceBindingFormula, ResourceClass, ResourceId,
    RuntimeInstance, SelectorFormula, SpawnFamilyPlan, SpawnFrameState, SpawnSpec,
    StructuralCoordinateFormula, StructuralDomain, StructuralFallbackReason, StructuralFamilyKey,
    StructuralLeafFormula, StructuralPathFormula, StructuralProgramAuthority, TemplateId,
    WorkAmount,
};

impl CursorState {
    pub fn at_root(root: TemplateId) -> Self {
        Self::with_path_prefix(root, ExecutionPath::new(root, Vec::new()), None)
    }

    pub fn in_scope(root: TemplateId, scope: ExecutionScope) -> Self {
        let coordinates = scope
            .coordinates()
            .iter()
            .map(|coordinate| ControlCoordinate::Spawn {
                template: coordinate.spawn,
                generation: coordinate.generation,
            })
            .collect();
        let rejection =
            (!scope.coordinates().is_empty()).then_some(StructuralFallbackReason::NestedCursorRoot);
        Self::with_path_prefix(root, ExecutionPath::new(root, coordinates), rejection)
    }

    pub(crate) fn append_signature(&self, bytes: &mut Vec<u8>) {
        self.encode_signature(bytes)
            .expect("Vec-backed cursor signatures are infallible");
    }

    pub(crate) fn encode_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_bytes(b"CUR7")?;
        sink.write_u32(self.root.0)?;
        self.scope.encode_signature(sink)?;
        self.path_prefix.encode_canonical_bytes(sink)?;
        match self.compact_prefix_rejection {
            None => sink.write_u8(0)?,
            Some(reason) => {
                sink.write_u8(1)?;
                reason.encode_signature(sink)?;
            }
        }
        sink.write_u8(u8::from(self.completed))?;
        sink.write_len(self.frames.len(), "cursor frame count")?;
        for frame in &self.frames {
            frame.encode_signature(sink)?;
        }
        Ok(())
    }
}

pub(super) fn unique_child_with_instance(
    children: &[CursorState],
    instance: InstanceId,
    owner: &'static str,
) -> Result<Option<usize>, EngineV2Error> {
    let mut matches = children
        .iter()
        .enumerate()
        .filter(|(_, child)| child.contains_active_instance(instance));
    let first = matches.next().map(|(index, _)| index);
    if matches.next().is_some() {
        return Err(EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: format!(
                "instance {} belongs to multiple {owner} child cursors",
                instance.0
            ),
        });
    }
    Ok(first)
}
