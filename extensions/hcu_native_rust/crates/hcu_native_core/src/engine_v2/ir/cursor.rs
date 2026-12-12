use std::{
    collections::BTreeMap,
    ops::{Deref, DerefMut},
    sync::Arc,
};

use crate::engine_v2::foundation::{
    limits::{CanonicalSignatureSink, ConstructionContext, MaterializationLimits},
    ControlCoordinate, DecisionIdentity, EngineV2Error, ExecutionPath, ExecutionScope, InstanceId,
    InstanceRange, JobId, LogicalOpId, ResourceId, SequenceRange, TemplateId,
};
use crate::engine_v2::ir::structural::{
    ResourceBindingFormula, SelectorFormula, StructuralCoordinateFormula, StructuralDomain,
    StructuralFallbackReason, StructuralFamilyDescriptor, StructuralFamilyKey,
    StructuralLeafFormula, StructuralPathFormula, StructuralProgramAuthority,
};
use crate::engine_v2::resource::{ResourceClass, WorkAmount};

use super::instance::RuntimeInstance;
use super::template::{LoopBound, NodeTemplate, OperationTemplate, Program, SpawnSpec};
#[cfg(test)]
use crate::engine_v2::foundation::performance_instrumentation::record_performance_footprint;
use crate::engine_v2::foundation::InstanceStatus;

mod materialize;

mod retry;
mod signature;
mod structural;

#[cfg(test)]
pub(in crate::engine_v2) use materialize::set_legacy_operation_projection_control_for_test;
use structural::constant_structural_coordinate;
pub(crate) use structural::{
    validate_structural_leaf_selectors, validate_structural_path_endpoint,
    validate_structural_path_endpoint_in_validated_program,
};

pub trait InstanceIdAllocator {
    fn allocate_instance(&mut self) -> Result<InstanceId, EngineV2Error>;
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum BranchChoice {
    Index(u32),
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum MaterializationBlock {
    ActiveInstance(InstanceId),
    BranchChoice(TemplateId),
    RuntimeLoop(TemplateId),
    Structural(TemplateId),
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct MaterializationAction {
    pub instances: Vec<RuntimeInstance>,
    pub(crate) chunks: Vec<MaterializationChunk>,
    pub(crate) exact_fallbacks: Vec<StructuralFallbackReason>,
    pub blocked: Option<MaterializationBlock>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum MaterializationChunk {
    Scalar(usize),
    SpawnFamily(Box<SpawnFamilyPlan>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct SpawnFamilyPlan {
    spawn: TemplateId,
    max_in_flight: u32,
    authority: StructuralProgramAuthority,
    leaf: StructuralLeafFormula,
    binding: ResourceBindingFormula,
    public_source: Option<TemplateId>,
}

impl SpawnFamilyPlan {
    pub(crate) const fn spawn(&self) -> TemplateId {
        self.spawn
    }

    pub(crate) const fn max_in_flight(&self) -> u32 {
        self.max_in_flight
    }

    pub(crate) const fn domain(&self) -> &StructuralDomain {
        self.leaf.path().domain()
    }

    pub(crate) const fn len(&self) -> u64 {
        self.domain().len()
    }

    pub(crate) const fn public_source(&self) -> Option<TemplateId> {
        self.public_source
    }

    pub(crate) fn bind(
        &self,
        program: &Program,
        instances: InstanceRange,
        scheduler_sequences: SequenceRange,
        public_sequences: Option<(TemplateId, SequenceRange)>,
        context: &ConstructionContext<'_>,
    ) -> Result<StructuralFamilyDescriptor, EngineV2Error> {
        if public_sequences.map(|(template, _)| template) != self.public_source {
            return Err(EngineV2Error::KernelInvariant {
                phase: "materialization",
                message: "compact family public sequence reservation disagrees with its recipe"
                    .to_string(),
            });
        }
        StructuralFamilyDescriptor::new(
            program,
            self.authority.clone(),
            self.leaf.clone(),
            self.binding.clone(),
            instances,
            scheduler_sequences,
            public_sequences,
            context,
        )
    }
}

impl MaterializationAction {
    fn push_scalar(&mut self, runtime: RuntimeInstance) {
        let index = self.instances.len();
        self.instances.push(runtime);
        self.chunks.push(MaterializationChunk::Scalar(index));
    }

    fn push_family(&mut self, plan: SpawnFamilyPlan) {
        self.chunks
            .push(MaterializationChunk::SpawnFamily(Box::new(plan)));
    }

    #[cfg(test)]
    pub(crate) fn append(&mut self, mut other: Self) -> Result<(), EngineV2Error> {
        let scalar_base = self.instances.len();
        for chunk in &mut other.chunks {
            if let MaterializationChunk::Scalar(index) = chunk {
                if *index >= other.instances.len() {
                    return Err(EngineV2Error::KernelInvariant {
                        phase: "materialization",
                        message: "ordered scalar chunk references no materialized instance"
                            .to_string(),
                    });
                }
                *index = index
                    .checked_add(scalar_base)
                    .ok_or(EngineV2Error::IdentityOverflow(
                        "materialization scalar chunk index",
                    ))?;
            }
        }
        self.instances.append(&mut other.instances);
        self.chunks.append(&mut other.chunks);
        self.exact_fallbacks.append(&mut other.exact_fallbacks);
        if other.blocked.is_some() {
            self.blocked = other.blocked;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MaterializationMode {
    Scalar,
    Compact,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::engine_v2) enum CursorFrame {
    Node {
        template: TemplateId,
    },
    Leaf {
        template: TemplateId,
        instance: InstanceId,
    },
    Sequence {
        template: TemplateId,
        children: Vec<TemplateId>,
        index: usize,
    },
    Fork {
        template: TemplateId,
        join: TemplateId,
        child_templates: Vec<TemplateId>,
        initialized: bool,
        children: Vec<CursorState>,
    },
    Join {
        template: TemplateId,
        completed: u32,
        expected: u32,
    },
    Loop {
        template: TemplateId,
        body: TemplateId,
        iteration: u64,
        iterations: Option<u64>,
    },
    Conditional {
        template: TemplateId,
        branches: Vec<TemplateId>,
        choice: Option<u32>,
        binding_hints: BTreeMap<TemplateId, ResourceId>,
    },
    Retry {
        template: TemplateId,
        body: TemplateId,
        attempt: u32,
        max_attempts: u32,
    },
    Spawn {
        template: TemplateId,
        state: SpawnFrameState,
    },
    Barrier {
        template: TemplateId,
    },
    Window {
        template: TemplateId,
        body: TemplateId,
        count: u64,
        next_generation: u64,
        max_in_flight: u32,
        children: Vec<CursorState>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::engine_v2) enum SpawnFrameState {
    Structural {
        generation: u64,
    },
    CuttingFragments {
        child: TemplateId,
        count: u64,
        next_generation: u64,
        max_in_flight: u32,
        children: Vec<CursorState>,
    },
    CompactFamily {
        child: TemplateId,
        count: u64,
        max_in_flight: u32,
        authority: Option<CompactFamilyCursor>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::engine_v2) struct CompactFamilyCursor {
    key: StructuralFamilyKey,
    instances: InstanceRange,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct CursorFrameStack(Arc<Vec<CursorFrame>>);

impl CursorFrameStack {
    fn make_mut(&mut self) -> &mut Vec<CursorFrame> {
        #[cfg(test)]
        if Arc::strong_count(&self.0) > 1 {
            let detached_frames = self.0.len();
            record_performance_footprint(|footprint| {
                footprint.cursor_frame_detaches += 1;
                footprint.cursor_frames_detached += detached_frames;
                match detached_frames {
                    0 => footprint.cursor_frame_detaches_len_0 += 1,
                    1 => footprint.cursor_frame_detaches_len_1 += 1,
                    2 => footprint.cursor_frame_detaches_len_2 += 1,
                    _ => footprint.cursor_frame_detaches_len_3_plus += 1,
                }
            });
        }
        Arc::make_mut(&mut self.0)
    }
}

impl From<Vec<CursorFrame>> for CursorFrameStack {
    fn from(frames: Vec<CursorFrame>) -> Self {
        Self(Arc::new(frames))
    }
}

impl Deref for CursorFrameStack {
    type Target = Vec<CursorFrame>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for CursorFrameStack {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.make_mut()
    }
}

impl<'a> IntoIterator for &'a CursorFrameStack {
    type Item = &'a CursorFrame;
    type IntoIter = std::slice::Iter<'a, CursorFrame>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl<'a> IntoIterator for &'a mut CursorFrameStack {
    type Item = &'a mut CursorFrame;
    type IntoIter = std::slice::IterMut<'a, CursorFrame>;

    fn into_iter(self) -> Self::IntoIter {
        self.make_mut().iter_mut()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CursorState {
    root: TemplateId,
    scope: ExecutionScope,
    path_prefix: ExecutionPath,
    compact_prefix_rejection: Option<StructuralFallbackReason>,
    frames: CursorFrameStack,
    completed: bool,
}

impl CursorState {
    /// Rebuilds a disposable cursor from canonical authority while retaining
    /// the destination's uniquely owned frame storage.
    ///
    /// Ordinary `Clone` deliberately remains a cheap persistent snapshot.
    /// This method is only for an executor-owned transaction buffer that will
    /// be mutated immediately and never acts as semantic authority itself.
    pub(in crate::engine_v2) fn reuse_unique_from(&mut self, source: &Self) {
        self.root = source.root;
        self.scope.clone_from(&source.scope);
        self.path_prefix.clone_from(&source.path_prefix);
        self.compact_prefix_rejection
            .clone_from(&source.compact_prefix_rejection);
        self.frames.reuse_unique_from(&source.frames);
        self.completed = source.completed;
    }

    fn clone_unique(&self) -> Self {
        let mut cloned = self.clone();
        cloned.make_unique_recursively();
        cloned
    }

    fn make_unique_recursively(&mut self) {
        for frame in self.frames.make_mut() {
            frame.make_unique_recursively();
        }
    }
}

impl CursorFrameStack {
    fn reuse_unique_from(&mut self, source: &Self) {
        let target = self.make_mut();
        let source = source.0.as_slice();
        let common = target.len().min(source.len());
        for index in 0..common {
            target[index].reuse_unique_from(&source[index]);
        }
        target.truncate(source.len());
        target.extend(source[common..].iter().map(CursorFrame::clone_unique));
    }
}

impl CursorFrame {
    fn clone_unique(&self) -> Self {
        let mut cloned = self.clone();
        cloned.make_unique_recursively();
        cloned
    }

    fn make_unique_recursively(&mut self) {
        match self {
            Self::Fork { children, .. } | Self::Window { children, .. } => {
                for child in children {
                    child.make_unique_recursively();
                }
            }
            Self::Spawn {
                state: SpawnFrameState::CuttingFragments { children, .. },
                ..
            } => {
                for child in children {
                    child.make_unique_recursively();
                }
            }
            _ => {}
        }
    }

    #[allow(clippy::too_many_lines)]
    fn reuse_unique_from(&mut self, source: &Self) {
        match (self, source) {
            (
                Self::Node { template },
                Self::Node {
                    template: source_template,
                },
            ) => *template = *source_template,
            (
                Self::Leaf { template, instance },
                Self::Leaf {
                    template: source_template,
                    instance: source_instance,
                },
            ) => {
                *template = *source_template;
                *instance = *source_instance;
            }
            (
                Self::Sequence {
                    template,
                    children,
                    index,
                },
                Self::Sequence {
                    template: source_template,
                    children: source_children,
                    index: source_index,
                },
            ) => {
                *template = *source_template;
                children.clone_from(source_children);
                *index = *source_index;
            }
            (
                Self::Fork {
                    template,
                    join,
                    child_templates,
                    initialized,
                    children,
                },
                Self::Fork {
                    template: source_template,
                    join: source_join,
                    child_templates: source_child_templates,
                    initialized: source_initialized,
                    children: source_children,
                },
            ) => {
                *template = *source_template;
                *join = *source_join;
                child_templates.clone_from(source_child_templates);
                *initialized = *source_initialized;
                reuse_cursor_children(children, source_children);
            }
            (
                Self::Join {
                    template,
                    completed,
                    expected,
                },
                Self::Join {
                    template: source_template,
                    completed: source_completed,
                    expected: source_expected,
                },
            ) => {
                *template = *source_template;
                *completed = *source_completed;
                *expected = *source_expected;
            }
            (
                Self::Loop {
                    template,
                    body,
                    iteration,
                    iterations,
                },
                Self::Loop {
                    template: source_template,
                    body: source_body,
                    iteration: source_iteration,
                    iterations: source_iterations,
                },
            ) => {
                *template = *source_template;
                *body = *source_body;
                *iteration = *source_iteration;
                *iterations = *source_iterations;
            }
            (
                Self::Conditional {
                    template,
                    branches,
                    choice,
                    binding_hints,
                },
                Self::Conditional {
                    template: source_template,
                    branches: source_branches,
                    choice: source_choice,
                    binding_hints: source_binding_hints,
                },
            ) => {
                *template = *source_template;
                branches.clone_from(source_branches);
                *choice = *source_choice;
                binding_hints.clone_from(source_binding_hints);
            }
            (
                Self::Retry {
                    template,
                    body,
                    attempt,
                    max_attempts,
                },
                Self::Retry {
                    template: source_template,
                    body: source_body,
                    attempt: source_attempt,
                    max_attempts: source_max_attempts,
                },
            ) => {
                *template = *source_template;
                *body = *source_body;
                *attempt = *source_attempt;
                *max_attempts = *source_max_attempts;
            }
            (
                Self::Spawn { template, state },
                Self::Spawn {
                    template: source_template,
                    state: source_state,
                },
            ) => {
                *template = *source_template;
                state.reuse_unique_from(source_state);
            }
            (
                Self::Barrier { template },
                Self::Barrier {
                    template: source_template,
                },
            ) => *template = *source_template,
            (
                Self::Window {
                    template,
                    body,
                    count,
                    next_generation,
                    max_in_flight,
                    children,
                },
                Self::Window {
                    template: source_template,
                    body: source_body,
                    count: source_count,
                    next_generation: source_next_generation,
                    max_in_flight: source_max_in_flight,
                    children: source_children,
                },
            ) => {
                *template = *source_template;
                *body = *source_body;
                *count = *source_count;
                *next_generation = *source_next_generation;
                *max_in_flight = *source_max_in_flight;
                reuse_cursor_children(children, source_children);
            }
            (target, source) => *target = source.clone_unique(),
        }
    }
}

impl SpawnFrameState {
    fn reuse_unique_from(&mut self, source: &Self) {
        match (self, source) {
            (
                Self::Structural { generation },
                Self::Structural {
                    generation: source_generation,
                },
            ) => *generation = *source_generation,
            (
                Self::CuttingFragments {
                    child,
                    count,
                    next_generation,
                    max_in_flight,
                    children,
                },
                Self::CuttingFragments {
                    child: source_child,
                    count: source_count,
                    next_generation: source_next_generation,
                    max_in_flight: source_max_in_flight,
                    children: source_children,
                },
            ) => {
                *child = *source_child;
                *count = *source_count;
                *next_generation = *source_next_generation;
                *max_in_flight = *source_max_in_flight;
                reuse_cursor_children(children, source_children);
            }
            (
                Self::CompactFamily {
                    child,
                    count,
                    max_in_flight,
                    authority,
                },
                Self::CompactFamily {
                    child: source_child,
                    count: source_count,
                    max_in_flight: source_max_in_flight,
                    authority: source_authority,
                },
            ) => {
                *child = *source_child;
                *count = *source_count;
                *max_in_flight = *source_max_in_flight;
                authority.clone_from(source_authority);
            }
            (target, source) => *target = source.clone(),
        }
    }
}

fn reuse_cursor_children(target: &mut Vec<CursorState>, source: &[CursorState]) {
    let common = target.len().min(source.len());
    for index in 0..common {
        target[index].reuse_unique_from(&source[index]);
    }
    target.truncate(source.len());
    target.extend(source[common..].iter().map(CursorState::clone_unique));
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CursorRetryAction {
    pub(crate) cancelled: Vec<InstanceId>,
    pub(crate) attempt: u32,
}

#[cfg(test)]
#[path = "../tests/ir/cursor/signature.rs"]
mod signature_tests;
