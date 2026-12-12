use std::{
    collections::{btree_map::Entry, BTreeMap, BTreeSet},
    sync::Arc,
};

use super::lowering::PlanningAuthority;
use crate::engine_v2::foundation::{
    limits::{CanonicalSignatureSink, ConstructionContext},
    DurationTick, EngineV2Error, JobId, ResourceId, TemplateId,
};
use crate::engine_v2::qec::{QecPhase, QecProcessTemplate};
use crate::engine_v2::resource::{CandidateClass, ResourceClass};
use crate::engine_v2::resource::{ResourceDemand, WorkAmount};

mod control;
mod operation;
mod program;
mod signature;

pub use crate::engine_v2::resource::{OwnershipTemplate, TransferTemplate};
pub use control::{
    AcquireTemplate, AdaptivePredicate, BarrierTemplate, BranchResolver, ConditionalTemplate,
    DecisionSiteId, DqcOwnershipLifecycle, ForkTemplate, JoinTemplate, LoopBound, LoopTemplate,
    NodeTemplate, Probability, QualityLoadSheddingDecision, ReleaseTemplate, RetryTemplate,
    SequenceTemplate, SpawnSpec, SpawnTemplate, WindowTemplate,
};
pub use operation::{
    OperationIterationPartition, OperationScheduling, OperationTemplate, OperationTraceDescriptor,
    ResourceEligibility,
};
pub use program::Program;

fn is_exact_lifecycle_repetition(actual: &[TemplateId], lifecycle: &[TemplateId]) -> bool {
    !actual.is_empty()
        && !lifecycle.is_empty()
        && actual.len().is_multiple_of(lifecycle.len())
        && actual
            .chunks(lifecycle.len())
            .all(|chunk| chunk == lifecycle)
}

fn is_exact_dqc_lifecycle_projection(actual: &[TemplateId], lifecycle: &[TemplateId]) -> bool {
    if lifecycle.len() < 3 || actual.is_empty() {
        return false;
    }
    let acquire = lifecycle[0];
    let release = lifecycle[lifecycle.len() - 1];
    let services = &lifecycle[1..lifecycle.len() - 1];
    let mut offset = 0;
    while offset < actual.len() {
        if actual[offset] != acquire {
            return false;
        }
        offset += 1;
        let mut service_repetitions = 0;
        while actual
            .get(offset)
            .is_some_and(|template| *template != release)
        {
            let Some(end) = offset.checked_add(services.len()) else {
                return false;
            };
            if actual.get(offset..end) != Some(services) {
                return false;
            }
            offset = end;
            service_repetitions += 1;
        }
        if service_repetitions == 0 || actual.get(offset) != Some(&release) {
            return false;
        }
        offset += 1;
    }
    true
}

fn validate_acquire_eligibility(
    eligibility: &ResourceEligibility,
    source: ResourceId,
) -> Result<(), EngineV2Error> {
    match eligibility {
        ResourceEligibility::Exact(resource) if *resource == source => Ok(()),
        ResourceEligibility::SameBase {
            base, candidates, ..
        } if !base.is_empty()
            && candidates.contains(&source)
            && !candidates.is_empty()
            && candidates.windows(2).all(|pair| pair[0] < pair[1]) =>
        {
            Ok(())
        }
        _ => Err(EngineV2Error::ModelValidation(
            "acquire eligibility is not closed over its source device".to_string(),
        )),
    }
}

fn resource_class_tag(class: ResourceClass) -> u8 {
    match class {
        ResourceClass::Cpu => 0,
        ResourceClass::Gpu => 1,
        ResourceClass::Qa => 2,
        ResourceClass::Dqc => 3,
        ResourceClass::QaCtrl => 4,
        ResourceClass::DqcCtrl => 5,
        ResourceClass::Other => 6,
    }
}

fn encode_string(sink: &mut dyn CanonicalSignatureSink, value: &str) -> Result<(), EngineV2Error> {
    sink.write_len_prefixed(value.as_bytes(), "template string length")
}

fn encode_template_ids(
    sink: &mut dyn CanonicalSignatureSink,
    ids: &[TemplateId],
) -> Result<(), EngineV2Error> {
    sink.write_len(ids.len(), "template-id count")?;
    for id in ids {
        sink.write_u32(id.0)?;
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

#[cfg(test)]
#[path = "../tests/ir/template/quality_contract.rs"]
mod quality_contract_tests;
#[cfg(test)]
#[path = "../tests/ir/template/signature.rs"]
mod signature_tests;
