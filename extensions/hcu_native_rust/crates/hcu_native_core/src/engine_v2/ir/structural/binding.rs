use std::sync::Arc;

use crate::engine_v2::foundation::limits::{CanonicalSignatureSink, ConstructionContext};
use crate::engine_v2::foundation::{EngineV2Error, ResourceId, TemplateId};
use crate::engine_v2::ir::{NodeTemplate, Program, ResourceEligibility};

use super::{check_count, encode_schema, StructuralProgramAuthority, BINDING_FORMULA_SCHEMA};

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum BindingEligibilityFormula {
    StaticDemands,
    Exact(ResourceId),
    SameBase {
        base: Arc<str>,
        candidates: Arc<[ResourceId]>,
        sticky: bool,
    },
}

impl BindingEligibilityFormula {
    fn from_eligibility(
        eligibility: &ResourceEligibility,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        Ok(match eligibility {
            ResourceEligibility::StaticDemands => Self::StaticDemands,
            ResourceEligibility::Exact(resource) => Self::Exact(*resource),
            ResourceEligibility::SameBase {
                base,
                candidates,
                sticky,
            } => {
                check_count(
                    candidates.len(),
                    context.limits().max_binding_candidates,
                    "resource-binding candidate count",
                )?;
                let candidates = context.build_arc_slice_exact(
                    candidates.len(),
                    candidates.iter().copied(),
                    context.limits().max_binding_candidates,
                    "resource-binding candidate count",
                )?;
                Self::SameBase {
                    base: Arc::from(base.as_str()),
                    candidates,
                    sticky: *sticky,
                }
            }
        })
    }

    pub(super) fn validate(&self, context: &ConstructionContext<'_>) -> Result<(), EngineV2Error> {
        if let Self::SameBase {
            base, candidates, ..
        } = self
        {
            check_count(
                candidates.len(),
                context.limits().max_binding_candidates,
                "resource-binding candidate count",
            )?;
            if base.is_empty()
                || candidates.is_empty()
                || candidates.windows(2).any(|pair| pair[0] >= pair[1])
            {
                return Err(EngineV2Error::ModelValidation(
                    "same-base resource-binding formula is not canonical".to_string(),
                ));
            }
        }
        Ok(())
    }

    fn matches_eligibility(&self, eligibility: &ResourceEligibility) -> bool {
        match (self, eligibility) {
            (Self::StaticDemands, ResourceEligibility::StaticDemands) => true,
            (Self::Exact(left), ResourceEligibility::Exact(right)) => left == right,
            (
                Self::SameBase {
                    base: left_base,
                    candidates: left_candidates,
                    sticky: left_sticky,
                },
                ResourceEligibility::SameBase {
                    base: right_base,
                    candidates: right_candidates,
                    sticky: right_sticky,
                },
            ) => {
                left_base.as_ref() == right_base
                    && left_candidates.as_ref() == right_candidates.as_slice()
                    && left_sticky == right_sticky
            }
            _ => false,
        }
    }

    fn encode(&self, sink: &mut dyn CanonicalSignatureSink) -> Result<(), EngineV2Error> {
        match self {
            Self::StaticDemands => sink.write_u8(0),
            Self::Exact(resource) => {
                sink.write_u8(1)?;
                sink.write_u32(resource.0)
            }
            Self::SameBase {
                base,
                candidates,
                sticky,
            } => {
                sink.write_u8(2)?;
                sink.write_len_prefixed(base.as_bytes(), "resource-binding base length")?;
                sink.write_len(candidates.len(), "resource-binding candidate count")?;
                for candidate in candidates.iter() {
                    sink.write_u32(candidate.0)?;
                }
                sink.write_u8(u8::from(*sticky))
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ResourceBindingFormula {
    pub(super) authority_signature: Arc<[u8]>,
    pub(super) template: TemplateId,
    pub(super) eligibility: BindingEligibilityFormula,
    pub(super) demand_contract_signature: Arc<[u8]>,
    pub(super) normalized_signature: Arc<[u8]>,
}

impl ResourceBindingFormula {
    pub(crate) fn from_program(
        program: &Program,
        authority: &StructuralProgramAuthority,
        template: TemplateId,
        context: &ConstructionContext<'_>,
    ) -> Result<Self, EngineV2Error> {
        authority.validate_against(program, context)?;
        let eligibility = with_endpoint_eligibility(program, template, |endpoint_eligibility| {
            BindingEligibilityFormula::from_eligibility(endpoint_eligibility, context)
        })?;
        let demand_contract_signature = context
            .build_signature("resource-binding demand contract", |sink| {
                encode_endpoint_demand_contract(program, template, sink)
            })?;
        let normalized_signature =
            context.build_signature("resource-binding formula signature", |sink| {
                Self::encode_fields(
                    authority.normalized_signature(),
                    template,
                    &eligibility,
                    demand_contract_signature.as_ref(),
                    sink,
                )
            })?;
        Ok(Self {
            authority_signature: authority.normalized_signature_arc(),
            template,
            eligibility,
            demand_contract_signature,
            normalized_signature,
        })
    }

    pub(crate) const fn template(&self) -> TemplateId {
        self.template
    }

    pub(crate) const fn eligibility(&self) -> &BindingEligibilityFormula {
        &self.eligibility
    }

    pub(crate) fn normalized_signature(&self) -> &[u8] {
        self.normalized_signature.as_ref()
    }

    pub(crate) fn validate(&self, context: &ConstructionContext<'_>) -> Result<(), EngineV2Error> {
        if self.authority_signature.is_empty() || self.demand_contract_signature.is_empty() {
            return Err(EngineV2Error::ModelValidation(
                "resource-binding formula has empty authority".to_string(),
            ));
        }
        self.eligibility.validate(context)?;
        context.verify_signature(
            self.normalized_signature.as_ref(),
            "resource-binding formula signature",
            |sink| {
                Self::encode_fields(
                    self.authority_signature.as_ref(),
                    self.template,
                    &self.eligibility,
                    self.demand_contract_signature.as_ref(),
                    sink,
                )
            },
        )
    }

    pub(crate) fn validate_against(
        &self,
        program: &Program,
        authority: &StructuralProgramAuthority,
        context: &ConstructionContext<'_>,
    ) -> Result<(), EngineV2Error> {
        self.validate(context)?;
        if self.authority_signature.as_ref() != authority.normalized_signature() {
            return Err(EngineV2Error::ModelValidation(
                "resource-binding formula belongs to a different program authority".to_string(),
            ));
        }
        authority.validate_against(program, context)?;
        let matches_endpoint =
            with_endpoint_eligibility(program, self.template, |endpoint_eligibility| {
                Ok(self.eligibility.matches_eligibility(endpoint_eligibility))
            })?;
        if !matches_endpoint {
            return Err(EngineV2Error::ModelValidation(
                "resource-binding formula disagrees with its program endpoint".to_string(),
            ));
        }
        context.verify_signature(
            self.demand_contract_signature.as_ref(),
            "resource-binding demand contract",
            |sink| encode_endpoint_demand_contract(program, self.template, sink),
        )
    }

    pub(super) fn encode_fields(
        authority_signature: &[u8],
        template: TemplateId,
        eligibility: &BindingEligibilityFormula,
        demand_contract_signature: &[u8],
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        encode_schema(sink, BINDING_FORMULA_SCHEMA)?;
        sink.write_len_prefixed(authority_signature, "resource-binding authority length")?;
        sink.write_u32(template.0)?;
        eligibility.encode(sink)?;
        sink.write_len_prefixed(
            demand_contract_signature,
            "resource-binding demand-contract length",
        )
    }
}

pub(super) fn with_endpoint_eligibility<T>(
    program: &Program,
    template: TemplateId,
    use_eligibility: impl FnOnce(&ResourceEligibility) -> Result<T, EngineV2Error>,
) -> Result<T, EngineV2Error> {
    match program.template(template)? {
        NodeTemplate::Operation(operation) => use_eligibility(&operation.scheduling.eligibility),
        NodeTemplate::Acquire(acquire) => match program.configured_acquire_eligibility(template)? {
            Some(eligibility) => use_eligibility(eligibility),
            None => use_eligibility(&ResourceEligibility::Exact(acquire.ownership.device())),
        },
        NodeTemplate::Release(release) => {
            use_eligibility(&ResourceEligibility::Exact(release.ownership.device()))
        }
        NodeTemplate::Transfer(_) => use_eligibility(&ResourceEligibility::StaticDemands),
        _ => Err(EngineV2Error::ModelValidation(format!(
            "template {} is not a bindable executable endpoint",
            template.0
        ))),
    }
}

fn encode_endpoint_demand_contract(
    program: &Program,
    template: TemplateId,
    sink: &mut dyn CanonicalSignatureSink,
) -> Result<(), EngineV2Error> {
    match program.template(template)? {
        NodeTemplate::Operation(operation) => {
            sink.write_u8(0)?;
            sink.write_len(operation.scheduling.demands.len(), "endpoint demand count")?;
            for demand in &operation.scheduling.demands {
                demand.encode_signature(sink)?;
            }
        }
        NodeTemplate::Transfer(transfer) => {
            sink.write_u8(1)?;
            sink.write_len(transfer.stage.len(), "transfer stage length")?;
            sink.write_bytes(transfer.stage.as_bytes())?;
            sink.write_u32(transfer.source.0)?;
            sink.write_u32(transfer.destination.0)?;
            sink.write_u64(transfer.payload_bytes)?;
            sink.write_u8(transfer.route_policy.tag())?;
            match transfer.duration_override {
                Some(duration) => {
                    sink.write_u8(1)?;
                    sink.write_i128(duration.raw())?;
                }
                None => sink.write_u8(0)?,
            }
        }
        NodeTemplate::Acquire(acquire) => {
            sink.write_u8(2)?;
            acquire.ownership.encode_signature(sink)?;
        }
        NodeTemplate::Release(release) => {
            sink.write_u8(3)?;
            release.ownership.encode_signature(sink)?;
        }
        _ => {
            return Err(EngineV2Error::ModelValidation(format!(
                "template {} has no executable demand contract",
                template.0
            )))
        }
    }
    Ok(())
}
