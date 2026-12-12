use super::binding::{project_acquire, project_operation, ProjectedBindings};
use super::{
    AdaptivePredicate, BTreeMap, BranchChoice, BranchResolver, CursorState, EngineV2Error,
    ExecutionScope, JobId, NodeTemplate, QualityLoadSheddingDecision, RandomAlgorithm, RandomKey,
    RandomOracle, ResourceId, SchedulerState, TemplateId,
};
use crate::engine_v2::ir::Probability;

pub(super) struct BranchResolution {
    pub(super) choice: BranchChoice,
    pub(super) drew_random: bool,
    pub(super) binding_hints: BTreeMap<TemplateId, ResourceId>,
}

impl BranchResolution {
    fn new(branch: u32, drew_random: bool) -> Self {
        Self {
            choice: BranchChoice::Index(branch),
            drew_random,
            binding_hints: BTreeMap::new(),
        }
    }
}

pub(super) fn resolve_current_branch(
    state: &SchedulerState,
    cursor: &CursorState,
    job: JobId,
    site: TemplateId,
) -> Result<Option<BranchResolution>, EngineV2Error> {
    let NodeTemplate::Conditional(conditional) = state.program.template(site)? else {
        return Err(EngineV2Error::KernelInvariant {
            phase: "materialization",
            message: format!("branch site {} is not a conditional", site.0),
        });
    };
    let Some(resolver) = &conditional.resolver else {
        return Ok(None);
    };
    let resolution = match resolver {
        BranchResolver::Deterministic { branch } => BranchResolution::new(*branch, false),
        BranchResolver::KeyedRandom {
            site: decision_site,
            probabilities,
        } => {
            let decision = cursor.decision_identity(job, site)?;
            let result = RandomOracle::new(RandomAlgorithm::KeyedV1, state.random_seed_authority)
                .draw_u64(RandomKey::new(decision, decision_site.0, 0));
            BranchResolution::new(weighted_branch(result, probabilities)?, true)
        }
        BranchResolver::Adaptive { predicate, .. } => match predicate {
            AdaptivePredicate::QualityLoadShedding(decision) => {
                let (scope, iteration) = cursor.current_decision_execution_context()?;
                resolve_quality_load_shedding(state, job, scope, iteration, decision)?
            }
            AdaptivePredicate::QualityThreshold { .. } => return Ok(None),
        },
    };
    Ok(Some(resolution))
}

fn resolve_quality_load_shedding(
    state: &SchedulerState,
    job: JobId,
    scope: &ExecutionScope,
    iteration: u64,
    decision: &QualityLoadSheddingDecision,
) -> Result<BranchResolution, EngineV2Error> {
    if decision.size_gate_exceeded || decision.relative_amplification_gate_exceeded {
        return Ok(BranchResolution::new(0, false));
    }

    let projected_work = state.projected_resource_work_ticks_by_resource()?;
    let mut dqc_bindings = ProjectedBindings::default();
    let mut dqc_ticks = 0_u128;
    if let Some(probe) = decision.first_pending_pre_dqc_probe {
        let (resource, duration) =
            project_operation(state, job, scope, iteration, probe, &mut dqc_bindings)?;
        dqc_ticks = checked_tick_sum([
            dqc_ticks,
            projected_resource_work(&projected_work, resource)?,
            duration,
        ])?;
    }
    dqc_ticks = checked_tick_sum([dqc_ticks, project_transfer(state, decision.send_dqc)?])?;
    let (dqc_controller, controller_duration) = project_operation(
        state,
        job,
        scope,
        iteration,
        decision.dqc_controller,
        &mut dqc_bindings,
    )?;
    dqc_ticks = checked_tick_sum([
        dqc_ticks,
        projected_resource_work(&projected_work, dqc_controller)?,
        controller_duration,
    ])?;
    let acquire = state.program.dqc_lifecycle(decision.dqc_service)?.acquire;
    let dqc_resource = project_acquire(state, job, scope, acquire, &mut dqc_bindings)?;
    dqc_ticks = checked_tick_sum([
        dqc_ticks,
        projected_resource_work(&projected_work, dqc_resource)?,
    ])?;

    let mut qa_bindings = ProjectedBindings::default();
    let qa_ticks = if decision.extra_reads == 0 {
        0
    } else {
        let [program, qa, readout, receive] = decision.generated_tasks.as_slice() else {
            return Err(EngineV2Error::ModelValidation(
                "quality load shedding requires four generated tasks for positive extra reads"
                    .to_string(),
            ));
        };
        let (program_resource, program_duration) =
            project_operation(state, job, scope, iteration, *program, &mut qa_bindings)?;
        let (qa_resource, qa_duration) =
            project_operation(state, job, scope, iteration, *qa, &mut qa_bindings)?;
        let (readout_resource, readout_duration) =
            project_operation(state, job, scope, iteration, *readout, &mut qa_bindings)?;
        if program_resource != readout_resource {
            return Err(EngineV2Error::ModelValidation(
                "quality load-shedding controller stages must resolve to one resource".to_string(),
            ));
        }
        checked_tick_sum([
            projected_resource_work(&projected_work, program_resource)?,
            projected_resource_work(&projected_work, qa_resource)?,
            program_duration,
            qa_duration,
            readout_duration,
            project_transfer(state, *receive)?,
        ])?
    };

    if time_advantage_allows(qa_ticks, dqc_ticks, decision.time_advantage_factor_bits)? {
        Ok(BranchResolution {
            choice: BranchChoice::Index(1),
            drew_random: false,
            binding_hints: qa_bindings.into_hints(),
        })
    } else {
        Ok(BranchResolution {
            choice: BranchChoice::Index(0),
            drew_random: false,
            binding_hints: dqc_bindings.into_hints(),
        })
    }
}

fn project_transfer(state: &SchedulerState, template: TemplateId) -> Result<u128, EngineV2Error> {
    let NodeTemplate::Transfer(transfer) = state.program.template(template)? else {
        return Err(EngineV2Error::ModelValidation(format!(
            "quality projection template {} is not a transfer",
            template.0
        )));
    };
    u128::try_from(state.resources.projected_transfer_duration(transfer)?.raw())
        .map_err(|_| EngineV2Error::TickOverflow)
}

fn projected_resource_work(
    projected: &BTreeMap<ResourceId, u128>,
    resource: ResourceId,
) -> Result<u128, EngineV2Error> {
    projected
        .get(&resource)
        .copied()
        .ok_or_else(|| EngineV2Error::UnknownResource(resource.0.to_string()))
}

fn checked_tick_sum<const N: usize>(terms: [u128; N]) -> Result<u128, EngineV2Error> {
    terms.into_iter().try_fold(0_u128, |total, term| {
        total.checked_add(term).ok_or(EngineV2Error::TickOverflow)
    })
}

fn weighted_branch(draw: u64, probabilities: &[Probability]) -> Result<u32, EngineV2Error> {
    let bucket = ((u128::from(draw) * u128::from(Probability::DENOMINATOR)) >> 64) as u64;
    let mut upper = 0_u64;
    for (index, probability) in probabilities.iter().enumerate() {
        upper = upper
            .checked_add(probability.units())
            .ok_or(EngineV2Error::IdentityOverflow(
                "branch probability partition",
            ))?;
        if bucket < upper {
            return u32::try_from(index)
                .map_err(|_| EngineV2Error::IdentityOverflow("branch index"));
        }
    }
    Err(EngineV2Error::KernelInvariant {
        phase: "materialization",
        message: "keyed branch probability partition has no selected branch".to_string(),
    })
}

#[derive(Clone, Copy)]
struct Wide([u64; 4]);

impl Wide {
    fn from_u128(value: u128) -> Self {
        Self([value as u64, (value >> 64) as u64, 0, 0])
    }

    fn multiply_u128_u64(value: u128, multiplier: u64) -> Self {
        let low = (value as u64 as u128) * u128::from(multiplier);
        let high = ((value >> 64) as u64 as u128) * u128::from(multiplier);
        let middle = (low >> 64) + (high as u64 as u128);
        Self([
            low as u64,
            middle as u64,
            ((high >> 64) + (middle >> 64)) as u64,
            0,
        ])
    }

    fn bit_len(self) -> u32 {
        self.0
            .iter()
            .rposition(|limb| *limb != 0)
            .map_or(0, |index| {
                u32::try_from(index).expect("wide limb index fits u32") * 64
                    + (64 - self.0[index].leading_zeros())
            })
    }

    fn checked_shl(self, shift: u32) -> Result<Self, EngineV2Error> {
        if self.bit_len() == 0 {
            return Ok(self);
        }
        if shift >= 256 || self.bit_len() + shift > 256 {
            return Err(EngineV2Error::KernelInvariant {
                phase: "materialization",
                message: "exact time-advantage comparison exceeded 256 bits".to_string(),
            });
        }
        let word_shift = usize::try_from(shift / 64)
            .map_err(|_| EngineV2Error::IdentityOverflow("wide shift"))?;
        let bit_shift = shift % 64;
        let mut shifted = [0_u64; 4];
        for (index, limb) in self.0.into_iter().enumerate() {
            if limb == 0 {
                continue;
            }
            shifted[index + word_shift] |= limb << bit_shift;
            if bit_shift != 0 {
                shifted[index + word_shift + 1] |= limb >> (64 - bit_shift);
            }
        }
        Ok(Self(shifted))
    }

    fn less_or_equal(self, other: Self) -> bool {
        for index in (0..4).rev() {
            if self.0[index] != other.0[index] {
                return self.0[index] < other.0[index];
            }
        }
        true
    }
}

pub(super) fn time_advantage_allows(
    qa_ticks: u128,
    dqc_ticks: u128,
    factor_bits: u64,
) -> Result<bool, EngineV2Error> {
    let factor = f64::from_bits(factor_bits);
    if !factor.is_finite() || factor <= 0.0 {
        return Err(EngineV2Error::ModelValidation(
            "quality load-shedding time-advantage factor must be finite and positive".to_string(),
        ));
    }
    let exponent_bits = ((factor_bits >> 52) & 0x7ff) as i32;
    let fraction = factor_bits & ((1_u64 << 52) - 1);
    let (significand, exponent) = if exponent_bits == 0 {
        (fraction, -1074)
    } else {
        ((1_u64 << 52) | fraction, exponent_bits - 1075)
    };
    let left = Wide::from_u128(qa_ticks);
    let right = Wide::multiply_u128_u64(dqc_ticks, significand);
    let left_shift = u32::try_from((-exponent).max(0))
        .map_err(|_| EngineV2Error::IdentityOverflow("time-advantage left shift"))?;
    let right_shift = u32::try_from(exponent.max(0))
        .map_err(|_| EngineV2Error::IdentityOverflow("time-advantage right shift"))?;
    let shifted_bit_len = |value: Wide, shift| {
        let bits = value.bit_len();
        if bits == 0 {
            0
        } else {
            bits.saturating_add(shift)
        }
    };
    let left_bits = shifted_bit_len(left, left_shift);
    let right_bits = shifted_bit_len(right, right_shift);
    if left_bits != right_bits {
        return Ok(left_bits < right_bits);
    }
    Ok(left
        .checked_shl(left_shift)?
        .less_or_equal(right.checked_shl(right_shift)?))
}
