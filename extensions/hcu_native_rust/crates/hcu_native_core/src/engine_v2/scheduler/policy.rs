use std::cmp::Reverse;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::engine_v2::foundation::{limits::CanonicalSignatureSink, EngineV2Error};

use super::{
    CandidateClass, DurationTick, InstanceId, ResourceClass, SequenceId, Tick, TICKS_PER_SECOND,
};

const SCORE_SCALE: i128 = TICKS_PER_SECOND;
const ONE_HUNDREDTH: i128 = SCORE_SCALE / 100;
const FIVE_HUNDREDTHS: i128 = SCORE_SCALE / 20;

#[derive(
    Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum PolicyKind {
    #[default]
    Fifo,
    Hoba,
    Abo,
    MaxPressure,
    Gmp,
    TimeoutBatch,
    /// Serve the earliest queued operation whose demands can be met.
    OperationFifoV1,
    Unknown,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PolicyState {
    pub kind: PolicyKind,
    pub params: BTreeMap<String, Value>,
    pub version: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Candidate {
    pub instance: InstanceId,
    pub queue_sequence: SequenceId,
    pub resource: ResourceClass,
    pub class: CandidateClass,
    pub enqueued_at: Tick,
    pub duration: DurationTick,
    pub task_device_workload: DurationTick,
    pub next_node_workload: DurationTick,
    pub feeds_qa: bool,
    pub feeds_dqc: bool,
    pub qec_drain_overage: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PolicyPopulation {
    pub qa_backlog: u64,
    pub dqc_backlog: u64,
    pub dqc_control_stage_count: u64,
    pub oldest_wait: DurationTick,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct PolicyRankRegime {
    kind: PolicyKind,
    qa_below_threshold: bool,
    dqc_below_threshold: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct PolicyContext<'a> {
    policy: &'a PolicyState,
    params: FixedPolicyParameters,
    pub now: Tick,
    pub qa_backlog: u64,
    pub dqc_backlog: u64,
    pub dqc_control_stage_count: u64,
    pub oldest_wait: DurationTick,
}

impl PolicyContext<'_> {
    pub const fn population(&self) -> PolicyPopulation {
        PolicyPopulation {
            qa_backlog: self.qa_backlog,
            dqc_backlog: self.dqc_backlog,
            dqc_control_stage_count: self.dqc_control_stage_count,
            oldest_wait: self.oldest_wait,
        }
    }

    pub(crate) const fn rank_regime(&self) -> PolicyRankRegime {
        match self.policy.kind {
            PolicyKind::Hoba => PolicyRankRegime {
                kind: PolicyKind::Hoba,
                qa_below_threshold: self.qa_backlog < self.params.hoba_qa_min_backlog,
                dqc_below_threshold: self.dqc_backlog < self.params.hoba_dqc_min_backlog,
            },
            PolicyKind::Gmp => PolicyRankRegime {
                kind: PolicyKind::Gmp,
                qa_below_threshold: self.qa_backlog < self.params.gmp_qa_min_backlog,
                dqc_below_threshold: self.dqc_backlog < self.params.gmp_dqc_min_backlog,
            },
            kind => PolicyRankRegime {
                kind,
                qa_below_threshold: false,
                dqc_below_threshold: false,
            },
        }
    }

    pub const fn with_dqc_gate(
        mut self,
        dqc_control_stage_count: u64,
        oldest_wait: DurationTick,
    ) -> Self {
        self.dqc_control_stage_count = dqc_control_stage_count;
        self.oldest_wait = oldest_wait;
        self
    }

    fn matches(&self, policy: &PolicyState) -> bool {
        std::ptr::eq(self.policy, policy)
    }
}

#[derive(Clone, Copy, Debug)]
struct FixedPolicyParameters {
    hoba_qa_min_backlog: u64,
    hoba_dqc_min_backlog: u64,
    hoba_w_feed_qa: i128,
    hoba_w_feed_dqc: i128,
    hoba_w_other: i128,
    gmp_qa_min_backlog: u64,
    gmp_dqc_min_backlog: u64,
    gmp_aging_weight: i128,
    gmp_size_weight: i128,
    gmp_feed_qa_bonus: i128,
    gmp_feed_dqc_bonus: i128,
    gate_dqc_ctrl: bool,
    gate_min_tasks: u64,
    gate_max_wait: i128,
    stall_weight: i128,
}

#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub struct OrderedScore(i128);

impl OrderedScore {
    pub const MIN: Self = Self(i128::MIN);
    pub const MAX: Self = Self(i128::MAX);

    pub const fn from_raw(value: i128) -> Self {
        Self(value)
    }

    pub const fn raw(self) -> i128 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct CandidateRank {
    pub primary: OrderedScore,
    pub secondary: OrderedScore,
    pub queue_sequence: Reverse<SequenceId>,
    pub instance: Reverse<InstanceId>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CandidateEligibility {
    Eligible,
    Gated,
    PolicyMismatch,
}

pub trait SchedulingPolicy {
    fn rank(&self, candidate: &Candidate, context: &PolicyContext<'_>) -> CandidateRank;
    fn eligibility(
        &self,
        candidate: &Candidate,
        context: &PolicyContext<'_>,
    ) -> CandidateEligibility;
    fn permits_backfill(&self) -> bool;
    fn permits_backfill_for(&self, resource: ResourceClass) -> bool;
    fn version(&self) -> u64;
}

impl PolicyState {
    pub fn context(&self, now: Tick, qa_backlog: u64, dqc_backlog: u64) -> PolicyContext<'_> {
        self.context_with_population(
            now,
            PolicyPopulation {
                qa_backlog,
                dqc_backlog,
                ..PolicyPopulation::default()
            },
        )
    }

    pub fn context_with_population(
        &self,
        now: Tick,
        population: PolicyPopulation,
    ) -> PolicyContext<'_> {
        PolicyContext {
            policy: self,
            params: FixedPolicyParameters::from_policy(self),
            now,
            qa_backlog: population.qa_backlog,
            dqc_backlog: population.dqc_backlog,
            dqc_control_stage_count: population.dqc_control_stage_count,
            oldest_wait: population.oldest_wait,
        }
    }

    pub fn rank(&self, candidate: &Candidate, context: &PolicyContext<'_>) -> CandidateRank {
        <Self as SchedulingPolicy>::rank(self, candidate, context)
    }

    pub fn eligibility(
        &self,
        candidate: &Candidate,
        context: &PolicyContext<'_>,
    ) -> CandidateEligibility {
        <Self as SchedulingPolicy>::eligibility(self, candidate, context)
    }

    pub fn permits_backfill(&self) -> bool {
        <Self as SchedulingPolicy>::permits_backfill(self)
    }

    pub fn permits_backfill_for(&self, resource: ResourceClass) -> bool {
        <Self as SchedulingPolicy>::permits_backfill_for(self, resource)
    }

    pub fn version(&self) -> u64 {
        <Self as SchedulingPolicy>::version(self)
    }

    pub fn normalized_signature(&self) -> Vec<u8> {
        let capacity = self
            .normalized_signature_len()
            .expect("an in-memory policy has a representable signature length");
        let mut bytes = Vec::with_capacity(capacity);
        self.append_normalized_signature(&mut bytes)
            .expect("a Vec policy signature sink is infallible");
        bytes
    }

    pub(super) fn append_len_prefixed_normalized_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
        authority: &'static str,
    ) -> Result<(), EngineV2Error> {
        sink.write_len(self.normalized_signature_len()?, authority)?;
        self.append_normalized_signature(sink)
    }

    fn append_normalized_signature(
        &self,
        sink: &mut dyn CanonicalSignatureSink,
    ) -> Result<(), EngineV2Error> {
        sink.write_bytes(b"POL1")?;
        sink.write_u8(match self.kind {
            PolicyKind::Fifo => 0,
            PolicyKind::Hoba => 1,
            PolicyKind::Abo => 2,
            PolicyKind::MaxPressure => 3,
            PolicyKind::Gmp => 4,
            PolicyKind::TimeoutBatch => 5,
            PolicyKind::OperationFifoV1 => 6,
            PolicyKind::Unknown => u8::MAX,
        })?;
        sink.write_u64(self.version)?;
        sink.write_len(self.params.len(), "policy parameter count")?;
        for (key, value) in &self.params {
            append_string_to_sink(sink, key)?;
            append_value_to_sink(sink, value)?;
        }
        Ok(())
    }

    fn normalized_signature_len(&self) -> Result<usize, EngineV2Error> {
        let mut len = 4_usize + 1 + std::mem::size_of::<u64>() + std::mem::size_of::<u64>();
        for (key, value) in &self.params {
            len = checked_signature_len_add(len, string_signature_len(key)?)?;
            len = checked_signature_len_add(len, value_signature_len(value)?)?;
        }
        Ok(len)
    }

    fn fixed_param(&self, key: &str, default: i128) -> i128 {
        self.params
            .get(key)
            .and_then(fixed_json_number)
            .unwrap_or(default)
    }

    fn u64_param(&self, key: &str, default: u64) -> u64 {
        self.params
            .get(key)
            .and_then(Value::as_u64)
            .unwrap_or(default)
    }

    fn bool_param(&self, key: &str, default: bool) -> bool {
        self.params
            .get(key)
            .and_then(Value::as_bool)
            .unwrap_or(default)
    }

    fn fifo_scores(&self, candidate: &Candidate, age: i128) -> (i128, i128) {
        (-candidate.enqueued_at.raw(), -age)
    }

    fn max_pressure_scores(
        &self,
        candidate: &Candidate,
        context: &PolicyContext<'_>,
        age: i128,
    ) -> (i128, i128) {
        let base = if candidate.class == CandidateClass::Batch {
            candidate.task_device_workload.raw()
        } else {
            candidate
                .task_device_workload
                .raw()
                .saturating_sub(candidate.next_node_workload.raw())
        };
        let aging = fixed_mul(ONE_HUNDREDTH, age);
        let drain_bonus = if candidate.class == CandidateClass::Batch {
            0
        } else {
            fixed_mul_u64(context.params.stall_weight, candidate.qec_drain_overage)
        };
        (base.saturating_add(aging).saturating_add(drain_bonus), 0)
    }

    fn hoba_scores(
        &self,
        candidate: &Candidate,
        context: &PolicyContext<'_>,
        age: i128,
    ) -> (i128, i128) {
        if candidate.resource.is_qa_or_dqc() {
            if candidate.class == CandidateClass::Batch {
                return (i128::MAX, i128::MAX);
            }
            return (
                fixed_mul(FIVE_HUNDREDTHS, age).saturating_sub(candidate.duration.raw()),
                -candidate.enqueued_at.raw(),
            );
        }

        let mut weight = context.params.hoba_w_other;
        if candidate.feeds_qa && context.qa_backlog < context.params.hoba_qa_min_backlog {
            weight = context.params.hoba_w_feed_qa;
        }
        if candidate.feeds_dqc && context.dqc_backlog < context.params.hoba_dqc_min_backlog {
            weight = weight.max(context.params.hoba_w_feed_dqc);
        }
        let denominator = SCORE_SCALE.saturating_add(fixed_mul(ONE_HUNDREDTH, age));
        (fixed_div(weight, denominator), -candidate.enqueued_at.raw())
    }

    fn gmp_scores(
        &self,
        candidate: &Candidate,
        context: &PolicyContext<'_>,
        age: i128,
    ) -> (i128, i128) {
        if candidate.resource.is_qa_or_dqc() {
            if candidate.class == CandidateClass::Batch {
                return (i128::MAX, i128::MAX);
            }
            return (0, -candidate.enqueued_at.raw());
        }

        let mut score = candidate
            .task_device_workload
            .raw()
            .saturating_sub(candidate.next_node_workload.raw());
        if candidate.feeds_qa && context.qa_backlog < context.params.gmp_qa_min_backlog {
            score = score.saturating_add(context.params.gmp_feed_qa_bonus);
        }
        if candidate.feeds_dqc && context.dqc_backlog < context.params.gmp_dqc_min_backlog {
            score = score.saturating_add(context.params.gmp_feed_dqc_bonus);
        }
        score = score.saturating_add(fixed_mul(context.params.gmp_aging_weight, age));
        score = score.saturating_sub(fixed_mul(
            context.params.gmp_size_weight,
            candidate.duration.raw(),
        ));
        (score, age)
    }
}

impl SchedulingPolicy for PolicyState {
    fn rank(&self, candidate: &Candidate, context: &PolicyContext<'_>) -> CandidateRank {
        let age = context
            .now
            .raw()
            .saturating_sub(candidate.enqueued_at.raw())
            .max(0);
        let (primary, secondary) = if context.matches(self) && self.kind == PolicyKind::OperationFifoV1 {
            (0, -candidate.enqueued_at.raw())
        } else if candidate.class == CandidateClass::OwnershipContinuation {
            (i128::MAX, i128::MAX)
        } else if !context.matches(self) {
            self.fifo_scores(candidate, age)
        } else {
            match self.kind {
                PolicyKind::Fifo
                | PolicyKind::OperationFifoV1
                | PolicyKind::TimeoutBatch
                | PolicyKind::Abo
                | PolicyKind::Unknown => self.fifo_scores(candidate, age),
                PolicyKind::MaxPressure => self.max_pressure_scores(candidate, context, age),
                PolicyKind::Hoba => self.hoba_scores(candidate, context, age),
                PolicyKind::Gmp => self.gmp_scores(candidate, context, age),
            }
        };
        CandidateRank {
            primary: OrderedScore::from_raw(primary),
            secondary: OrderedScore::from_raw(secondary),
            queue_sequence: Reverse(candidate.queue_sequence),
            instance: Reverse(candidate.instance),
        }
    }

    fn eligibility(
        &self,
        candidate: &Candidate,
        context: &PolicyContext<'_>,
    ) -> CandidateEligibility {
        if !context.matches(self) {
            return CandidateEligibility::PolicyMismatch;
        }
        if self.kind == PolicyKind::MaxPressure
            && candidate.resource == ResourceClass::DqcCtrl
            && candidate.class == CandidateClass::DqcControlStage
            && context.params.gate_dqc_ctrl
            && context.dqc_control_stage_count > 0
            && context.dqc_control_stage_count < context.params.gate_min_tasks
            && context.oldest_wait.raw() < context.params.gate_max_wait.max(0)
        {
            CandidateEligibility::Gated
        } else {
            CandidateEligibility::Eligible
        }
    }

    fn permits_backfill(&self) -> bool {
        matches!(
            self.kind,
            PolicyKind::OperationFifoV1 | PolicyKind::MaxPressure | PolicyKind::Hoba
        )
    }

    fn permits_backfill_for(&self, resource: ResourceClass) -> bool {
        match self.kind {
            PolicyKind::Gmp => !resource.is_qa_or_dqc(),
            _ => self.permits_backfill(),
        }
    }

    fn version(&self) -> u64 {
        self.version
    }
}

impl FixedPolicyParameters {
    fn from_policy(policy: &PolicyState) -> Self {
        Self {
            hoba_qa_min_backlog: policy.u64_param("qa_min_backlog", 2),
            hoba_dqc_min_backlog: policy.u64_param("dqc_min_backlog", 2),
            hoba_w_feed_qa: policy.fixed_param("w_feed_qa", 3 * SCORE_SCALE),
            hoba_w_feed_dqc: policy.fixed_param("w_feed_dqc", 3 * SCORE_SCALE),
            hoba_w_other: policy.fixed_param("w_other", SCORE_SCALE),
            gmp_qa_min_backlog: policy.u64_param("qa_min_backlog", 1),
            gmp_dqc_min_backlog: policy.u64_param("dqc_min_backlog", 1),
            gmp_aging_weight: policy.fixed_param("aging_weight", SCORE_SCALE / 50),
            gmp_size_weight: policy.fixed_param("size_weight", SCORE_SCALE / 20),
            gmp_feed_qa_bonus: policy.fixed_param("feed_qa_bonus", 5 * SCORE_SCALE / 2),
            gmp_feed_dqc_bonus: policy.fixed_param("feed_dqc_bonus", 3 * SCORE_SCALE),
            gate_dqc_ctrl: policy.bool_param("gate_dqc_ctrl", false),
            gate_min_tasks: policy.u64_param("gate_min_tasks", 2),
            gate_max_wait: policy.fixed_param("gate_max_wait_s", 0),
            stall_weight: policy.fixed_param("stall_weight", 10 * SCORE_SCALE),
        }
    }
}

fn fixed_json_number(value: &Value) -> Option<i128> {
    match value {
        Value::Number(number) => parse_fixed_decimal(&number.to_string()),
        _ => None,
    }
}

fn parse_fixed_decimal(text: &str) -> Option<i128> {
    let (negative, unsigned) = match text.as_bytes().first() {
        Some(b'-') => (true, &text[1..]),
        Some(b'+') => (false, &text[1..]),
        _ => (false, text),
    };
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(index) => (
            &unsigned[..index],
            unsigned[index + 1..].parse::<i64>().ok()?,
        ),
        None => (unsigned, 0),
    };

    let mut digits = Vec::with_capacity(mantissa.len());
    let mut fractional_digits = 0_i64;
    let mut seen_decimal = false;
    for byte in mantissa.bytes() {
        match byte {
            b'0'..=b'9' => {
                digits.push(byte - b'0');
                if seen_decimal {
                    fractional_digits = fractional_digits.saturating_add(1);
                }
            }
            b'.' if !seen_decimal => seen_decimal = true,
            _ => return None,
        }
    }
    if digits.is_empty() {
        return None;
    }
    let first_nonzero = digits.iter().position(|digit| *digit != 0);
    let Some(first_nonzero) = first_nonzero else {
        return Some(0);
    };
    let digits = &digits[first_nonzero..];
    let shift = exponent
        .saturating_add(12)
        .saturating_sub(fractional_digits);
    let magnitude = if shift >= 0 {
        let mut magnitude = parse_digits_saturating(digits);
        for _ in 0..shift.min(39) {
            magnitude = magnitude.saturating_mul(10);
        }
        if shift > 39 {
            u128::MAX
        } else {
            magnitude
        }
    } else {
        let discarded = shift.unsigned_abs();
        let digit_count = digits.len() as u64;
        if discarded >= digit_count {
            if discarded == digit_count && digits[0] >= 5 {
                1
            } else {
                0
            }
        } else {
            let discarded = usize::try_from(discarded).unwrap_or(digits.len());
            let kept = digits.len() - discarded;
            let mut magnitude = parse_digits_saturating(&digits[..kept]);
            if digits[kept] >= 5 {
                magnitude = magnitude.saturating_add(1);
            }
            magnitude
        }
    };
    Some(signed_saturating(magnitude, negative))
}

fn parse_digits_saturating(digits: &[u8]) -> u128 {
    digits.iter().fold(0_u128, |value, digit| {
        value.saturating_mul(10).saturating_add(u128::from(*digit))
    })
}

fn fixed_mul(left: i128, right: i128) -> i128 {
    if left == 0 || right == 0 {
        return 0;
    }
    let negative = (left < 0) ^ (right < 0);
    let magnitude = mul_div_round_u128(
        left.unsigned_abs(),
        right.unsigned_abs(),
        SCORE_SCALE as u128,
    );
    signed_saturating(magnitude, negative)
}

fn fixed_mul_u64(value: i128, multiplier: u64) -> i128 {
    let negative = value < 0;
    let magnitude = value.unsigned_abs().saturating_mul(u128::from(multiplier));
    signed_saturating(magnitude, negative)
}

fn fixed_div(numerator: i128, denominator: i128) -> i128 {
    if denominator == 0 {
        return match numerator.cmp(&0) {
            std::cmp::Ordering::Less => i128::MIN,
            std::cmp::Ordering::Equal => 0,
            std::cmp::Ordering::Greater => i128::MAX,
        };
    }
    if numerator == 0 {
        return 0;
    }
    let negative = (numerator < 0) ^ (denominator < 0);
    let magnitude = mul_div_round_u128(
        numerator.unsigned_abs(),
        SCORE_SCALE as u128,
        denominator.unsigned_abs(),
    );
    signed_saturating(magnitude, negative)
}

fn mul_div_round_u128(multiplicand: u128, multiplier: u128, divisor: u128) -> u128 {
    debug_assert_ne!(divisor, 0);
    if multiplicand == 0 || multiplier == 0 {
        return 0;
    }

    let whole_factor = multiplicand / divisor;
    let fractional_factor = multiplicand % divisor;
    let Some(whole) = whole_factor.checked_mul(multiplier) else {
        return u128::MAX;
    };
    let (fractional, remainder) = mul_div_fraction(fractional_factor, multiplier, divisor);
    let Some(floor) = whole.checked_add(fractional) else {
        return u128::MAX;
    };
    let rounds_up = remainder >= (divisor / 2 + divisor % 2);
    if rounds_up {
        floor.saturating_add(1)
    } else {
        floor
    }
}

fn mul_div_fraction(multiplicand: u128, multiplier: u128, divisor: u128) -> (u128, u128) {
    debug_assert!(multiplicand < divisor);
    let mut quotient = 0_u128;
    let mut remainder = 0_u128;

    for bit in (0..u128::BITS).rev() {
        let (doubled_remainder, doubled_carry) = add_mod(remainder, remainder, divisor);
        let (next_remainder, added_carry) = if multiplier & (1_u128 << bit) != 0 {
            add_mod(doubled_remainder, multiplicand, divisor)
        } else {
            (doubled_remainder, 0)
        };
        quotient = quotient
            .checked_mul(2)
            .and_then(|value| value.checked_add(doubled_carry + added_carry))
            .unwrap_or(u128::MAX);
        remainder = next_remainder;
    }
    (quotient, remainder)
}

fn add_mod(left: u128, right: u128, modulus: u128) -> (u128, u128) {
    debug_assert!(left < modulus);
    debug_assert!(right < modulus);
    let distance = modulus - right;
    if left >= distance {
        (left - distance, 1)
    } else {
        (left + right, 0)
    }
}

fn signed_saturating(magnitude: u128, negative: bool) -> i128 {
    if negative {
        let min_magnitude = (i128::MAX as u128) + 1;
        if magnitude >= min_magnitude {
            i128::MIN
        } else {
            -(magnitude as i128)
        }
    } else if magnitude > i128::MAX as u128 {
        i128::MAX
    } else {
        magnitude as i128
    }
}

fn append_string_to_sink(
    sink: &mut dyn CanonicalSignatureSink,
    value: &str,
) -> Result<(), EngineV2Error> {
    sink.write_len(value.len(), "policy signature string length")?;
    sink.write_bytes(value.as_bytes())
}

fn append_value_to_sink(
    sink: &mut dyn CanonicalSignatureSink,
    value: &Value,
) -> Result<(), EngineV2Error> {
    match value {
        Value::Null => sink.write_u8(0),
        Value::Bool(value) => {
            sink.write_u8(1)?;
            sink.write_u8(u8::from(*value))
        }
        Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                sink.write_u8(2)?;
                sink.write_i64(value)
            } else if let Some(value) = value.as_u64() {
                sink.write_u8(3)?;
                sink.write_u64(value)
            } else if let Some(value) = value.as_f64() {
                sink.write_u8(4)?;
                sink.write_u64(value.to_bits())
            } else {
                sink.write_u8(u8::MAX)
            }
        }
        Value::String(value) => {
            sink.write_u8(5)?;
            append_string_to_sink(sink, value)
        }
        Value::Array(values) => {
            sink.write_u8(6)?;
            sink.write_len(values.len(), "policy signature array length")?;
            for value in values {
                append_value_to_sink(sink, value)?;
            }
            Ok(())
        }
        Value::Object(values) => {
            sink.write_u8(7)?;
            sink.write_len(values.len(), "policy signature object length")?;
            let mut entries = values.iter().collect::<Vec<_>>();
            entries.sort_by_key(|(key, _)| *key);
            for (key, value) in entries {
                append_string_to_sink(sink, key)?;
                append_value_to_sink(sink, value)?;
            }
            Ok(())
        }
    }
}

fn string_signature_len(value: &str) -> Result<usize, EngineV2Error> {
    checked_signature_len_add(std::mem::size_of::<u64>(), value.len())
}

fn value_signature_len(value: &Value) -> Result<usize, EngineV2Error> {
    let fixed_u64 = 1_usize + std::mem::size_of::<u64>();
    match value {
        Value::Null => Ok(1),
        Value::Bool(_) => Ok(2),
        Value::Number(value) => {
            if value.as_i64().is_some() || value.as_u64().is_some() || value.as_f64().is_some() {
                Ok(fixed_u64)
            } else {
                Ok(1)
            }
        }
        Value::String(value) => checked_signature_len_add(1, string_signature_len(value)?),
        Value::Array(values) => values.iter().try_fold(fixed_u64, |len, value| {
            checked_signature_len_add(len, value_signature_len(value)?)
        }),
        Value::Object(values) => values.iter().try_fold(fixed_u64, |len, (key, value)| {
            let len = checked_signature_len_add(len, string_signature_len(key)?)?;
            checked_signature_len_add(len, value_signature_len(value)?)
        }),
    }
}

fn checked_signature_len_add(left: usize, right: usize) -> Result<usize, EngineV2Error> {
    left.checked_add(right)
        .ok_or(EngineV2Error::IdentityOverflow("policy signature length"))
}

#[cfg(test)]
#[path = "../tests/scheduler/policy.rs"]
mod tests;
