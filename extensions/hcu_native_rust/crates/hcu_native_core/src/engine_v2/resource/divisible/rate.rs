use crate::engine_v2::foundation::{DurationTick, EngineV2Error, TICKS_PER_SECOND};

use super::super::demand::WorkAmount;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct WorkRate {
    pub numerator: u128,
    pub denominator: u128,
}

impl WorkRate {
    pub const ZERO: Self = Self {
        numerator: 0,
        denominator: 1,
    };

    pub fn new(numerator: u128, denominator: u128) -> Result<Self, EngineV2Error> {
        if denominator == 0 {
            return Err(EngineV2Error::InvalidRate(
                "denominator must be positive".to_string(),
            ));
        }
        let divisor = gcd(numerator, denominator);
        Ok(Self {
            numerator: numerator / divisor,
            denominator: denominator / divisor,
        })
    }

    pub fn per_tick(units: u128) -> Result<Self, EngineV2Error> {
        Self::new(units, 1)
    }

    pub fn per_second(units: u128) -> Result<Self, EngineV2Error> {
        Self::new(units, TICKS_PER_SECOND as u128)
    }

    pub fn is_zero(self) -> bool {
        self.numerator == 0
    }

    pub fn normalized(self) -> Result<Self, EngineV2Error> {
        Self::new(self.numerator, self.denominator)
    }

    pub fn divide_by(self, divisor: u128) -> Result<Self, EngineV2Error> {
        if divisor == 0 {
            return Err(EngineV2Error::InvalidRate(
                "rate divisor must be positive".to_string(),
            ));
        }
        let cancelled = gcd(self.numerator, divisor);
        Self::new(
            self.numerator / cancelled,
            self.denominator
                .checked_mul(divisor / cancelled)
                .ok_or(EngineV2Error::WorkOverflow)?,
        )
    }

    pub fn multiply_ratio(self, numerator: u128, denominator: u128) -> Result<Self, EngineV2Error> {
        if denominator == 0 {
            return Err(EngineV2Error::InvalidRate(
                "ratio denominator must be positive".to_string(),
            ));
        }
        let mut left_numerator = self.numerator;
        let mut right_numerator = numerator;
        let mut left_denominator = self.denominator;
        let mut right_denominator = denominator;
        cancel(&mut left_numerator, &mut right_denominator);
        cancel(&mut right_numerator, &mut left_denominator);
        Self::new(
            left_numerator
                .checked_mul(right_numerator)
                .ok_or(EngineV2Error::WorkOverflow)?,
            left_denominator
                .checked_mul(right_denominator)
                .ok_or(EngineV2Error::WorkOverflow)?,
        )
    }

    pub(crate) fn progress(self, elapsed: DurationTick) -> Result<ExactWork, EngineV2Error> {
        let elapsed = u128::try_from(elapsed.raw()).map_err(|_| EngineV2Error::WorkOverflow)?;
        let mut elapsed = elapsed;
        let mut denominator = self.denominator;
        cancel(&mut elapsed, &mut denominator);
        ExactWork::new(
            elapsed
                .checked_mul(self.numerator)
                .ok_or(EngineV2Error::WorkOverflow)?,
            denominator,
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct ExactWork {
    pub(super) numerator: u128,
    pub(super) denominator: u128,
}

impl ExactWork {
    pub(crate) const ZERO: Self = Self {
        numerator: 0,
        denominator: 1,
    };

    pub(crate) fn new(numerator: u128, denominator: u128) -> Result<Self, EngineV2Error> {
        if denominator == 0 {
            return Err(EngineV2Error::InvalidRate(
                "work denominator must be positive".to_string(),
            ));
        }
        let divisor = gcd(numerator, denominator);
        Ok(Self {
            numerator: numerator / divisor,
            denominator: denominator / divisor,
        })
    }

    pub(crate) const fn from_amount(amount: WorkAmount) -> Self {
        Self {
            numerator: amount.0,
            denominator: 1,
        }
    }

    pub(crate) const fn pair(self) -> (u128, u128) {
        (self.numerator, self.denominator)
    }

    pub(crate) const fn is_zero(self) -> bool {
        self.numerator == 0
    }

    pub(crate) fn ceil_amount(self) -> Result<WorkAmount, EngineV2Error> {
        let quotient = self.numerator / self.denominator;
        let rounded = if self.numerator.is_multiple_of(self.denominator) {
            quotient
        } else {
            quotient.checked_add(1).ok_or(EngineV2Error::WorkOverflow)?
        };
        Ok(WorkAmount(rounded))
    }

    pub(crate) fn consume(
        self,
        rate: WorkRate,
        elapsed: DurationTick,
    ) -> Result<(Self, bool), EngineV2Error> {
        let progress = rate.progress(elapsed)?;
        if progress.greater_or_equal(self)? {
            return Ok((Self::ZERO, true));
        }
        Ok((self.checked_sub(progress)?, false))
    }

    pub(crate) fn ticks_to_complete(self, rate: WorkRate) -> Result<DurationTick, EngineV2Error> {
        if self.is_zero() {
            return Ok(DurationTick::ZERO);
        }
        if rate.is_zero() {
            return Err(EngineV2Error::InvalidRate(
                "active work received zero service rate".to_string(),
            ));
        }

        let mut numerator_a = self.numerator;
        let mut numerator_b = rate.denominator;
        let mut denominator_a = self.denominator;
        let mut denominator_b = rate.numerator;
        cancel(&mut numerator_a, &mut denominator_a);
        cancel(&mut numerator_a, &mut denominator_b);
        cancel(&mut numerator_b, &mut denominator_a);
        cancel(&mut numerator_b, &mut denominator_b);
        let numerator = numerator_a
            .checked_mul(numerator_b)
            .ok_or(EngineV2Error::WorkOverflow)?;
        let denominator = denominator_a
            .checked_mul(denominator_b)
            .ok_or(EngineV2Error::WorkOverflow)?;
        let ticks = ceil_div(numerator, denominator)?;
        DurationTick::new(i128::try_from(ticks).map_err(|_| EngineV2Error::TickOverflow)?)
    }

    pub(crate) fn checked_add(self, other: Self) -> Result<Self, EngineV2Error> {
        let common = gcd(self.denominator, other.denominator);
        let self_scale = other.denominator / common;
        let other_scale = self.denominator / common;
        let left = self
            .numerator
            .checked_mul(self_scale)
            .ok_or(EngineV2Error::WorkOverflow)?;
        let right = other
            .numerator
            .checked_mul(other_scale)
            .ok_or(EngineV2Error::WorkOverflow)?;
        let numerator = left.checked_add(right).ok_or(EngineV2Error::WorkOverflow)?;
        let denominator = self
            .denominator
            .checked_mul(self_scale)
            .ok_or(EngineV2Error::WorkOverflow)?;
        Self::new(numerator, denominator)
    }

    pub(crate) fn checked_sub(self, other: Self) -> Result<Self, EngineV2Error> {
        let common = gcd(self.denominator, other.denominator);
        let self_scale = other.denominator / common;
        let other_scale = self.denominator / common;
        let left = self
            .numerator
            .checked_mul(self_scale)
            .ok_or(EngineV2Error::WorkOverflow)?;
        let right = other
            .numerator
            .checked_mul(other_scale)
            .ok_or(EngineV2Error::WorkOverflow)?;
        let numerator = left
            .checked_sub(right)
            .ok_or(EngineV2Error::CapacityUnderflow)?;
        let denominator = self
            .denominator
            .checked_mul(self_scale)
            .ok_or(EngineV2Error::WorkOverflow)?;
        Self::new(numerator, denominator)
    }

    pub(crate) fn greater_or_equal(self, other: Self) -> Result<bool, EngineV2Error> {
        let mut left_numerator = self.numerator;
        let mut right_numerator = other.numerator;
        let mut left_denominator = self.denominator;
        let mut right_denominator = other.denominator;
        cancel(&mut left_numerator, &mut right_numerator);
        cancel(&mut left_denominator, &mut right_denominator);
        let left = left_numerator
            .checked_mul(right_denominator)
            .ok_or(EngineV2Error::WorkOverflow)?;
        let right = right_numerator
            .checked_mul(left_denominator)
            .ok_or(EngineV2Error::WorkOverflow)?;
        Ok(left >= right)
    }
}

fn gcd(mut left: u128, mut right: u128) -> u128 {
    while right != 0 {
        let remainder = left % right;
        left = right;
        right = remainder;
    }
    left.max(1)
}

fn cancel(numerator: &mut u128, denominator: &mut u128) {
    let divisor = gcd(*numerator, *denominator);
    *numerator /= divisor;
    *denominator /= divisor;
}

fn ceil_div(numerator: u128, denominator: u128) -> Result<u128, EngineV2Error> {
    if denominator == 0 {
        return Err(EngineV2Error::InvalidRate(
            "division denominator must be positive".to_string(),
        ));
    }
    let quotient = numerator / denominator;
    if numerator.is_multiple_of(denominator) {
        Ok(quotient)
    } else {
        quotient.checked_add(1).ok_or(EngineV2Error::WorkOverflow)
    }
}
