use super::error::EngineV2Error;

pub const TICKS_PER_SECOND: i128 = 1_000_000_000_000;

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Tick(i128);

#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DurationTick(i128);

impl Tick {
    pub const ZERO: Self = Self(0);
    pub const MAX: Self = Self(i128::MAX);

    pub fn new(raw: i128) -> Result<Self, EngineV2Error> {
        ensure_nonnegative(raw).map(Self)
    }

    pub fn from_seconds(seconds: f64) -> Result<Self, EngineV2Error> {
        quantize_nonnegative_seconds(seconds).map(Self)
    }

    pub fn raw(self) -> i128 {
        self.0
    }

    pub fn to_seconds(self) -> f64 {
        self.0 as f64 / TICKS_PER_SECOND as f64
    }

    pub fn checked_add(self, duration: DurationTick) -> Result<Self, EngineV2Error> {
        self.0
            .checked_add(duration.0)
            .map(Self)
            .ok_or(EngineV2Error::TickOverflow)
    }

    pub fn checked_sub(self, duration: DurationTick) -> Result<Self, EngineV2Error> {
        let raw = self
            .0
            .checked_sub(duration.0)
            .ok_or(EngineV2Error::TickOverflow)?;
        Self::new(raw)
    }

    pub fn checked_duration_since(self, earlier: Self) -> Result<DurationTick, EngineV2Error> {
        if self < earlier {
            return Err(EngineV2Error::TimeRegression {
                current: earlier.0,
                requested: self.0,
            });
        }
        DurationTick::new(
            self.0
                .checked_sub(earlier.0)
                .ok_or(EngineV2Error::TickOverflow)?,
        )
    }
}

impl DurationTick {
    pub const ZERO: Self = Self(0);
    pub const MAX: Self = Self(i128::MAX);

    pub fn new(raw: i128) -> Result<Self, EngineV2Error> {
        ensure_nonnegative(raw).map(Self)
    }

    pub fn from_seconds(seconds: f64) -> Result<Self, EngineV2Error> {
        quantize_nonnegative_seconds(seconds).map(Self)
    }

    pub fn raw(self) -> i128 {
        self.0
    }

    pub fn to_seconds(self) -> f64 {
        self.0 as f64 / TICKS_PER_SECOND as f64
    }

    pub fn checked_add(self, other: Self) -> Result<Self, EngineV2Error> {
        self.0
            .checked_add(other.0)
            .map(Self)
            .ok_or(EngineV2Error::TickOverflow)
    }

    pub fn checked_sub(self, other: Self) -> Result<Self, EngineV2Error> {
        let raw = self
            .0
            .checked_sub(other.0)
            .ok_or(EngineV2Error::TickOverflow)?;
        Self::new(raw)
    }
}

fn ensure_nonnegative(raw: i128) -> Result<i128, EngineV2Error> {
    if raw < 0 {
        Err(EngineV2Error::NegativeTick(raw))
    } else {
        Ok(raw)
    }
}

fn quantize_nonnegative_seconds(seconds: f64) -> Result<i128, EngineV2Error> {
    if !seconds.is_finite() || seconds < 0.0 {
        return Err(EngineV2Error::InvalidTime(seconds));
    }

    let scaled = seconds * TICKS_PER_SECOND as f64;
    if !scaled.is_finite() {
        return Err(EngineV2Error::TickOverflow);
    }

    let rounded = scaled.round();
    if rounded >= i128::MAX as f64 {
        return Err(EngineV2Error::TickOverflow);
    }

    Ok(rounded as i128)
}

#[cfg(test)]
#[path = "../tests/foundation/time.rs"]
mod tests;
