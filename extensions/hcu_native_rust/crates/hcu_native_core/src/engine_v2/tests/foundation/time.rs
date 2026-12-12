use super::*;

#[test]
fn tick_round_trip_and_checked_addition_are_canonical() {
    let one_us = DurationTick::from_seconds(1.0e-6).unwrap();

    assert_eq!(one_us.raw(), 1_000_000);
    assert_eq!(Tick::ZERO.checked_add(one_us).unwrap().to_seconds(), 1.0e-6);
    assert!(matches!(
        Tick::MAX.checked_add(DurationTick::new(1).unwrap()),
        Err(EngineV2Error::TickOverflow)
    ));
}

#[test]
fn conversion_rounds_once_to_the_nearest_picosecond() {
    assert_eq!(DurationTick::from_seconds(0.4e-12).unwrap().raw(), 0);
    assert_eq!(DurationTick::from_seconds(0.6e-12).unwrap().raw(), 1);
    assert_eq!(Tick::from_seconds(1.5e-12).unwrap().raw(), 2);
}

#[test]
fn invalid_or_negative_time_is_rejected() {
    for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -1.0e-12] {
        assert!(matches!(
            Tick::from_seconds(invalid),
            Err(EngineV2Error::InvalidTime(value)) if value.to_bits() == invalid.to_bits()
        ));
        assert!(matches!(
            DurationTick::from_seconds(invalid),
            Err(EngineV2Error::InvalidTime(value)) if value.to_bits() == invalid.to_bits()
        ));
    }

    assert!(matches!(
        Tick::from_seconds(f64::MAX),
        Err(EngineV2Error::TickOverflow)
    ));

    assert!(matches!(
        Tick::new(-1),
        Err(EngineV2Error::NegativeTick(-1))
    ));
    assert!(matches!(
        DurationTick::new(-1),
        Err(EngineV2Error::NegativeTick(-1))
    ));
}

#[test]
fn checked_time_arithmetic_rejects_underflow_and_overflow() {
    let one = DurationTick::new(1).unwrap();

    assert!(matches!(
        Tick::ZERO.checked_sub(one),
        Err(EngineV2Error::NegativeTick(-1))
    ));
    assert!(matches!(
        DurationTick::MAX.checked_add(one),
        Err(EngineV2Error::TickOverflow)
    ));
    assert!(matches!(
        DurationTick::ZERO.checked_sub(one),
        Err(EngineV2Error::NegativeTick(-1))
    ));
}

#[test]
fn ticks_and_durations_have_exact_total_ordering() {
    assert!(Tick::new(41).unwrap() < Tick::new(42).unwrap());
    assert!(DurationTick::new(41).unwrap() < DurationTick::new(42).unwrap());
}
