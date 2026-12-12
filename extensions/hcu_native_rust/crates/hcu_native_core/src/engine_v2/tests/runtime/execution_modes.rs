use super::ExecutionMode;

#[test]
fn execution_selection_is_explicit() {
    assert_eq!(
        ExecutionMode::parse("microstep").unwrap(),
        ExecutionMode::Microstep
    );
    assert!(ExecutionMode::parse("unknown").is_err());
}
