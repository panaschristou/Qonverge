use std::sync::{Arc, Barrier};

use super::*;

#[test]
fn ordered_evaluation_preserves_input_order_across_workers() {
    let pool = ThreadPoolBuilder::new().num_threads(4).build().unwrap();
    let barrier = Arc::new(Barrier::new(4));
    let values = pool.install(|| {
        evaluate_ordered(&[3_u64, 1, 4, 2], |value| {
            barrier.wait();
            value * 10
        })
    });

    assert_eq!(values, vec![30, 10, 40, 20]);
}

#[test]
fn disabled_executor_runs_the_serial_strategy() {
    let executor = ParallelDomainExecutor::new(false).unwrap();

    assert!(!executor.enabled());
    assert!(!executor.install(|parallel| parallel));
}
