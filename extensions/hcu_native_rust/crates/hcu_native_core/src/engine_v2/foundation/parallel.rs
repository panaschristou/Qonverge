use std::env;

use rayon::iter::{IntoParallelRefIterator, ParallelIterator};
use rayon::{ThreadPool, ThreadPoolBuilder};

use super::EngineV2Error;

const THREAD_ENV: &str = "HYBRIDQC_V2_PARALLEL_THREADS";

pub(crate) struct ParallelDomainExecutor {
    pool: Option<ThreadPool>,
}

impl ParallelDomainExecutor {
    pub(crate) fn new(enabled: bool) -> Result<Self, EngineV2Error> {
        let pool = enabled
            .then(configured_thread_count)
            .transpose()?
            .map(|threads| {
                ThreadPoolBuilder::new()
                    .num_threads(threads)
                    .thread_name(|index| format!("hybridqc-domain-{index}"))
                    .build()
                    .map_err(|error| {
                        EngineV2Error::ModelValidation(format!(
                            "could not construct deterministic parallel-domain pool: {error}"
                        ))
                    })
            })
            .transpose()?;
        Ok(Self { pool })
    }

    #[cfg(test)]
    pub(crate) const fn enabled(&self) -> bool {
        self.pool.is_some()
    }

    pub(crate) fn install<R: Send>(&self, operation: impl FnOnce(bool) -> R + Send) -> R {
        match &self.pool {
            Some(pool) => pool.install(|| operation(true)),
            None => operation(false),
        }
    }
}

pub(crate) fn evaluate_ordered<T, R>(
    inputs: &[T],
    evaluate: impl Fn(&T) -> R + Sync + Send,
) -> Vec<R>
where
    T: Sync,
    R: Send,
{
    inputs.par_iter().map(evaluate).collect()
}

fn configured_thread_count() -> Result<usize, EngineV2Error> {
    let Some(raw) = env::var_os(THREAD_ENV) else {
        return Ok(std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1));
    };
    let raw = raw.into_string().map_err(|_| {
        EngineV2Error::ModelValidation(format!("{THREAD_ENV} must contain UTF-8 digits"))
    })?;
    let threads = raw.parse::<usize>().map_err(|_| {
        EngineV2Error::ModelValidation(format!(
            "{THREAD_ENV} must be a positive integer, got {raw:?}"
        ))
    })?;
    if threads == 0 {
        return Err(EngineV2Error::ModelValidation(format!(
            "{THREAD_ENV} must be greater than zero"
        )));
    }
    Ok(threads)
}

#[cfg(test)]
#[path = "../tests/runtime/parallel.rs"]
mod tests;
