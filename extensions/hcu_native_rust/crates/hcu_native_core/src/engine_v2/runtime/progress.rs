use std::time::Instant;

const QEC_PROGRESS_EVERY_ENV: &str = "HYBRIDQC_QEC_PROGRESS_EVERY";

pub(super) struct ExecutionProgressReporter {
    every: u64,
    next: Option<u64>,
    committed_transitions: u64,
    started: Instant,
    emit: bool,
}

impl ExecutionProgressReporter {
    pub(super) fn from_env() -> Self {
        let every = std::env::var(QEC_PROGRESS_EVERY_ENV)
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            .unwrap_or(0);
        Self::new(every)
    }

    pub(super) fn silent_fork(&self) -> Self {
        Self {
            every: self.every,
            next: self.next,
            committed_transitions: self.committed_transitions,
            started: self.started,
            emit: false,
        }
    }

    pub(super) const fn emission_enabled(&self) -> bool {
        self.emit
    }

    pub(super) const fn set_emission_enabled(&mut self, emit: bool) {
        self.emit = emit;
    }

    fn new(every: u64) -> Self {
        Self::new_with_emission(every, true)
    }

    fn new_with_emission(every: u64, emit: bool) -> Self {
        Self {
            every,
            next: (every > 0).then_some(every),
            committed_transitions: 0,
            started: Instant::now(),
            emit,
        }
    }

    pub(super) fn observe(
        &mut self,
        execution: &'static str,
        logical_boundaries: u64,
        jobs_completed: usize,
        jobs_total: usize,
        simulated_time_s: f64,
    ) {
        let snapshot = self.next_snapshot(
            execution,
            logical_boundaries,
            jobs_completed,
            jobs_total,
            simulated_time_s,
        );
        if self.emit {
            if let Some(snapshot) = snapshot {
                eprintln!("{}", snapshot.render());
            }
        }
    }

    fn next_snapshot(
        &mut self,
        execution: &'static str,
        logical_boundaries: u64,
        jobs_completed: usize,
        jobs_total: usize,
        simulated_time_s: f64,
    ) -> Option<ProgressSnapshot> {
        let threshold = self.next?;
        self.committed_transitions = self.committed_transitions.saturating_add(1);
        if logical_boundaries < threshold {
            return None;
        }

        self.next = logical_boundaries
            .checked_div(self.every)
            .and_then(|multiple| multiple.checked_add(1))
            .and_then(|multiple| multiple.checked_mul(self.every));
        Some(ProgressSnapshot {
            execution,
            committed_transitions: self.committed_transitions,
            logical_boundaries,
            jobs_completed,
            jobs_total,
            simulated_time_s,
            wall_elapsed_s: self.started.elapsed().as_secs_f64(),
        })
    }
}

struct ProgressSnapshot {
    execution: &'static str,
    committed_transitions: u64,
    logical_boundaries: u64,
    jobs_completed: usize,
    jobs_total: usize,
    simulated_time_s: f64,
    wall_elapsed_s: f64,
}

impl ProgressSnapshot {
    fn render(&self) -> String {
        format!(
            concat!(
                "{{\"event\":\"native_progress\",",
                "\"execution\":\"{}\",",
                "\"committed_transitions\":{},",
                "\"logical_boundaries\":{},",
                "\"jobs_completed\":{},",
                "\"jobs_total\":{},",
                "\"simulated_time_s\":{:.9},",
                "\"wall_elapsed_s\":{:.3}}}"
            ),
            self.execution,
            self.committed_transitions,
            self.logical_boundaries,
            self.jobs_completed,
            self.jobs_total,
            self.simulated_time_s,
            self.wall_elapsed_s,
        )
    }
}

#[cfg(test)]
#[path = "../tests/runtime/progress.rs"]
mod tests;
