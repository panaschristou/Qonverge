//! Construction of canonical scheduler state from validated lowered IR.

use crate::engine_v2::foundation::{EngineV2Error, SequenceId};
use crate::engine_v2::ir::LoweredProgram;
use crate::engine_v2::qec::QecStore;

use super::{EventPayload, ScheduledEvent, SchedulerState};

impl LoweredProgram {
    pub fn initial_arrival_events(&self) -> Result<Vec<ScheduledEvent>, EngineV2Error> {
        self.validate()?;
        self.arrivals
            .iter()
            .enumerate()
            .map(|(sequence, arrival)| {
                let sequence = u64::try_from(sequence)
                    .map_err(|_| EngineV2Error::IdentityOverflow("arrival event sequence"))?;
                Ok(ScheduledEvent::new(
                    arrival.at,
                    SequenceId(sequence),
                    EventPayload::Arrive(arrival.job),
                ))
            })
            .collect()
    }

    pub fn into_scheduler_state(
        self,
        random_seed_authority: u64,
    ) -> Result<SchedulerState, EngineV2Error> {
        let events = self.initial_arrival_events()?;
        let next_sequence = SequenceId(
            u64::try_from(events.len())
                .map_err(|_| EngineV2Error::IdentityOverflow("arrival event sequence"))?,
        );
        let Self {
            program,
            planning_authority,
            resources,
            ..
        } = self;
        let qec = QecStore::from_program(&program)?;
        let mut state = SchedulerState {
            random_seed_authority,
            program,
            qec,
            planning_authority,
            resources,
            next_sequence,
            ..SchedulerState::default()
        };
        for event in events {
            state.events.push(event);
        }
        state.rebuild_scalar_sequence_occupancy()?;
        Ok(state)
    }
}
