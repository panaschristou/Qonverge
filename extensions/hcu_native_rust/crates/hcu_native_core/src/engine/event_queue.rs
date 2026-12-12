use std::cmp::Ordering;
use std::collections::BinaryHeap;

use crate::engine::resource_state::QecWork;

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum EventKind {
    Arrival,
    Done,
    BatchDone,
    QecDone,
}

#[derive(Debug, Clone)]
pub struct Event {
    pub at_s: f64,
    pub seq: u64,
    pub kind: EventKind,
    pub job_id: i64,
    pub task_idx: Option<usize>,
    pub qec_work: Option<QecWork>,
    pub batch_entries: Vec<(i64, usize)>,
    pub resource_name: String,
}

impl Event {
    fn cmp_key(&self, other: &Self) -> Ordering {
        other
            .at_s
            .total_cmp(&self.at_s)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

impl PartialEq for Event {
    fn eq(&self, other: &Self) -> bool {
        self.at_s.to_bits() == other.at_s.to_bits() && self.seq == other.seq
    }
}

impl Eq for Event {}

impl PartialOrd for Event {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Event {
    fn cmp(&self, other: &Self) -> Ordering {
        self.cmp_key(other)
    }
}

#[derive(Debug, Default)]
pub struct EventQueue {
    events: BinaryHeap<Event>,
}

impl EventQueue {
    pub fn new() -> Self {
        Self {
            events: BinaryHeap::new(),
        }
    }

    pub fn push(&mut self, event: Event) {
        self.events.push(event);
    }

    pub fn pop_next(&mut self) -> Option<Event> {
        self.events.pop()
    }

    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(at_s: f64, seq: u64, kind: EventKind) -> Event {
        Event {
            at_s,
            seq,
            kind,
            job_id: seq as i64,
            task_idx: None,
            qec_work: None,
            batch_entries: Vec::new(),
            resource_name: String::new(),
        }
    }

    #[test]
    fn event_queue_pops_by_time_then_sequence() {
        let mut queue = EventQueue::new();
        queue.push(event(2.0, 0, EventKind::Done));
        queue.push(event(1.0, 2, EventKind::Done));
        queue.push(event(1.0, 1, EventKind::Arrival));

        let first = queue.pop_next().expect("first event");
        let second = queue.pop_next().expect("second event");
        let third = queue.pop_next().expect("third event");

        assert_eq!(
            (first.at_s, first.seq, first.kind),
            (1.0, 1, EventKind::Arrival)
        );
        assert_eq!(
            (second.at_s, second.seq, second.kind),
            (1.0, 2, EventKind::Done)
        );
        assert_eq!(
            (third.at_s, third.seq, third.kind),
            (2.0, 0, EventKind::Done)
        );
        assert!(queue.is_empty());
    }
}
