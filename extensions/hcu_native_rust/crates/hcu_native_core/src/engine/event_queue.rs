use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashSet};

use crate::engine::resource_state::QecWork;

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum EventKind {
    Arrival,
    Done,
    BatchDone,
    QecDone,
    DispatchWake,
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

#[derive(Clone, Debug, Default)]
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

    pub fn pop_next_if<F>(&mut self, predicate: F) -> Option<Event>
    where
        F: FnOnce(&Event) -> bool,
    {
        if self.events.peek().is_some_and(predicate) {
            self.events.pop()
        } else {
            None
        }
    }

    pub fn peek_next(&self) -> Option<&Event> {
        self.events.peek()
    }

    pub fn ordered_events(&self) -> Vec<Event> {
        let mut heap = self.events.clone();
        let mut out = Vec::with_capacity(heap.len());
        while let Some(event) = heap.pop() {
            out.push(event);
        }
        out
    }

    pub fn retain<F>(&mut self, predicate: F)
    where
        F: FnMut(&Event) -> bool,
    {
        self.events.retain(predicate);
    }

    pub fn remove_batch_entries(&mut self, task_keys: &HashSet<(i64, usize)>) {
        if task_keys.is_empty() {
            return;
        }
        let mut rebuilt = BinaryHeap::new();
        while let Some(mut event) = self.events.pop() {
            if matches!(event.kind, EventKind::BatchDone) {
                event
                    .batch_entries
                    .retain(|entry| !task_keys.contains(entry));
                if event.batch_entries.is_empty() {
                    continue;
                }
            }
            rebuilt.push(event);
        }
        self.events = rebuilt;
    }

    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    pub fn len(&self) -> usize {
        self.events.len()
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

    #[test]
    fn ordered_events_preserves_pop_order_without_mutating_queue() {
        let mut queue = EventQueue::new();
        queue.push(event(3.0, 0, EventKind::Done));
        queue.push(event(1.0, 2, EventKind::Done));
        queue.push(event(1.0, 1, EventKind::Arrival));

        let ordered = queue.ordered_events();
        assert_eq!(
            ordered
                .iter()
                .map(|ev| (ev.at_s, ev.seq, ev.kind))
                .collect::<Vec<_>>(),
            vec![
                (1.0, 1, EventKind::Arrival),
                (1.0, 2, EventKind::Done),
                (3.0, 0, EventKind::Done),
            ]
        );
        assert_eq!(queue.len(), 3);
        assert_eq!(queue.pop_next().expect("next").seq, 1);
    }

    #[test]
    fn pop_next_if_only_removes_matching_canonical_head() {
        let mut queue = EventQueue::new();
        queue.push(event(2.0, 1, EventKind::Done));
        queue.push(event(1.0, 2, EventKind::QecDone));
        queue.push(event(1.0, 3, EventKind::Done));

        assert!(queue.pop_next_if(|ev| ev.seq == 3).is_none());
        assert_eq!(queue.len(), 3);
        assert_eq!(queue.peek_next().expect("head still present").seq, 2);

        let matched = queue
            .pop_next_if(|ev| matches!(ev.kind, EventKind::QecDone))
            .expect("matching canonical head");
        assert_eq!(matched.seq, 2);
        assert_eq!(queue.len(), 2);
        assert_eq!(queue.pop_next().expect("next after match").seq, 3);
    }
}
