// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Timestamp-indexed operations grouped by recorder thread.

use std::collections::{BTreeMap, HashMap};
use std::ops::RangeInclusive;

use seismograph::recorder::event::{Event, EventKind, EventTimestamp, Events};

/// Stable position of one event within a thread timeline.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Occurrence {
    timestamp: EventTimestamp,
    sequence: u64,
}

impl Occurrence {
    const fn new(timestamp: EventTimestamp, sequence: u64) -> Self {
        Self { timestamp, sequence }
    }

    /// Returns the event timestamp.
    #[must_use]
    pub const fn timestamp(self) -> EventTimestamp {
        self.timestamp
    }

    /// Returns the event sequence assigned by the recorder thread.
    #[must_use]
    pub const fn sequence(self) -> u64 {
        self.sequence
    }
}

/// One retained operation in a thread timeline.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Operation {
    occurrence: Occurrence,
    event: Event,
}

impl Operation {
    /// Returns the operation position.
    #[must_use]
    pub const fn occurrence(&self) -> Occurrence {
        self.occurrence
    }

    /// Returns the operation kind.
    #[must_use]
    pub const fn kind(&self) -> EventKind {
        self.event.kind
    }

    /// Returns the retained recorder event.
    #[must_use]
    pub const fn event(&self) -> &Event {
        &self.event
    }
}

/// Logical operations and indexes for one recorder thread.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Thread {
    id: u64,
    name: String,
    total_events: u64,
    lost_events: u64,
    operations: BTreeMap<Occurrence, Operation>,
    occurrences_by_kind: HashMap<EventKind, Vec<Occurrence>>,
}

impl Thread {
    /// Returns the process-monotonic thread identifier.
    #[must_use]
    pub const fn id(&self) -> u64 {
        self.id
    }

    /// Returns the retained thread name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the total number of events emitted by the thread.
    #[must_use]
    pub const fn total_events(&self) -> u64 {
        self.total_events
    }

    /// Returns the number of overwritten events.
    #[must_use]
    pub const fn lost_events(&self) -> u64 {
        self.lost_events
    }

    /// Returns all retained operations in timestamp and sequence order.
    #[must_use]
    pub fn operations(&self) -> impl ExactSizeIterator<Item = &Operation> {
        self.operations.values()
    }

    /// Finds one operation by its stable occurrence.
    #[must_use]
    pub fn operation(&self, occurrence: Occurrence) -> Option<&Operation> {
        self.operations.get(&occurrence)
    }

    /// Returns operations whose timestamps are within the inclusive interval.
    pub fn operations_between(&self, interval: RangeInclusive<EventTimestamp>) -> impl Iterator<Item = &Operation> {
        let start = Occurrence::new(*interval.start(), 0);
        let end = Occurrence::new(*interval.end(), u64::MAX);
        self.operations.range(start..=end).map(|(_, operation)| operation)
    }

    /// Returns ordered occurrences of one operation kind.
    #[must_use]
    pub fn occurrences(&self, kind: EventKind) -> &[Occurrence] {
        self.occurrences_by_kind.get(&kind).map_or(&[], Vec::as_slice)
    }
}

/// Thread models indexed by process-monotonic thread identifier.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Threads {
    by_id: BTreeMap<u64, Thread>,
}

impl Threads {
    /// Builds thread indexes from retained events.
    #[must_use]
    pub fn from_events(events: &Events) -> Self {
        let mut by_id = events
            .threads
            .iter()
            .map(|thread| {
                (
                    thread.thread_id.get(),
                    Thread {
                        id: thread.thread_id.get(),
                        name: thread.name.clone(),
                        total_events: thread.total_events,
                        lost_events: thread.lost_events,
                        operations: BTreeMap::new(),
                        occurrences_by_kind: HashMap::new(),
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        for event in &events.events {
            let thread = by_id.entry(event.thread_id.get()).or_insert_with(|| Thread {
                id: event.thread_id.get(),
                ..Thread::default()
            });
            let occurrence = Occurrence::new(event.timestamp, event.sequence.get());
            thread.occurrences_by_kind.entry(event.kind).or_default().push(occurrence);
            thread.operations.insert(
                occurrence,
                Operation {
                    occurrence,
                    event: event.clone(),
                },
            );
        }
        Self { by_id }
    }

    /// Returns the thread with the specified process-monotonic identifier.
    #[must_use]
    pub fn get(&self, id: u64) -> Option<&Thread> {
        self.by_id.get(&id)
    }

    /// Returns all threads in identifier order.
    #[must_use]
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &Thread> {
        self.by_id.values()
    }
}

#[cfg(test)]
mod tests {
    use seismograph::recorder::event::{EventPayload, EventSequence, ObjectId};
    use seismograph::recorder::thread::{ThreadId, ThreadLog};

    use super::*;

    fn event(timestamp: u64, sequence: u64, kind: EventKind) -> Event {
        Event {
            thread_id: ThreadId::new(1),
            sequence: EventSequence::new(sequence),
            timestamp: EventTimestamp::from_ticks(timestamp),
            kind,
            payload: EventPayload::Object(ObjectId::new(7)),
            call_stack: Vec::new(),
        }
    }

    #[test]
    fn thread_operations_are_timestamp_indexed_and_range_queryable() {
        let events = Events {
            threads: vec![ThreadLog {
                thread_id: ThreadId::new(1),
                total_events: 3,
                name: "worker".into(),
                ..ThreadLog::default()
            }],
            events: vec![
                event(30, 3, EventKind::MutexRelease),
                event(10, 1, EventKind::MutexAccess),
                event(20, 2, EventKind::MutexContention),
            ],
            ..Events::default()
        };

        let threads = Threads::from_events(&events);
        let thread = threads.get(1).unwrap();
        assert_eq!(thread.name(), "worker");
        assert_eq!(
            thread
                .operations()
                .map(|operation| operation.occurrence().timestamp().ticks())
                .collect::<Vec<_>>(),
            [10, 20, 30]
        );
        assert_eq!(
            thread
                .operations_between(EventTimestamp::from_ticks(15)..=EventTimestamp::from_ticks(25))
                .map(Operation::kind)
                .collect::<Vec<_>>(),
            [EventKind::MutexContention]
        );
        assert_eq!(thread.occurrences(EventKind::MutexAccess)[0].sequence(), 1);
    }
}
