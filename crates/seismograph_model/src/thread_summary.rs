// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![expect(missing_docs, reason = "event-derived thread summary records retain stable field names")]

//! Rich thread operations, participants, objects, and stack summaries.

#[cfg(test)]
use std::collections::BTreeMap;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock};

use seismograph::recorder::event::EventKind;

use crate::allocation_identities::Identities;
use crate::operation::ThreadOperationKind;
use crate::stack::{AllocationStackFilter, hotspot_stack, primitive_stack};

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ThreadSnapshot {
    pub threads: Vec<ThreadSummary>,
    pub hidden_internal_threads: usize,
}

impl ThreadSnapshot {
    /// Builds thread summaries and reconstructs allocation identities.
    #[must_use]
    pub fn from_events(
        decoded: &seismograph::recorder::event::Events,
        addresses: &[seismograph_rallocator::callers::AddressLookup],
    ) -> Self {
        let identities = crate::allocation_identities::for_capture(decoded);
        Self::from_events_with_identities(decoded, addresses, identities.as_ref())
    }

    #[must_use]
    pub fn from_events_with_identities(
        decoded: &seismograph::recorder::event::Events,
        addresses: &[seismograph_rallocator::callers::AddressLookup],
        identities: Option<&Identities>,
    ) -> Self {
        static OPERATIONS: LazyLock<HashMap<EventKind, usize>> = LazyLock::new(|| {
            ThreadOperationKind::ALL
                .into_iter()
                .enumerate()
                .map(|(index, kind)| (kind.event_kind(), index))
                .collect()
        });
        let operations_by_kind = &*OPERATIONS;
        let hidden_internal_thread_ids = decoded
            .threads
            .iter()
            .filter(|thread| thread.name.starts_with("seismograph-monitor"))
            .map(|thread| thread.thread_id)
            .collect::<HashSet<_>>();
        let mut threads = decoded
            .threads
            .iter()
            .filter(|thread| !hidden_internal_thread_ids.contains(&thread.thread_id))
            .map(|thread| {
                let mut summary = empty_thread_summary(thread.thread_id.get());
                summary.name.clone_from(&thread.name);
                summary.total_events = thread.total_events;
                summary.lost_events = thread.lost_events;
                (summary.thread_id, summary)
            })
            .collect::<HashMap<_, _>>();
        let mut objects = Vec::new();
        for event in &decoded.events {
            if hidden_internal_thread_ids.contains(&event.thread_id) {
                continue;
            }
            let id = event.thread_id.get();
            let thread = threads.entry(id).or_insert_with(|| empty_thread_summary(id));
            thread.retained_events += 1;
            if let Some(&operation) = operations_by_kind.get(&event.kind) {
                thread.operations[operation].events += 1;
                if let Some(object) = event.object_id() {
                    objects.push(ThreadObjectEvent {
                        object_id: identities
                            .and_then(|identities| identities.get(&(event.thread_id.get(), event.sequence.get())))
                            .copied()
                            .unwrap_or_else(|| object.get()),
                        event,
                    });
                }
            }
        }
        // A flat index replaces per-object vectors and per-thread object maps. Cache the
        // object ID beside the reference so sorting does not chase the full event payload.
        objects.sort_unstable_by(|left, right| {
            left.object_id
                .cmp(&right.object_id)
                .then_with(|| left.event.thread_id.get().cmp(&right.event.thread_id.get()))
                .then_with(|| operations_by_kind[&left.event.kind].cmp(&operations_by_kind[&right.event.kind]))
        });
        let mut stacks = ThreadStacks::new(addresses);
        let relations = accumulate_thread_objects(&objects, &mut threads, operations_by_kind, &mut stacks);
        for ((thread_id, operation, _), mut participant) in relations {
            participant.objects.sort_unstable_by(|left, right| {
                right
                    .hotness()
                    .cmp(&left.hotness())
                    .then_with(|| right.related_events.cmp(&left.related_events))
                    .then_with(|| left.object_id.cmp(&right.object_id))
            });
            threads
                .get_mut(&thread_id)
                .unwrap_or_else(|| unreachable!("relations only refer to indexed threads"))
                .operations[operation]
                .participants
                .push(participant);
        }
        let mut threads = threads
            .into_values()
            .map(|mut thread| {
                thread.total_events = thread.total_events.max(thread.retained_events);
                for operation in &mut thread.operations {
                    operation.participants.sort_unstable_by_key(|participant| participant.thread_id);
                }
                thread.operations.retain(|operation| operation.events != 0);
                thread
            })
            .collect::<Vec<_>>();
        threads.sort_unstable_by_key(|thread| {
            (
                std::cmp::Reverse(thread.retained_events),
                std::cmp::Reverse(thread.lost_events),
                thread.thread_id,
            )
        });
        Self {
            threads,
            hidden_internal_threads: hidden_internal_thread_ids.len(),
        }
    }

    #[cfg(test)]
    fn from_events_reference(
        decoded: &seismograph::recorder::event::Events,
        addresses: &[seismograph_rallocator::callers::AddressLookup],
    ) -> Self {
        #[derive(Default)]
        struct Metadata {
            name: String,
            total_events: u64,
            lost_events: u64,
        }

        let mut stacks = ThreadStacks::new(addresses);
        let hidden_internal_thread_ids = decoded
            .threads
            .iter()
            .filter(|thread| thread.name.starts_with("seismograph-monitor"))
            .map(|thread| thread.thread_id)
            .collect::<HashSet<_>>();
        let mut metadata = decoded
            .threads
            .iter()
            .filter(|thread| !hidden_internal_thread_ids.contains(&thread.thread_id))
            .map(|thread| {
                (
                    thread.thread_id.get(),
                    Metadata {
                        name: thread.name.clone(),
                        total_events: thread.total_events,
                        lost_events: thread.lost_events,
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        let mut events_by_thread = HashMap::<u64, Vec<&seismograph::recorder::event::Event>>::new();
        let mut events_by_object = HashMap::<u64, Vec<&seismograph::recorder::event::Event>>::new();
        for event in &decoded.events {
            if hidden_internal_thread_ids.contains(&event.thread_id) {
                continue;
            }
            metadata.entry(event.thread_id.get()).or_default();
            events_by_thread.entry(event.thread_id.get()).or_default().push(event);
            if let Some(object_id) = event.object_id() {
                events_by_object.entry(object_id.get()).or_default().push(event);
            }
        }
        let mut threads = metadata
            .into_iter()
            .map(|(thread_id, metadata)| {
                let events = events_by_thread.get(&thread_id).map_or(&[][..], Vec::as_slice);
                let retained_events = u64::try_from(events.len()).unwrap_or(u64::MAX);
                let operations = ThreadOperationKind::ALL
                    .into_iter()
                    .map(|kind| ThreadOperation::from_events(kind, events, &events_by_object, &decoded.threads, &mut stacks))
                    .filter(|operation| operation.events != 0)
                    .collect();
                ThreadSummary {
                    thread_id,
                    name: metadata.name,
                    total_events: metadata.total_events.max(retained_events),
                    retained_events,
                    lost_events: metadata.lost_events,
                    operations,
                }
            })
            .collect::<Vec<_>>();
        threads.sort_unstable_by_key(|thread| {
            (
                std::cmp::Reverse(thread.retained_events),
                std::cmp::Reverse(thread.lost_events),
                thread.thread_id,
            )
        });
        Self {
            threads,
            hidden_internal_threads: hidden_internal_thread_ids.len(),
        }
    }
}

fn empty_thread_summary(thread_id: u64) -> ThreadSummary {
    ThreadSummary {
        thread_id,
        name: String::new(),
        total_events: 0,
        retained_events: 0,
        lost_events: 0,
        operations: ThreadOperationKind::ALL
            .into_iter()
            .map(|kind| ThreadOperation {
                kind,
                events: 0,
                objects: 0,
                participants: Vec::new(),
            })
            .collect(),
    }
}

struct ThreadObjectEvent<'a> {
    object_id: u64,
    event: &'a seismograph::recorder::event::Event,
}

fn accumulate_thread_objects<'a>(
    objects: &[ThreadObjectEvent<'a>],
    threads: &mut HashMap<u64, ThreadSummary>,
    operations_by_kind: &HashMap<EventKind, usize>,
    stacks: &mut ThreadStacks<'a>,
) -> HashMap<(u64, usize, u64), ThreadParticipant> {
    let mut relations = HashMap::<(u64, usize, u64), ThreadParticipant>::new();
    for object in objects.chunk_by(|left, right| left.object_id == right.object_id) {
        for selected in object.chunk_by(|left, right| left.event.thread_id == right.event.thread_id && left.event.kind == right.event.kind)
        {
            let first = &selected[0];
            let thread_id = first.event.thread_id.get();
            let operation = *operations_by_kind
                .get(&first.event.kind)
                .expect("the index includes every operation used to collect objects");
            let kind = ThreadOperationKind::ALL[operation];
            threads
                .get_mut(&thread_id)
                .unwrap_or_else(|| unreachable!("all event threads were indexed"))
                .operations[operation]
                .objects += 1;
            let mut selected_stacks = None;
            for related in object.chunk_by(|left, right| left.event.thread_id == right.event.thread_id) {
                let participant_id = related[0].event.thread_id.get();
                let related_events = related
                    .iter()
                    .filter(|event| kind.is_related(event.event.kind))
                    .map(|event| event.event);
                let count = u64::try_from(related_events.clone().count()).unwrap_or(u64::MAX);
                if count == 0 {
                    continue;
                }
                let selected_stacks =
                    selected_stacks.get_or_insert_with(|| thread_stacks(selected.iter().map(|event| event.event), kind, stacks));
                let participant = relations
                    .entry((thread_id, operation, participant_id))
                    .or_insert_with(|| ThreadParticipant {
                        thread_id: participant_id,
                        name: threads.get(&participant_id).map_or_else(String::new, |thread| thread.name.clone()),
                        events: 0,
                        objects: Vec::new(),
                    });
                participant.events = participant.events.saturating_add(count);
                participant.objects.push(ThreadObject {
                    object_id: first.object_id,
                    selected_events: u64::try_from(selected.len()).unwrap_or(u64::MAX),
                    related_events: count,
                    selected_stacks: selected_stacks.clone(),
                    related_stacks: thread_stacks(related_events, kind, stacks),
                });
            }
        }
    }
    relations
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ThreadSummary {
    pub thread_id: u64,
    pub name: String,
    pub total_events: u64,
    pub retained_events: u64,
    pub lost_events: u64,
    pub operations: Vec<ThreadOperation>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ThreadOperation {
    pub kind: ThreadOperationKind,
    pub events: u64,
    pub objects: u64,
    pub participants: Vec<ThreadParticipant>,
}

impl ThreadOperation {
    #[cfg(test)]
    fn from_events<'a>(
        kind: ThreadOperationKind,
        events: &[&'a seismograph::recorder::event::Event],
        events_by_object: &HashMap<u64, Vec<&'a seismograph::recorder::event::Event>>,
        thread_logs: &[seismograph::recorder::thread::ThreadLog],
        stacks: &mut ThreadStacks<'a>,
    ) -> Self {
        #[derive(Default)]
        struct ParticipantTotal<'a> {
            objects: BTreeMap<u64, Vec<&'a seismograph::recorder::event::Event>>,
            events: u64,
        }

        let matching = events
            .iter()
            .copied()
            .filter(|event| event.kind == kind.event_kind())
            .collect::<Vec<_>>();
        let mut selected_by_object = HashMap::<u64, Vec<&seismograph::recorder::event::Event>>::new();
        for event in &matching {
            if let Some(object_id) = event.object_id() {
                selected_by_object.entry(object_id.get()).or_default().push(event);
            }
        }
        let mut totals = BTreeMap::<u64, ParticipantTotal<'_>>::new();
        for object_id in selected_by_object.keys() {
            for event in events_by_object.get(object_id).into_iter().flatten() {
                let participant_id = event.thread_id.get();
                if !kind.is_related(event.kind) {
                    continue;
                }
                let total = totals.entry(participant_id).or_default();
                total.objects.entry(*object_id).or_default().push(*event);
                total.events = total.events.saturating_add(1);
            }
        }
        let participants = totals
            .into_iter()
            .map(|(participant_id, total)| {
                let mut participant_objects = total
                    .objects
                    .into_iter()
                    .map(|(object_id, related_events)| {
                        let selected_events = selected_by_object.get(&object_id).map_or(&[][..], Vec::as_slice);
                        ThreadObject::from_events(kind, object_id, selected_events, &related_events, stacks)
                    })
                    .collect::<Vec<_>>();
                participant_objects.sort_unstable_by(|left, right| {
                    right
                        .hotness()
                        .cmp(&left.hotness())
                        .then_with(|| right.related_events.cmp(&left.related_events))
                        .then_with(|| left.object_id.cmp(&right.object_id))
                });
                ThreadParticipant {
                    thread_id: participant_id,
                    name: thread_logs
                        .iter()
                        .find(|thread| thread.thread_id.get() == participant_id)
                        .map_or_else(String::new, |thread| thread.name.clone()),
                    events: total.events,
                    objects: participant_objects,
                }
            })
            .collect();
        Self {
            kind,
            events: u64::try_from(matching.len()).unwrap_or(u64::MAX),
            objects: u64::try_from(selected_by_object.len()).unwrap_or(u64::MAX),
            participants,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ThreadParticipant {
    pub thread_id: u64,
    pub name: String,
    pub events: u64,
    pub objects: Vec<ThreadObject>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ThreadObject {
    pub object_id: u64,
    pub selected_events: u64,
    pub related_events: u64,
    selected_stacks: ThreadStackSet,
    related_stacks: ThreadStackSet,
}

impl ThreadObject {
    /// Creates an object relationship from prebuilt stack summaries.
    #[must_use]
    pub fn new(
        object_id: u64,
        selected_events: u64,
        related_events: u64,
        selected_stacks: Vec<ThreadStack>,
        related_stacks: Vec<ThreadStack>,
    ) -> Self {
        Self {
            object_id,
            selected_events,
            related_events,
            selected_stacks: selected_stacks.into(),
            related_stacks: related_stacks.into(),
        }
    }

    #[cfg(test)]
    fn from_events<'a>(
        kind: ThreadOperationKind,
        object_id: u64,
        selected_events: &[&'a seismograph::recorder::event::Event],
        related_events: &[&'a seismograph::recorder::event::Event],
        stacks: &mut ThreadStacks<'a>,
    ) -> Self {
        Self {
            object_id,
            selected_events: u64::try_from(selected_events.len()).unwrap_or(u64::MAX),
            related_events: u64::try_from(related_events.len()).unwrap_or(u64::MAX),
            selected_stacks: thread_stacks(selected_events.iter().copied(), kind, stacks),
            related_stacks: thread_stacks(related_events.iter().copied(), kind, stacks),
        }
    }

    #[must_use]
    pub const fn hotness(&self) -> u64 {
        self.selected_events.saturating_add(self.related_events)
    }

    #[must_use]
    pub fn selected_stack(&self) -> Option<&ThreadStack> {
        self.selected_stacks.first()
    }

    #[must_use]
    pub fn related_stack(&self) -> Option<&ThreadStack> {
        self.related_stacks.first()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ThreadStack {
    pub count: u64,
    frames: Arc<ThreadFrames>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ThreadFrames {
    application: Vec<String>,
    complete: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ThreadStackSet {
    Empty,
    One(ThreadStack),
    Many(Vec<ThreadStack>),
}

impl ThreadStackSet {
    fn first(&self) -> Option<&ThreadStack> {
        match self {
            Self::Empty => None,
            Self::One(stack) => Some(stack),
            Self::Many(stacks) => stacks.first(),
        }
    }
}

impl From<Vec<ThreadStack>> for ThreadStackSet {
    fn from(mut stacks: Vec<ThreadStack>) -> Self {
        match stacks.len() {
            0 => Self::Empty,
            1 => Self::One(stacks.remove(0)),
            _ => Self::Many(stacks),
        }
    }
}

impl ThreadStack {
    /// Creates a stack summary.
    #[must_use]
    pub fn new(count: u64, application: Vec<String>, complete: Vec<String>) -> Self {
        Self {
            count,
            frames: Arc::new(ThreadFrames { application, complete }),
        }
    }

    #[must_use]
    pub fn stack(&self, filter: AllocationStackFilter) -> &[String] {
        match filter {
            AllocationStackFilter::Application => &self.frames.application,
            AllocationStackFilter::All => &self.frames.complete,
        }
    }
}

/// Resolves each distinct stack once, even when millions of objects share it.
struct ThreadStacks<'a> {
    lookups: HashMap<u64, &'a seismograph_rallocator::callers::AddressLookup>,
    allocation: HashMap<&'a [seismograph::recorder::event::Address], ThreadStack>,
    primitive: HashMap<&'a [seismograph::recorder::event::Address], ThreadStack>,
}

impl<'a> ThreadStacks<'a> {
    fn new(addresses: &'a [seismograph_rallocator::callers::AddressLookup]) -> Self {
        Self {
            lookups: addresses.iter().map(|lookup| (lookup.address, lookup)).collect(),
            allocation: HashMap::new(),
            primitive: HashMap::new(),
        }
    }

    fn get(&mut self, addresses: &'a [seismograph::recorder::event::Address], kind: ThreadOperationKind, count: u64) -> ThreadStack {
        let cache = if kind.is_allocation() {
            &mut self.allocation
        } else {
            &mut self.primitive
        };
        let stack = cache.entry(addresses).or_insert_with(|| {
            let addresses = addresses.iter().map(|address| address.get()).collect::<Vec<_>>();
            let format = |filter| {
                if kind.is_allocation() {
                    hotspot_stack(&addresses, &self.lookups, filter)
                } else {
                    primitive_stack(&addresses, &self.lookups, filter)
                }
            };
            ThreadStack {
                count: 0,
                frames: Arc::new(ThreadFrames {
                    application: format(AllocationStackFilter::Application),
                    complete: format(AllocationStackFilter::All),
                }),
            }
        });
        ThreadStack { count, ..stack.clone() }
    }
}

fn thread_stacks<'a>(
    events: impl Iterator<Item = &'a seismograph::recorder::event::Event>,
    kind: ThreadOperationKind,
    cache: &mut ThreadStacks<'a>,
) -> ThreadStackSet {
    let mut events = events;
    let Some(first) = events.next() else {
        return ThreadStackSet::Empty;
    };
    let mut count = 1;
    let second = loop {
        let Some(event) = events.next() else {
            return ThreadStackSet::One(cache.get(&first.call_stack, kind, count));
        };
        if event.call_stack != first.call_stack {
            break event;
        }
        count += 1;
    };
    let mut totals = HashMap::<&[seismograph::recorder::event::Address], u64>::new();
    totals.insert(&first.call_stack, count);
    totals.insert(&second.call_stack, 1);
    for event in events {
        *totals.entry(&event.call_stack).or_default() += 1;
    }
    let mut stacks = totals
        .into_iter()
        .map(|(addresses, count)| cache.get(addresses, kind, count))
        .collect::<Vec<_>>();
    stacks.sort_unstable_by_key(|stack| std::cmp::Reverse(stack.count));
    stacks.into()
}

#[cfg(test)]
mod tests {
    use seismograph::recorder::event::{Address, Event, EventPayload, EventSequence, EventTimestamp, Events, ObjectId};
    use seismograph::recorder::thread::{ThreadId, ThreadLog};

    use super::*;

    #[test]
    #[cfg_attr(miri, ignore = "quadratic differential stress test requires native execution")]
    fn object_index_matches_reference_for_every_operation_and_event_order() {
        let mut events = Vec::new();
        for object in 1..=16 {
            for thread in 1..=4 {
                for (index, kind) in ThreadOperationKind::ALL.into_iter().enumerate() {
                    for repetition in 0..=(index % 3) {
                        events.push(Event {
                            thread_id: ThreadId::new(thread),
                            sequence: EventSequence::new(u64::try_from(events.len()).unwrap()),
                            timestamp: EventTimestamp::from_ticks(1),
                            kind: kind.event_kind(),
                            payload: EventPayload::Object(ObjectId::new(object)),
                            call_stack: vec![Address::new(0x1000 + u64::try_from(repetition % 2).unwrap())],
                        });
                    }
                }
            }
        }
        let mut decoded = Events {
            events,
            threads: vec![ThreadLog {
                thread_id: ThreadId::new(99),
                name: "empty thread".into(),
                total_events: 12,
                lost_events: 5,
            }],
            ..Events::default()
        };
        let canonical = |mut snapshot: ThreadSnapshot| {
            for object in snapshot
                .threads
                .iter_mut()
                .flat_map(|thread| &mut thread.operations)
                .flat_map(|operation| &mut operation.participants)
                .flat_map(|participant| &mut participant.objects)
            {
                for stacks in [&mut object.selected_stacks, &mut object.related_stacks] {
                    if let ThreadStackSet::Many(stacks) = stacks {
                        stacks.sort_unstable_by(|left, right| {
                            left.count
                                .cmp(&right.count)
                                .then_with(|| left.frames.complete.cmp(&right.frames.complete))
                        });
                    }
                }
            }
            snapshot
        };
        for _ in 0..2 {
            assert_eq!(
                canonical(ThreadSnapshot::from_events(&decoded, &[])),
                canonical(ThreadSnapshot::from_events_reference(&decoded, &[])),
            );
            decoded.events.reverse();
        }
    }
}
