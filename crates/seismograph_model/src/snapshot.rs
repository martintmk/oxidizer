// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Complete logical model for one retained Seismograph event snapshot.

use seismograph::recorder::event::Events;
use seismograph_rallocator::callers::AddressLookup;

use crate::allocations::AllocationSnapshot;
use crate::cache::CacheSnapshot;
use crate::io::IoSnapshot;
use crate::primitives::PrimitiveSnapshot;
use crate::runtime::RuntimeSnapshot;
use crate::task_events::TaskEventsSnapshot;
use crate::thread_summary::ThreadSnapshot;
use crate::threads::Threads;

/// Logical relationships and indexes built from one retained event snapshot.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Snapshot {
    runtime: RuntimeSnapshot,
    threads: Threads,
    task_events: TaskEventsSnapshot,
    io: IoSnapshot,
    cache: CacheSnapshot,
    primitives: PrimitiveSnapshot,
    allocations: Option<AllocationSnapshot>,
    thread_summary: ThreadSnapshot,
}

impl Snapshot {
    /// Creates a logical snapshot from prebuilt model components.
    #[must_use]
    pub fn from_models(runtime: RuntimeSnapshot, threads: Threads, task_events: TaskEventsSnapshot) -> Self {
        Self::from_parts(
            runtime,
            threads,
            task_events,
            PrimitiveSnapshot::default(),
            IoSnapshot::default(),
            CacheSnapshot::default(),
        )
    }

    /// Creates a logical snapshot from every prebuilt model component.
    #[must_use]
    pub fn from_parts(
        runtime: RuntimeSnapshot,
        threads: Threads,
        task_events: TaskEventsSnapshot,
        primitives: PrimitiveSnapshot,
        io: IoSnapshot,
        cache: CacheSnapshot,
    ) -> Self {
        Self {
            runtime,
            threads,
            task_events,
            io,
            cache,
            primitives,
            allocations: None,
            thread_summary: ThreadSnapshot::default(),
        }
    }

    /// Builds the logical model from retained events and optional runtime source data.
    #[must_use]
    pub fn from_events(
        events: &Events,
        runtime_source: Option<&seismograph_runtime::snapshot::Snapshot>,
        addresses: &[AddressLookup],
    ) -> Self {
        let identities = crate::allocation_identities::for_capture(events);
        let task_events = TaskEventsSnapshot::from_events_with_identities(events, addresses, runtime_source, identities.as_ref());
        Self::from_events_with_task_events(events, runtime_source, addresses, task_events, identities.as_ref())
    }

    /// Builds the logical model with task attribution that was already computed.
    #[must_use]
    pub fn from_events_with_task_events(
        events: &Events,
        runtime_source: Option<&seismograph_runtime::snapshot::Snapshot>,
        addresses: &[AddressLookup],
        task_events: TaskEventsSnapshot,
        identities: Option<&crate::allocation_identities::Identities>,
    ) -> Self {
        let mut runtime = RuntimeSnapshot::from_events(events, runtime_source, addresses);
        for task in runtime.workers.iter_mut().flat_map(|worker| &mut worker.tasks) {
            task.operations = task_events
                .tasks
                .get(&(task.runtime_id, task.task_id))
                .map_or(0, |events| events.inferred_events);
        }
        Self {
            runtime,
            threads: Threads::from_events(events),
            task_events,
            io: IoSnapshot::from_events(events),
            cache: CacheSnapshot::from_events(events),
            primitives: PrimitiveSnapshot::from_events(events.total_events, events.lost_events, &events.events, addresses),
            allocations: None,
            thread_summary: ThreadSnapshot::from_events_with_identities(events, addresses, identities),
        }
    }

    /// Returns the runtime, worker, and task model.
    #[must_use]
    pub const fn runtime(&self) -> &RuntimeSnapshot {
        &self.runtime
    }

    /// Returns mutable runtime, worker, and task data.
    pub const fn runtime_mut(&mut self) -> &mut RuntimeSnapshot {
        &mut self.runtime
    }

    /// Returns the timestamp-indexed thread model.
    #[must_use]
    pub const fn threads(&self) -> &Threads {
        &self.threads
    }

    /// Returns rich thread operations, participants, objects, and stacks.
    #[must_use]
    pub const fn thread_summary(&self) -> &ThreadSnapshot {
        &self.thread_summary
    }

    /// Returns mutable rich thread summaries.
    pub const fn thread_summary_mut(&mut self) -> &mut ThreadSnapshot {
        &mut self.thread_summary
    }

    /// Returns operations attributed to runtime tasks.
    #[must_use]
    pub const fn task_events(&self) -> &TaskEventsSnapshot {
        &self.task_events
    }

    /// Returns logical I/O resources and operations.
    #[must_use]
    pub const fn io(&self) -> &IoSnapshot {
        &self.io
    }

    /// Returns mutable logical I/O resources and operations.
    pub const fn io_mut(&mut self) -> &mut IoSnapshot {
        &mut self.io
    }

    /// Returns logical cache tiers and outcomes.
    #[must_use]
    pub const fn cache(&self) -> &CacheSnapshot {
        &self.cache
    }

    /// Returns mutable logical cache tiers and outcomes.
    pub const fn cache_mut(&mut self) -> &mut CacheSnapshot {
        &mut self.cache
    }

    /// Returns logical primitive operations and contention sites.
    #[must_use]
    pub const fn primitives(&self) -> &PrimitiveSnapshot {
        &self.primitives
    }

    /// Returns mutable primitive operations and contention sites.
    pub const fn primitives_mut(&mut self) -> &mut PrimitiveSnapshot {
        &mut self.primitives
    }

    /// Attaches allocation analysis built from allocator source data.
    #[must_use]
    pub fn with_allocations(mut self, allocations: Option<AllocationSnapshot>) -> Self {
        self.allocations = allocations;
        self
    }

    /// Returns allocation analysis when allocator source data was available.
    #[must_use]
    pub const fn allocations(&self) -> Option<&AllocationSnapshot> {
        self.allocations.as_ref()
    }

    /// Returns mutable allocation analysis when allocator source data was available.
    pub const fn allocations_mut(&mut self) -> Option<&mut AllocationSnapshot> {
        self.allocations.as_mut()
    }
}
