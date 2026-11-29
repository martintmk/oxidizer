// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![expect(missing_docs, reason = "event-derived primitive records retain stable field names")]

//! Logical primitive operations and contention sites reconstructed from retained events.

use std::collections::{HashMap, HashSet};

use seismograph::recorder::event::{Event, EventKind};

use crate::stack::{AllocationStackFilter, primitive_stack};

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PrimitiveSnapshot {
    pub total_events: u64,
    pub lost_events: u64,
    pub groups: Vec<PrimitiveGroup>,
}

impl PrimitiveSnapshot {
    #[must_use]
    pub fn from_events(
        total_events: u64,
        lost_events: u64,
        events: &[seismograph::recorder::event::Event],
        addresses: &[seismograph_rallocator::callers::AddressLookup],
    ) -> Self {
        let lookups = addresses.iter().map(|lookup| (lookup.address, lookup)).collect::<HashMap<_, _>>();
        let mut events_by_kind = HashMap::<EventKind, Vec<&Event>>::new();
        for kind in PrimitiveKind::ALL {
            for operation in kind.operations() {
                events_by_kind.entry(operation.event_kind()).or_default();
            }
        }
        for event in events {
            if let Some(selected) = events_by_kind.get_mut(&event.kind) {
                selected.push(event);
            }
        }
        let mut groups = PrimitiveKind::ALL
            .into_iter()
            .map(|kind| PrimitiveGroup::from_events(kind, &events_by_kind, &lookups))
            .filter(|group| group.events != 0)
            .collect::<Vec<_>>();
        groups.sort_unstable_by_key(|group| {
            (
                std::cmp::Reverse(group.contentions),
                std::cmp::Reverse(group.events),
                group.kind.label(),
            )
        });
        Self {
            total_events,
            lost_events,
            groups,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PrimitiveGroup {
    pub kind: PrimitiveKind,
    pub events: u64,
    pub objects: u64,
    pub contentions: u64,
    pub operations: Vec<PrimitiveOperation>,
}

impl PrimitiveGroup {
    fn from_events(
        kind: PrimitiveKind,
        events_by_kind: &HashMap<EventKind, Vec<&Event>>,
        lookups: &HashMap<u64, &seismograph_rallocator::callers::AddressLookup>,
    ) -> Self {
        let object_ids = kind
            .operations()
            .iter()
            .filter(|operation| !operation.is_lock_poison())
            .flat_map(|operation| &events_by_kind[&operation.event_kind()])
            .filter_map(|event| event.object_id().map(seismograph::recorder::event::ObjectId::get))
            .collect::<HashSet<_>>();
        let operations = kind
            .operations()
            .iter()
            .copied()
            .map(|operation| PrimitiveOperation::from_events(operation, &events_by_kind[&operation.event_kind()], lookups, &object_ids))
            .collect::<Vec<_>>();
        Self {
            kind,
            events: operations.iter().map(|operation| operation.events).sum(),
            objects: u64::try_from(object_ids.len()).unwrap_or(u64::MAX),
            contentions: operations
                .iter()
                .filter(|operation| operation.kind.is_contention())
                .map(|operation| operation.events)
                .sum(),
            operations,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PrimitiveOperation {
    pub kind: PrimitiveOperationKind,
    pub events: u64,
    pub objects: u64,
    pub threads: u64,
    pub hotspots: Vec<PrimitiveHotspot>,
}

impl PrimitiveOperation {
    fn from_events(
        kind: PrimitiveOperationKind,
        events: &[&seismograph::recorder::event::Event],
        lookups: &HashMap<u64, &seismograph_rallocator::callers::AddressLookup>,
        object_ids: &HashSet<u64>,
    ) -> Self {
        let matching = events
            .iter()
            .copied()
            .filter(|event| !kind.is_lock_poison() || event.object_id().is_some_and(|object_id| object_ids.contains(&object_id.get())))
            .collect::<Vec<_>>();
        let objects = matching
            .iter()
            .filter_map(|event| event.object_id().map(seismograph::recorder::event::ObjectId::get))
            .collect::<std::collections::HashSet<_>>();
        let threads = matching
            .iter()
            .map(|event| event.thread_id.get())
            .collect::<std::collections::HashSet<_>>();
        let mut totals = HashMap::<&[seismograph::recorder::event::Address], u64>::new();
        for event in &matching {
            *totals.entry(&event.call_stack).or_default() += 1;
        }
        let mut hotspots = totals
            .into_iter()
            .map(|(stack, count)| {
                let stack = stack.iter().map(|address| address.get()).collect::<Vec<_>>();
                PrimitiveHotspot {
                    count,
                    application_stack: primitive_stack(&stack, lookups, AllocationStackFilter::Application),
                    complete_stack: primitive_stack(&stack, lookups, AllocationStackFilter::All),
                }
            })
            .collect::<Vec<_>>();
        hotspots.sort_unstable_by_key(|hotspot| std::cmp::Reverse(hotspot.count));
        Self {
            kind,
            events: u64::try_from(matching.len()).unwrap_or(u64::MAX),
            objects: u64::try_from(objects.len()).unwrap_or(u64::MAX),
            threads: u64::try_from(threads.len()).unwrap_or(u64::MAX),
            hotspots,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PrimitiveHotspot {
    pub count: u64,
    application_stack: Vec<String>,
    complete_stack: Vec<String>,
}

impl PrimitiveHotspot {
    /// Creates a primitive hotspot from its count and stack views.
    #[must_use]
    pub const fn new(count: u64, application_stack: Vec<String>, complete_stack: Vec<String>) -> Self {
        Self {
            count,
            application_stack,
            complete_stack,
        }
    }

    #[must_use]
    pub fn stack(&self, filter: AllocationStackFilter) -> &[String] {
        match filter {
            AllocationStackFilter::Application => &self.application_stack,
            AllocationStackFilter::All => &self.complete_stack,
        }
    }

    pub fn location(&self, filter: AllocationStackFilter) -> &str {
        self.stack(filter).first().map_or("Backtraces disabled", String::as_str)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PrimitiveKind {
    Arc,
    Mutex,
    RwLock,
    Barrier,
    Condvar,
    Notify,
    Once,
    Channel,
}

impl PrimitiveKind {
    const ALL: [Self; 8] = [
        Self::Arc,
        Self::Mutex,
        Self::RwLock,
        Self::Barrier,
        Self::Condvar,
        Self::Notify,
        Self::Once,
        Self::Channel,
    ];

    /// Returns every supported primitive family.
    #[must_use]
    pub const fn all() -> [Self; 8] {
        Self::ALL
    }

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Arc => "Arc",
            Self::Mutex => "Mutex",
            Self::RwLock => "RwLock",
            Self::Barrier => "Barrier",
            Self::Condvar => "Condvar",
            Self::Notify => "Notify",
            Self::Once => "OnceLock / LazyLock",
            Self::Channel => "Channel",
        }
    }

    /// Returns the operations that belong to this primitive family.
    #[must_use]
    pub const fn operations(self) -> &'static [PrimitiveOperationKind] {
        match self {
            Self::Arc => &PrimitiveOperationKind::ARC,
            Self::Mutex => &PrimitiveOperationKind::MUTEX,
            Self::RwLock => &PrimitiveOperationKind::RW_LOCK,
            Self::Barrier => &PrimitiveOperationKind::BARRIER,
            Self::Condvar => &PrimitiveOperationKind::CONDVAR,
            Self::Notify => &PrimitiveOperationKind::NOTIFY,
            Self::Once => &PrimitiveOperationKind::ONCE,
            Self::Channel => &PrimitiveOperationKind::CHANNEL,
        }
    }

    /// Returns whether an event identifies this primitive family.
    #[must_use]
    pub fn identifies(self, kind: seismograph::recorder::event::EventKind) -> bool {
        self.operations()
            .iter()
            .filter(|operation| !operation.is_lock_poison())
            .any(|operation| operation.event_kind() == kind)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PrimitiveOperationKind {
    ArcCreate,
    ArcClone,
    ArcDeref,
    ArcDrop,
    ArcRelocate,
    MutexAccess,
    MutexContention,
    MutexRelease,
    RwLockReadAccess,
    RwLockReadContention,
    RwLockReadRelease,
    RwLockWriteAccess,
    RwLockWriteContention,
    RwLockWriteRelease,
    BarrierAccess,
    BarrierContention,
    BarrierRelease,
    CondvarAccess,
    CondvarContention,
    CondvarNotify,
    NotifyAccess,
    NotifyContention,
    NotifySignal,
    OnceAccess,
    OnceContention,
    OnceInitialize,
    ChannelSend,
    ChannelSendContention,
    ChannelReceive,
    ChannelReceiveContention,
    ChannelClose,
    ChannelHighWatermark,
    LockPoisoned,
    LockPoisonObserved,
    LockPoisonCleared,
}

impl PrimitiveOperationKind {
    const ARC: [Self; 5] = [Self::ArcCreate, Self::ArcClone, Self::ArcDeref, Self::ArcDrop, Self::ArcRelocate];
    const MUTEX: [Self; 6] = [
        Self::MutexAccess,
        Self::MutexContention,
        Self::MutexRelease,
        Self::LockPoisoned,
        Self::LockPoisonObserved,
        Self::LockPoisonCleared,
    ];
    const RW_LOCK: [Self; 9] = [
        Self::RwLockReadAccess,
        Self::RwLockReadContention,
        Self::RwLockReadRelease,
        Self::RwLockWriteAccess,
        Self::RwLockWriteContention,
        Self::RwLockWriteRelease,
        Self::LockPoisoned,
        Self::LockPoisonObserved,
        Self::LockPoisonCleared,
    ];
    const BARRIER: [Self; 3] = [Self::BarrierAccess, Self::BarrierContention, Self::BarrierRelease];
    const CONDVAR: [Self; 3] = [Self::CondvarAccess, Self::CondvarContention, Self::CondvarNotify];
    const NOTIFY: [Self; 3] = [Self::NotifyAccess, Self::NotifyContention, Self::NotifySignal];
    const ONCE: [Self; 3] = [Self::OnceAccess, Self::OnceContention, Self::OnceInitialize];
    const CHANNEL: [Self; 6] = [
        Self::ChannelSend,
        Self::ChannelSendContention,
        Self::ChannelReceive,
        Self::ChannelReceiveContention,
        Self::ChannelClose,
        Self::ChannelHighWatermark,
    ];

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::ArcCreate => "Create",
            Self::ArcClone => "Clone",
            Self::ArcDeref => "Deref",
            Self::ArcDrop => "Final drop",
            Self::ArcRelocate => "Relocate",
            Self::MutexAccess => "Acquisition",
            Self::MutexContention | Self::OnceContention => "Contention",
            Self::MutexRelease => "Release",
            Self::RwLockReadAccess => "Read acquisition",
            Self::RwLockReadContention => "Read contention",
            Self::RwLockReadRelease => "Read release",
            Self::RwLockWriteAccess => "Write acquisition",
            Self::RwLockWriteContention => "Write contention",
            Self::RwLockWriteRelease => "Write release",
            Self::BarrierAccess | Self::CondvarAccess | Self::NotifyAccess => "Completed wait",
            Self::BarrierContention | Self::CondvarContention => "Blocked wait",
            Self::NotifyContention => "No immediate permit",
            Self::BarrierRelease => "Generation release",
            Self::CondvarNotify | Self::NotifySignal => "Notification",
            Self::OnceAccess => "Access",
            Self::OnceInitialize => "Initialization",
            Self::ChannelSend => "Send",
            Self::ChannelReceive => "Receive",
            Self::ChannelSendContention => "Send contention",
            Self::ChannelReceiveContention => "Receive wait (empty)",
            Self::ChannelClose => "Close",
            Self::ChannelHighWatermark => "High watermark",
            Self::LockPoisoned => "Poisoned",
            Self::LockPoisonObserved => "Poison observed",
            Self::LockPoisonCleared => "Poison cleared",
        }
    }

    /// Returns the recorder event kind for this operation.
    #[must_use]
    pub const fn event_kind(self) -> seismograph::recorder::event::EventKind {
        match self {
            Self::ArcCreate => EventKind::ArcCreate,
            Self::ArcClone => EventKind::ArcClone,
            Self::ArcDeref => EventKind::ArcDeref,
            Self::ArcDrop => EventKind::ArcDrop,
            Self::ArcRelocate => EventKind::ArcRelocate,
            Self::MutexAccess => EventKind::MutexAccess,
            Self::MutexContention => EventKind::MutexContention,
            Self::MutexRelease => EventKind::MutexRelease,
            Self::RwLockReadAccess => EventKind::RwLockReadAccess,
            Self::RwLockReadContention => EventKind::RwLockReadContention,
            Self::RwLockReadRelease => EventKind::RwLockReadRelease,
            Self::RwLockWriteAccess => EventKind::RwLockWriteAccess,
            Self::RwLockWriteContention => EventKind::RwLockWriteContention,
            Self::RwLockWriteRelease => EventKind::RwLockWriteRelease,
            Self::BarrierAccess => EventKind::BarrierAccess,
            Self::BarrierContention => EventKind::BarrierContention,
            Self::BarrierRelease => EventKind::BarrierRelease,
            Self::CondvarAccess => EventKind::CondvarAccess,
            Self::CondvarContention => EventKind::CondvarContention,
            Self::CondvarNotify => EventKind::CondvarNotify,
            Self::NotifyAccess => EventKind::NotifyAccess,
            Self::NotifyContention => EventKind::NotifyContention,
            Self::NotifySignal => EventKind::NotifySignal,
            Self::OnceAccess => EventKind::OnceAccess,
            Self::OnceContention => EventKind::OnceContention,
            Self::OnceInitialize => EventKind::OnceInitialize,
            Self::ChannelSend => EventKind::ChannelSend,
            Self::ChannelSendContention => EventKind::ChannelSendContention,
            Self::ChannelReceive => EventKind::ChannelReceive,
            Self::ChannelReceiveContention => EventKind::ChannelReceiveContention,
            Self::ChannelClose => EventKind::ChannelClose,
            Self::ChannelHighWatermark => EventKind::ChannelHighWatermark,
            Self::LockPoisoned => EventKind::LockPoisoned,
            Self::LockPoisonObserved => EventKind::LockPoisonObserved,
            Self::LockPoisonCleared => EventKind::LockPoisonCleared,
        }
    }

    /// Returns whether this operation records a poisoned lock.
    #[must_use]
    pub const fn is_lock_poison(self) -> bool {
        matches!(self, Self::LockPoisoned | Self::LockPoisonObserved | Self::LockPoisonCleared)
    }

    #[must_use]
    pub const fn is_contention(self) -> bool {
        matches!(
            self,
            Self::MutexContention
                | Self::RwLockReadContention
                | Self::RwLockWriteContention
                | Self::BarrierContention
                | Self::CondvarContention
                | Self::NotifyContention
                | Self::OnceContention
                | Self::ChannelSendContention
        )
    }
}
