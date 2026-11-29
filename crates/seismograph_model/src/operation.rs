// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![expect(missing_docs, reason = "operation variants retain stable event-derived names")]

//! Operation categories shared by thread and task-event models.

use seismograph::recorder::event::EventKind;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ThreadOperationKind {
    Allocation,
    Reallocation,
    Deallocation,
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

impl ThreadOperationKind {
    pub const ALL: [Self; 38] = [
        Self::Allocation,
        Self::Reallocation,
        Self::Deallocation,
        Self::ArcCreate,
        Self::ArcClone,
        Self::ArcDeref,
        Self::ArcDrop,
        Self::ArcRelocate,
        Self::MutexAccess,
        Self::MutexContention,
        Self::MutexRelease,
        Self::RwLockReadAccess,
        Self::RwLockReadContention,
        Self::RwLockReadRelease,
        Self::RwLockWriteAccess,
        Self::RwLockWriteContention,
        Self::RwLockWriteRelease,
        Self::BarrierAccess,
        Self::BarrierContention,
        Self::BarrierRelease,
        Self::CondvarAccess,
        Self::CondvarContention,
        Self::CondvarNotify,
        Self::NotifyAccess,
        Self::NotifyContention,
        Self::NotifySignal,
        Self::OnceAccess,
        Self::OnceContention,
        Self::OnceInitialize,
        Self::ChannelSend,
        Self::ChannelSendContention,
        Self::ChannelReceive,
        Self::ChannelReceiveContention,
        Self::ChannelClose,
        Self::ChannelHighWatermark,
        Self::LockPoisoned,
        Self::LockPoisonObserved,
        Self::LockPoisonCleared,
    ];

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Allocation => "Allocation",
            Self::Reallocation => "Allocation resize",
            Self::Deallocation => "Deallocation",
            Self::ArcCreate => "Arc create",
            Self::ArcClone => "Arc clone",
            Self::ArcDeref => "Arc deref",
            Self::ArcDrop => "Arc final drop",
            Self::ArcRelocate => "Arc relocation",
            Self::MutexAccess => "Mutex acquisition",
            Self::MutexContention => "Mutex contention",
            Self::MutexRelease => "Mutex release",
            Self::RwLockReadAccess => "RwLock read acquisition",
            Self::RwLockReadContention => "RwLock read contention",
            Self::RwLockReadRelease => "RwLock read release",
            Self::RwLockWriteAccess => "RwLock write acquisition",
            Self::RwLockWriteContention => "RwLock write contention",
            Self::RwLockWriteRelease => "RwLock write release",
            Self::BarrierAccess => "Barrier completed wait",
            Self::BarrierContention => "Barrier blocked wait",
            Self::BarrierRelease => "Barrier generation release",
            Self::CondvarAccess => "Condvar completed wait",
            Self::CondvarContention => "Condvar blocked wait",
            Self::CondvarNotify => "Condvar notification",
            Self::NotifyAccess => "Notify completed wait",
            Self::NotifyContention => "Notify no immediate permit",
            Self::NotifySignal => "Notify notification",
            Self::OnceAccess => "Once value access",
            Self::OnceContention => "Once initialization contention",
            Self::OnceInitialize => "Once initialization",
            Self::ChannelSend => "Channel send",
            Self::ChannelSendContention => "Channel send contention",
            Self::ChannelReceive => "Channel receive",
            Self::ChannelReceiveContention => "Channel receive wait (empty)",
            Self::ChannelClose => "Channel close",
            Self::ChannelHighWatermark => "Channel high watermark",
            Self::LockPoisoned => "Lock poisoned",
            Self::LockPoisonObserved => "Lock poison observed",
            Self::LockPoisonCleared => "Lock poison cleared",
        }
    }

    #[must_use]
    pub const fn relationship_label(self) -> &'static str {
        match self {
            Self::Allocation => "Threads that resized or deallocated these allocations",
            Self::Reallocation => "Threads observed on these allocation lifetimes",
            Self::Deallocation => "Threads that created or resized these allocations",
            Self::ArcCreate | Self::ArcClone | Self::ArcDeref | Self::ArcDrop | Self::ArcRelocate => {
                "Threads (including self) observed on the same Arc objects"
            }
            Self::MutexAccess | Self::MutexContention | Self::MutexRelease => "Threads (including self) observed on the same Mutex objects",
            Self::RwLockReadAccess
            | Self::RwLockReadContention
            | Self::RwLockReadRelease
            | Self::RwLockWriteAccess
            | Self::RwLockWriteContention
            | Self::RwLockWriteRelease => "Threads (including self) observed on the same RwLock objects",
            Self::BarrierAccess | Self::BarrierContention | Self::BarrierRelease => {
                "Threads (including self) observed on the same Barrier objects"
            }
            Self::CondvarAccess | Self::CondvarContention | Self::CondvarNotify => {
                "Threads (including self) observed on the same Condvar objects"
            }
            Self::NotifyAccess | Self::NotifyContention | Self::NotifySignal => {
                "Threads (including self) observed on the same Notify objects"
            }
            Self::OnceAccess | Self::OnceContention | Self::OnceInitialize => {
                "Threads (including self) observed on the same once-initialized objects"
            }
            Self::ChannelSend
            | Self::ChannelSendContention
            | Self::ChannelReceive
            | Self::ChannelReceiveContention
            | Self::ChannelClose
            | Self::ChannelHighWatermark => "Threads (including self) observed on the same Channel objects",
            Self::LockPoisoned | Self::LockPoisonObserved | Self::LockPoisonCleared => {
                "Threads (including self) observed on the same Mutex or RwLock objects"
            }
        }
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

    #[must_use]
    pub const fn is_allocation(self) -> bool {
        matches!(self, Self::Allocation | Self::Reallocation | Self::Deallocation)
    }

    #[must_use]
    pub const fn event_kind(self) -> seismograph::recorder::event::EventKind {
        match self {
            Self::Allocation => EventKind::Allocation,
            Self::Reallocation => EventKind::Reallocation,
            Self::Deallocation => EventKind::Deallocation,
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

    #[must_use]
    pub const fn is_related(self, kind: seismograph::recorder::event::EventKind) -> bool {
        match self {
            Self::Allocation => matches!(kind, EventKind::Reallocation | EventKind::Deallocation),
            Self::Reallocation => matches!(kind, EventKind::Allocation | EventKind::Reallocation | EventKind::Deallocation),
            Self::Deallocation => matches!(kind, EventKind::Allocation | EventKind::Reallocation),
            Self::ArcCreate | Self::ArcClone | Self::ArcDeref | Self::ArcDrop | Self::ArcRelocate => matches!(
                kind,
                EventKind::ArcCreate | EventKind::ArcClone | EventKind::ArcDeref | EventKind::ArcDrop | EventKind::ArcRelocate
            ),
            Self::MutexAccess | Self::MutexContention | Self::MutexRelease => {
                matches!(
                    kind,
                    EventKind::MutexAccess
                        | EventKind::MutexContention
                        | EventKind::MutexRelease
                        | EventKind::LockPoisoned
                        | EventKind::LockPoisonObserved
                        | EventKind::LockPoisonCleared
                )
            }
            Self::RwLockReadAccess
            | Self::RwLockReadContention
            | Self::RwLockReadRelease
            | Self::RwLockWriteAccess
            | Self::RwLockWriteContention
            | Self::RwLockWriteRelease => matches!(
                kind,
                EventKind::RwLockReadAccess
                    | EventKind::RwLockReadContention
                    | EventKind::RwLockReadRelease
                    | EventKind::RwLockWriteAccess
                    | EventKind::RwLockWriteContention
                    | EventKind::RwLockWriteRelease
                    | EventKind::LockPoisoned
                    | EventKind::LockPoisonObserved
                    | EventKind::LockPoisonCleared
            ),
            Self::BarrierAccess | Self::BarrierContention | Self::BarrierRelease => matches!(
                kind,
                EventKind::BarrierAccess | EventKind::BarrierContention | EventKind::BarrierRelease
            ),
            Self::CondvarAccess | Self::CondvarContention | Self::CondvarNotify => matches!(
                kind,
                EventKind::CondvarAccess | EventKind::CondvarContention | EventKind::CondvarNotify
            ),
            Self::NotifyAccess | Self::NotifyContention | Self::NotifySignal => {
                matches!(
                    kind,
                    EventKind::NotifyAccess | EventKind::NotifyContention | EventKind::NotifySignal
                )
            }
            Self::OnceAccess | Self::OnceContention | Self::OnceInitialize => {
                matches!(kind, EventKind::OnceAccess | EventKind::OnceContention | EventKind::OnceInitialize)
            }
            Self::ChannelSend
            | Self::ChannelSendContention
            | Self::ChannelReceive
            | Self::ChannelReceiveContention
            | Self::ChannelClose
            | Self::ChannelHighWatermark => matches!(
                kind,
                EventKind::ChannelSend
                    | EventKind::ChannelSendContention
                    | EventKind::ChannelReceive
                    | EventKind::ChannelReceiveContention
                    | EventKind::ChannelClose
                    | EventKind::ChannelHighWatermark
            ),
            Self::LockPoisoned | Self::LockPoisonObserved | Self::LockPoisonCleared => matches!(
                kind,
                EventKind::MutexAccess
                    | EventKind::MutexContention
                    | EventKind::MutexRelease
                    | EventKind::RwLockReadAccess
                    | EventKind::RwLockReadContention
                    | EventKind::RwLockReadRelease
                    | EventKind::RwLockWriteAccess
                    | EventKind::RwLockWriteContention
                    | EventKind::RwLockWriteRelease
                    | EventKind::LockPoisoned
                    | EventKind::LockPoisonObserved
                    | EventKind::LockPoisonCleared
            ),
        }
    }
}
