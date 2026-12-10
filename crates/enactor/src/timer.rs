// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Timers that send messages to their own actor.
//!
//! A [`Context`](crate::Context) starts a timer and sends it to the inbox of
//! its actor. The inbox keeps its timers in one map, ordered by deadline, and
//! waits on one [`Delay`] for the earliest deadline. It polls its timers in
//! [`Inbox::recv`](crate::Inbox::recv), after the control queue and before the
//! mailbox. No timer runs as a task of its own.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context as TaskContext, Poll, Waker, ready};
use std::time::{Duration, Instant};

use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use futures::{FutureExt, StreamExt};
use tick::{Clock, Delay};

use crate::Message;

/// Identifies one timer of an actor.
type TimerId = u64;

/// The most timer cancels that one poll of the timers reads.
///
/// Handles on other workers can cancel without end. Without a cap, one poll
/// could keep reading cancels and hold the worker of the actor.
const CANCELS_PER_POLL: usize = 64;

/// Cancels a timer of an actor.
///
/// [`Context::start_timer`](crate::Context::start_timer) and
/// [`Context::start_interval`](crate::Context::start_interval) return a
/// `TimerHandle`. A clone cancels the same timer.
///
/// If you drop the handle, the timer continues. Every timer ends when its actor
/// ends, so a timer cannot outlive its actor.
///
/// See [`Context::start_timer`](crate::Context::start_timer) for an example.
#[derive(Debug, Clone)]
pub struct TimerHandle {
    id: TimerId,
    cancels: UnboundedSender<TimerId>,
}

impl TimerHandle {
    /// Cancels the timer.
    ///
    /// If a handler of the actor cancels the timer, the actor gets no more
    /// messages from it. If another task cancels the timer, the actor can still
    /// get one message that it took before the cancel. A second call does
    /// nothing.
    pub fn cancel(&self) {
        // The send fails only when the actor has ended, and its timers with it.
        let _ = self.cancels.unbounded_send(self.id);
    }
}

/// What a timer sends.
enum Timer<M> {
    /// One message, once.
    Once(M),
    /// A new message every period.
    Every {
        period: Duration,
        make_message: Box<dyn FnMut() -> M + Send>,
    },
}

/// A timer whose delay starts at the next poll of its inbox.
struct Started<M> {
    id: TimerId,
    delay: Duration,
    timer: Timer<M>,
}

/// Shared channels and id counter for starting timers after lazy creation.
struct ActiveStarter<M: Message> {
    started: UnboundedSender<Started<M>>,
    cancels: UnboundedSender<TimerId>,
    next_id: AtomicU64,
}

impl<M: Message> ActiveStarter<M> {
    #[cfg(test)]
    fn start_once(&self, delay: Duration, message: M) -> TimerHandle {
        self.start(delay, Timer::Once(message))
    }

    fn start(&self, delay: Duration, timer: Timer<M>) -> TimerHandle {
        // #[gamma::skip(literal.int_increment, tag = "equivalent", reason = "Any step above zero keeps the ids of one actor unique.")]
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.started
            .unbounded_send(Started { id, delay, timer })
            .expect("the inbox holds the receiver of started timers until the actor loop ends, and no handler runs after that");
        TimerHandle {
            id,
            cancels: self.cancels.clone(),
        }
    }
}

/// Deferred timer state created on first timer use by an [`Actor`](crate::Actor)
/// and handed to its [`Inbox`](crate::Inbox) in [`Context::apply`](crate::Context::apply).
struct DeferredTimers<M: Message> {
    starter: ActiveStarter<M>,
    pending: Mutex<Option<Box<Timers<M>>>>,
}

/// Shared lazy handoff state between a receive-loop [`Context`](crate::Context)
/// and its [`Inbox`](crate::Inbox).
pub(crate) struct LazyTimerSlot<M: Message> {
    initialized: AtomicBool,
    starter: OnceLock<ActiveStarter<M>>,
    state: Mutex<LazySlotState<M>>,
}

struct LazySlotState<M: Message> {
    timers: Option<Box<Timers<M>>>,
    waker: Option<Waker>,
}

impl<M: Message> LazyTimerSlot<M> {
    pub(crate) fn new() -> Self {
        Self {
            initialized: AtomicBool::new(false),
            starter: OnceLock::new(),
            state: Mutex::new(LazySlotState { timers: None, waker: None }),
        }
    }
}

/// Timer storage owned by an [`Inbox`](crate::Inbox).
///
/// Boxing and deferring [`Timers`] keeps the inbox compact and avoids allocating
/// timer channels for actors that never start a timer.
pub(crate) enum InboxTimers<M: Message> {
    /// No timers have been created yet.
    None,
    /// Lazy handoff slot shared with a receive-loop [`Context`](crate::Context).
    Lazy(Arc<LazyTimerSlot<M>>),
    /// Active timer state, allocated on first timer start.
    Active(Box<Timers<M>>),
}

impl<M: Message> InboxTimers<M> {
    /// Returns `true` once active timers are installed in the inbox.
    pub(crate) const fn is_active(&self) -> bool {
        matches!(self, Self::Active(_))
    }

    /// Returns a mutable reference to active timers, if any exist.
    pub(crate) fn active_mut(&mut self) -> Option<&mut Timers<M>> {
        match self {
            Self::Active(timers) => Some(timers),
            Self::None | Self::Lazy(_) => None,
        }
    }

    /// Installs lazily created timers from [`Context::apply`](crate::Context::apply).
    pub(crate) fn install(&mut self, timers: Box<Timers<M>>) {
        *self = Self::Active(timers);
    }

    /// Promotes lazily created receive-loop timers if initialized.
    pub(crate) fn promote(&mut self) {
        let Self::Lazy(slot) = self else {
            return;
        };
        if !slot.initialized.load(Ordering::Acquire) {
            return;
        }
        let timers = slot
            .state
            .lock()
            .expect("lazy timer slot mutex is not poisoned because only non-panicking option operations run under it")
            .timers
            .take()
            .expect("initialized lazy timer slot holds timers until promoted once");
        *self = Self::Active(timers);
    }

    /// Promotes newly initialized receive-loop timers or registers `cx.waker()`
    /// so the first timer start wakes a parked receive loop.
    ///
    /// Returns `true` if timers were promoted and the inbox must poll again.
    pub(crate) fn park_or_promote(&mut self, cx: &TaskContext<'_>) -> bool {
        let Self::Lazy(slot) = self else {
            return false;
        };
        let timers = {
            let mut guard = slot
                .state
                .lock()
                .expect("lazy timer slot mutex is not poisoned because only non-panicking option operations run under it");
            if let Some(timers) = guard.timers.take() {
                Some(timers)
            } else {
                if !guard.waker.as_ref().is_some_and(|waker| waker.will_wake(cx.waker())) {
                    guard.waker = Some(cx.waker().clone());
                }
                None
            }
        };
        if let Some(timers) = timers {
            *self = Self::Active(timers);
            true
        } else {
            false
        }
    }
}

/// Starts timers for one actor. The context of the actor holds it.
pub(crate) struct TimerStarter<M: Message>(TimerStarterKind<M>);

enum TimerStarterKind<M: Message> {
    /// Allocates nothing until the first timer starts. The actor loop moves
    /// the created [`Timers`] into its inbox in [`Context::apply`](crate::Context::apply).
    Deferred(OnceLock<Box<DeferredTimers<M>>>),
    /// Shares a lazy handoff slot with a receive-loop [`Inbox`](crate::Inbox).
    Shared(Arc<LazyTimerSlot<M>>),
}

impl<M: Message> TimerStarter<M> {
    /// Creates a zero-allocation starter for an [`Actor`](crate::Actor) loop.
    pub(crate) const fn deferred() -> Self {
        Self(TimerStarterKind::Deferred(OnceLock::new()))
    }

    /// Creates a lazy starter paired with a receive-loop [`Inbox`](crate::Inbox).
    pub(crate) fn shared(slot: Arc<LazyTimerSlot<M>>) -> Self {
        Self(TimerStarterKind::Shared(slot))
    }

    /// Starts a timer that sends `message` once, after `delay`.
    pub(crate) fn start_once(&self, clock: &Clock, delay: Duration, message: M) -> TimerHandle {
        self.start(clock, delay, Timer::Once(message))
    }

    /// Starts a timer that sends a message from `make_message` every `period`.
    pub(crate) fn start_every(&self, clock: &Clock, period: Duration, make_message: impl FnMut() -> M + Send + 'static) -> TimerHandle {
        let make_message = Box::new(make_message);
        self.start(clock, period, Timer::Every { period, make_message })
    }

    /// Takes lazily created timers waiting for handoff to an [`Inbox`](crate::Inbox).
    pub(crate) fn take_pending(&self) -> Option<Box<Timers<M>>> {
        match &self.0 {
            TimerStarterKind::Deferred(cell) => cell.get().and_then(|deferred| {
                deferred
                    .pending
                    .lock()
                    .expect("deferred timer mutex is not poisoned because only Option::take runs under it")
                    .take()
            }),
            TimerStarterKind::Shared(_) => None,
        }
    }

    fn start(&self, clock: &Clock, delay: Duration, timer: Timer<M>) -> TimerHandle {
        match &self.0 {
            TimerStarterKind::Deferred(cell) => {
                let deferred = cell.get_or_init(|| {
                    let (timers, starter) = Timers::new(clock.clone());
                    Box::new(DeferredTimers {
                        starter,
                        pending: Mutex::new(Some(Box::new(timers))),
                    })
                });
                deferred.starter.start(delay, timer)
            }
            TimerStarterKind::Shared(slot) => {
                let mut waker_to_wake = None;
                let starter = slot.starter.get_or_init(|| {
                    let (timers, starter) = Timers::new(clock.clone());
                    let mut guard = slot
                        .state
                        .lock()
                        .expect("lazy timer slot mutex is not poisoned because only non-panicking option operations run under it");
                    guard.timers = Some(Box::new(timers));
                    slot.initialized.store(true, Ordering::Release);
                    waker_to_wake = guard.waker.take();
                    starter
                });
                let handle = starter.start(delay, timer);
                if let Some(waker) = waker_to_wake {
                    waker.wake();
                }
                handle
            }
        }
    }
}

/// The timers of one actor. Its inbox holds them once started.
pub(crate) struct Timers<M: Message> {
    clock: Clock,
    started: UnboundedReceiver<Started<M>>,
    cancels: UnboundedReceiver<TimerId>,
    /// The running timers, ordered by deadline, then by start order.
    running: BTreeMap<(Instant, TimerId), Timer<M>>,
    /// The deadline of each running timer, to find the timer when it is cancelled.
    deadlines: HashMap<TimerId, Instant>,
    /// An interval that just sent a message. Its next period starts at the next poll.
    restart: Option<Started<M>>,
    /// Wakes the actor at the earliest deadline.
    wake: Option<(Instant, Delay)>,
    /// Whether cancels wait that the last call of `take_changes` did not read.
    /// The timers then give no message, because one of them can cancel the
    /// timer that is due.
    cancels_left: bool,
}

impl<M: Message> Timers<M> {
    /// Creates an empty set of timers that `clock` measures, and its starter.
    fn new(clock: Clock) -> (Self, ActiveStarter<M>) {
        let (started_tx, started) = unbounded();
        let (cancels_tx, cancels) = unbounded();
        let timers = Self {
            clock,
            started,
            cancels,
            running: BTreeMap::new(),
            deadlines: HashMap::new(),
            restart: None,
            wake: None,
            // #[gamma::skip(literal.bool_flip, tag = "equivalent", reason = "The inbox calls take_changes, which sets this flag, before each poll_next, so the first value is never read.")]
            cancels_left: false,
        };
        let starts = ActiveStarter {
            started: started_tx,
            cancels: cancels_tx,
            // #[gamma::skip(literal.int_increment, tag = "equivalent", reason = "Ids only need to differ from each other, so any first id works.")]
            next_id: AtomicU64::new(0),
        };
        (timers, starts)
    }

    /// Returns the next message of a timer that is due.
    ///
    /// Call [`take_changes`](Self::take_changes) first in the same receive.
    pub(crate) fn poll_next(&mut self, cx: &mut TaskContext<'_>) -> Poll<M> {
        if self.cancels_left {
            return Poll::Pending;
        }

        let Some(earliest) = self.running.first_entry() else {
            // #[gamma::skip(stmt.delete_assign, tag = "equivalent", reason = "A delay kept for a timer that is gone only wakes the actor once more, and the next poll finds nothing due.")]
            self.wake = None;
            return Poll::Pending;
        };
        let (deadline, id) = *earliest.key();

        // A timer is due when the delay to its deadline ends. A deadline that
        // has passed gives a zero delay, which ends at once.
        // #[gamma::skip(cond.always_true, tag = "equivalent", reason = "A new delay for the same deadline ends at the same time as the one that it replaces.")]
        if self.wake.as_ref().is_some_and(|(wake_at, _)| *wake_at != deadline) {
            self.wake = None;
        }
        let (_, delay) = self.wake.get_or_insert_with(|| {
            let left = deadline.saturating_duration_since(self.clock.instant());
            (deadline, self.clock.delay(left))
        });
        ready!(delay.poll_unpin(cx));

        self.wake = None;
        let timer = earliest.remove();
        self.deadlines.remove(&id);
        Poll::Ready(self.fire(id, timer))
    }

    /// Adds the timers that started and removes the timers that were
    /// cancelled since the last receive.
    ///
    /// The inbox calls it once in each receive, before it picks the timers or
    /// the mailbox. So the delay of a new timer, and the next period of an
    /// interval, starts at that receive, even when the mailbox goes first. A
    /// delay is at least 1 millisecond, so such a timer is never due in the
    /// same receive.
    pub(crate) fn take_changes(&mut self, cx: &mut TaskContext<'_>) {
        let now = self.clock.instant();
        if let Some(interval) = self.restart.take() {
            self.schedule(now, interval);
        }
        while let Poll::Ready(Some(started)) = self.started.poll_next_unpin(cx) {
            self.schedule(now, started);
        }
        self.cancels_left = true;
        for _ in 0..CANCELS_PER_POLL {
            let Poll::Ready(Some(id)) = self.cancels.poll_next_unpin(cx) else {
                self.cancels_left = false;
                return;
            };
            if let Some(deadline) = self.deadlines.remove(&id) {
                self.running.remove(&(deadline, id));
            }
        }
        // The cancels left in the queue do not wake the actor again, so ask
        // for the next receive here.
        cx.waker().wake_by_ref();
    }

    fn schedule(&mut self, now: Instant, Started { id, delay, timer }: Started<M>) {
        // A deadline past the range of `Instant` never comes.
        if let Some(deadline) = now.checked_add(delay) {
            self.running.insert((deadline, id), timer);
            self.deadlines.insert(id, deadline);
        }
    }

    fn fire(&mut self, id: TimerId, timer: Timer<M>) -> M {
        match timer {
            Timer::Once(message) => message,
            Timer::Every { period, mut make_message } => {
                let message = make_message();
                let timer = Timer::Every { period, make_message };
                self.restart = Some(Started { id, delay: period, timer });
                message
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::task::Wake;

    use tick::ClockControl;

    use super::*;

    /// Counts its wake-ups.
    #[derive(Default)]
    struct CountWakes(AtomicUsize);

    impl Wake for CountWakes {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Polls the timers as one receive of the inbox does.
    fn receive(timers: &mut Timers<u32>, cx: &mut TaskContext<'_>) -> Poll<u32> {
        timers.take_changes(cx);
        timers.poll_next(cx)
    }

    #[test]
    fn a_timer_that_fired_leaves_no_entry() {
        let control = ClockControl::new();
        let (mut timers, starter) = Timers::new(control.to_clock());
        let mut cx = TaskContext::from_waker(Waker::noop());
        let _timer = starter.start_once(Duration::from_millis(1), 7_u32);
        assert!(receive(&mut timers, &mut cx).is_pending());

        control.advance(Duration::from_millis(1));

        assert_eq!(
            (receive(&mut timers, &mut cx), timers.running.len(), timers.deadlines.len()),
            (Poll::Ready(7), 0, 0)
        );
    }

    /// Cancels another timer `cancels` times while a timer is due, then
    /// polls the timers twice. Returns both results and the wake-up count.
    fn poll_after_cancels(cancels: usize) -> (Poll<u32>, Poll<u32>, usize) {
        let control = ClockControl::new();
        let (mut timers, starter) = Timers::new(control.to_clock());
        let counter = Arc::new(CountWakes::default());
        let waker = Waker::from(Arc::clone(&counter));
        let mut cx = TaskContext::from_waker(&waker);
        let other = starter.start_once(Duration::from_millis(1), 0_u32);
        let _due = starter.start_once(Duration::from_millis(1), 7_u32);
        assert!(receive(&mut timers, &mut cx).is_pending());
        for _ in 0..cancels {
            other.cancel();
        }
        control.advance(Duration::from_millis(1));
        let wakes_before = counter.0.load(Ordering::Relaxed);

        let first = receive(&mut timers, &mut cx);
        let second = receive(&mut timers, &mut cx);
        (first, second, counter.0.load(Ordering::Relaxed) - wakes_before)
    }

    #[test]
    fn a_poll_reads_63_cancels_and_gives_the_due_timer() {
        assert_eq!(poll_after_cancels(63), (Poll::Ready(7), Poll::Pending, 0));
    }

    #[test]
    fn a_poll_that_reads_64_cancels_waits_for_the_next_poll() {
        assert_eq!(poll_after_cancels(64), (Poll::Pending, Poll::Ready(7), 1));
    }

    #[test]
    fn deferred_starter_allocates_timers_lazily_on_first_start() {
        let control = ClockControl::new();
        let clock = control.to_clock();
        let starter = TimerStarter::<u32>::deferred();
        assert!(starter.take_pending().is_none());

        let _first = starter.start_once(&clock, Duration::from_millis(1), 7);
        let mut timers = starter.take_pending().unwrap();
        assert!(starter.take_pending().is_none());

        let _second = starter.start_once(&clock, Duration::from_millis(2), 9);
        assert!(starter.take_pending().is_none());

        let mut cx = TaskContext::from_waker(Waker::noop());
        assert!(receive(&mut timers, &mut cx).is_pending());

        control.advance(Duration::from_millis(1));
        assert_eq!(receive(&mut timers, &mut cx), Poll::Ready(7));
        control.advance(Duration::from_millis(1));
        assert_eq!(receive(&mut timers, &mut cx), Poll::Ready(9));
    }

    #[test]
    fn shared_starter_wakes_parked_inbox_and_promotes_once() {
        let control = ClockControl::new();
        let clock = control.to_clock();
        let slot = Arc::new(LazyTimerSlot::<u32>::new());
        let mut inbox_timers = InboxTimers::Lazy(Arc::clone(&slot));
        let starter = TimerStarter::shared(slot);
        assert!(starter.take_pending().is_none());

        let counter = Arc::new(CountWakes::default());
        let waker = Waker::from(Arc::clone(&counter));
        let mut cx = TaskContext::from_waker(&waker);

        inbox_timers.promote();
        assert!(!inbox_timers.is_active());
        assert!(!inbox_timers.park_or_promote(&cx));
        // Re-parking with the same waker keeps it registered without promoting.
        assert!(!inbox_timers.park_or_promote(&cx));

        let _timer = starter.start_once(&clock, Duration::from_millis(1), 42);
        assert_eq!(counter.0.load(Ordering::Relaxed), 1);

        inbox_timers.promote();
        assert!(inbox_timers.is_active());
        // Once active, further park_or_promote calls do nothing.
        assert!(!inbox_timers.park_or_promote(&cx));

        let timers = inbox_timers.active_mut().unwrap();
        assert!(receive(timers, &mut cx).is_pending());
        control.advance(Duration::from_millis(1));
        assert_eq!(receive(timers, &mut cx), Poll::Ready(42));
    }

    #[test]
    fn park_or_promote_promotes_timers_started_before_park() {
        let control = ClockControl::new();
        let clock = control.to_clock();
        let slot = Arc::new(LazyTimerSlot::<u32>::new());
        let mut inbox_timers = InboxTimers::Lazy(Arc::clone(&slot));
        let starter = TimerStarter::shared(slot);

        let _timer = starter.start_once(&clock, Duration::from_millis(1), 11);
        let mut cx = TaskContext::from_waker(Waker::noop());
        assert!(inbox_timers.park_or_promote(&cx));
        assert!(inbox_timers.is_active());

        let timers = inbox_timers.active_mut().unwrap();
        assert!(receive(timers, &mut cx).is_pending());
        control.advance(Duration::from_millis(1));
        assert_eq!(receive(timers, &mut cx), Poll::Ready(11));
    }
}
