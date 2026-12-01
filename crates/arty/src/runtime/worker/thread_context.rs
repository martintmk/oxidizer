// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use std::cell::{Cell, OnceCell, Ref};
use std::thread::LocalKey;

use arty_executor::{Executor, ExecutorContext, ExecutorSlot, ShutdownCause};
use plurality::MultiPool;

use super::{asynchronous, blocking};
use crate::runtime::dispatch::DispatcherClient;

thread_local! {
    static CURRENT: ThreadContext = ThreadContext::new();
    // Unlike CURRENT, this marker has no destructor and remains available during thread teardown.
    static WORKER: Cell<bool> = const { Cell::new(false) };
}

pub(crate) type WorkerExecutor = Executor<ThreadContext>;

pub(crate) struct ThreadContext {
    executor: ExecutorSlot,
    worker: OnceCell<AttachedWorker>,
    factories: MultiPool,
}

#[expect(
    clippy::large_enum_variant,
    reason = "one inline slot per thread avoids allocating and dereferencing a boxed async worker"
)]
pub(crate) enum AttachedWorker {
    Async(asynchronous::LocalWorker),
    Blocking(blocking::LocalWorker),
}

impl ExecutorContext for ThreadContext {
    fn key() -> &'static LocalKey<Self> {
        &CURRENT
    }

    fn executor_slot(&self) -> &ExecutorSlot {
        &self.executor
    }
}

impl ThreadContext {
    fn new() -> Self {
        Self {
            executor: ExecutorSlot::new(),
            worker: OnceCell::new(),
            factories: MultiPool::new(),
        }
    }

    pub(crate) fn with<R>(f: impl FnOnce(Option<&Self>) -> R) -> R {
        let mut f = Some(f);
        match CURRENT.try_with(|ctx| f.take().expect("try_with invokes its callback once")(Some(ctx))) {
            Ok(result) => result,
            Err(_) => with_unavailable_context(f.expect("unavailable TLS did not invoke the callback")),
        }
    }

    pub(crate) fn attach(worker: AttachedWorker) {
        CURRENT.with(|ctx| {
            assert!(ctx.worker.set(worker).is_ok(), "a local worker is already attached to this thread");
            WORKER.with(|attached| assert!(!attached.replace(true), "a local worker is already attached to this thread"));
        });
    }

    pub(crate) fn is_worker(ctx: Option<&Self>) -> bool {
        ctx.map_or_else(|| WORKER.with(Cell::get), |ctx| ctx.worker.get().is_some())
    }

    pub(crate) fn begin_shutdown(dispatcher: &DispatcherClient, cause: ShutdownCause) -> bool {
        let cause = dispatcher.stop(cause);
        Self::with(|ctx| {
            if let Some(local) = ctx.and_then(Self::async_worker) {
                local.shutdown_if_owned(dispatcher, cause);
            }
            Self::is_worker(ctx)
        })
    }

    pub(crate) fn worker(&self) -> Option<&AttachedWorker> {
        self.worker.get()
    }

    pub(crate) fn async_worker(&self) -> Option<&asynchronous::LocalWorker> {
        match self.worker.get()? {
            AttachedWorker::Async(local) => Some(local),
            AttachedWorker::Blocking(_) => None,
        }
    }

    pub(crate) fn blocking_worker(&self) -> Option<&blocking::LocalWorker> {
        match self.worker.get()? {
            AttachedWorker::Async(_) => None,
            AttachedWorker::Blocking(local) => Some(local),
        }
    }

    pub(crate) fn factories(&self) -> &MultiPool {
        &self.factories
    }
}

/// Origin and factory storage from one lookup, including for submissions from outside Arty.
pub(crate) struct SubmissionOrigin<'a> {
    thread: Option<&'a ThreadContext>,
}

impl<'a> SubmissionOrigin<'a> {
    pub(crate) fn with_current<R>(f: impl FnOnce(&SubmissionOrigin<'_>) -> R) -> R {
        ThreadContext::with(|thread| f(&SubmissionOrigin::new(thread)))
    }

    fn new(thread: Option<&'a ThreadContext>) -> Self {
        Self { thread }
    }

    pub(crate) fn scheduler(&self) -> Option<Ref<'a, asynchronous::SchedulerContext>> {
        self.thread
            .and_then(ThreadContext::async_worker)
            .and_then(asynchronous::LocalWorker::scheduler)
    }

    pub(crate) fn factories(&self) -> Option<&MultiPool> {
        self.thread.map(ThreadContext::factories)
    }

    pub(crate) fn is_worker(&self) -> bool {
        ThreadContext::is_worker(self.thread)
    }

    pub(crate) fn task(&self) -> Option<seismograph_runtime::TaskIdentity> {
        self.scheduler().as_deref().and_then(|current| current.tasks().current())
    }
}

#[cold]
fn with_unavailable_context<R>(f: impl FnOnce(Option<&ThreadContext>) -> R) -> R {
    f(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct CheckTeardown(Cell<bool>);

    impl Drop for CheckTeardown {
        fn drop(&mut self) {
            ThreadContext::with(|ctx| {
                assert!(ctx.is_none());
                assert_eq!(ThreadContext::is_worker(ctx), self.0.get());
            });
        }
    }

    #[test]
    fn teardown_distinguishes_workers_from_external_threads_after_context_destruction() {
        thread_local! {
            static CHECK: CheckTeardown = const { CheckTeardown(Cell::new(false)) };
        }
        for worker in [false, true] {
            std::thread::spawn(move || {
                CHECK.with(|check| check.0.set(worker));
                if worker {
                    let monitoring = seismograph_runtime::Runtime::builder("")
                        .build()
                        .async_worker(seismograph_runtime::WorkerMetadata::new(seismograph_runtime::WorkerRole::Core));
                    asynchronous::LocalWorker::attach(monitoring);
                }
                assert_eq!(ThreadContext::with(ThreadContext::is_worker), worker);
            })
            .join()
            .unwrap();
        }
    }

    #[test]
    fn local_submission_does_not_allocate_remote_factory_chunks() {
        let runtime = crate::runtime::Runtime::new().unwrap();
        runtime
            .scheduler()
            .block_on(async |cx| {
                let chunks = || ThreadContext::with(|ctx| ctx.unwrap().factories.chunks_allocated());
                assert_eq!(chunks(), 0);
                cx.scheduler().spawn(async |_| {}).await.unwrap();
                assert_eq!(chunks(), 0);
                cx.scheduler().spawn_at(cx.thread(), (), |()| async {}).await.unwrap();
                assert_ne!(chunks(), 0);
            })
            .unwrap();
        runtime.stop().unwrap();
    }
}
