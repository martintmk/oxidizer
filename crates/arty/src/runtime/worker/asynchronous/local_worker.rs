// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use std::cell::{Ref, RefCell};

use arty_executor::{Shutdown as ExecutorShutdown, ShutdownCause, TaskSet};
use seismograph_runtime::TaskIdentity;
use thread_aware::{Thread, ThreadAware};

use crate::io::RuntimeDriverHost;
use crate::runtime::dispatch::DispatcherClient;
use crate::runtime::hook::{HookRegistration, LocalHooks, TaskObservers, TaskPanic, TaskSpawn, WorkerSpawn};
use crate::runtime::worker::{AttachedWorker, ThreadContext};
use crate::task::Context;
use crate::task::handle::{JoinHandle, JoinHandlePool};
use crate::task::preparation::{DeferredTaskFactory, SpawnOptions};

/// Asynchronous worker state that remains attached throughout thread teardown.
#[derive(Debug)]
pub(crate) struct LocalWorker {
    monitoring: seismograph_runtime::asynchronous::Worker,
    scheduler: RefCell<Option<SchedulerContext>>,
    driver_host: RefCell<Option<RuntimeDriverHost>>,
}

impl LocalWorker {
    pub(crate) fn attach(monitoring: seismograph_runtime::asynchronous::Worker) {
        ThreadContext::attach(AttachedWorker::Async(Self {
            monitoring,
            scheduler: RefCell::new(None),
            driver_host: RefCell::new(None),
        }));
    }

    pub(crate) fn install(
        monitoring: seismograph_runtime::asynchronous::Worker,
        context: Context,
        tasks: TaskSet,
        executor_shutdown: ExecutorShutdown,
        driver_host: RuntimeDriverHost,
        hook_registrations: Vec<HookRegistration>,
    ) {
        let results = JoinHandlePool::new(context.dispatcher().shutdown().clone());
        let scheduler = SchedulerContext {
            context,
            tasks,
            executor_shutdown,
            results,
            spawn_hooks: LocalHooks::new(),
            panic_hooks: LocalHooks::new(),
        };
        if Self::is_current() {
            drop(monitoring);
        } else {
            Self::attach(monitoring);
        }
        Self::with_attached(|current| {
            assert!(
                current.scheduler.borrow().is_none() && current.driver_host.borrow().is_none(),
                "a scheduler is already installed on this task worker"
            );
            current.scheduler.replace(Some(scheduler));
            current.driver_host.replace(Some(driver_host));
        });
        for hook in hook_registrations {
            Self::install_hook(hook, None);
        }
    }

    pub(crate) fn is_current() -> bool {
        Self::with_current(|current| current.is_some())
    }

    pub(crate) fn current_thread() -> Option<Thread> {
        Self::with_scheduler(|current| current.map(|current| current.thread().clone()))
    }

    pub(crate) fn current_task() -> Option<TaskIdentity> {
        Self::with_scheduler(|current| current.and_then(|current| current.tasks().current()))
    }

    pub(crate) fn with_monitoring<R>(run: impl FnOnce(Option<&seismograph_runtime::asynchronous::Worker>) -> R) -> R {
        Self::with_current(|current| run(current.map(|current| &current.monitoring)))
    }

    pub(crate) fn with_scheduler<R>(f: impl FnOnce(Option<&SchedulerContext>) -> R) -> R {
        Self::with_current(|current| {
            let Some(current) = current else {
                return f(None);
            };
            let scheduler = current.scheduler.borrow();
            f(scheduler.as_ref())
        })
    }

    pub(crate) fn scheduler(&self) -> Option<Ref<'_, SchedulerContext>> {
        Ref::filter_map(self.scheduler.borrow(), Option::as_ref).ok()
    }

    pub(crate) fn begin_executor_shutdown(dispatcher: &DispatcherClient, cause: ShutdownCause) {
        Self::with_current(|current| {
            if let Some(current) = current {
                current.shutdown_if_owned(dispatcher, cause);
            }
        });
    }

    pub(crate) fn shutdown_if_owned(&self, dispatcher: &DispatcherClient, cause: ShutdownCause) {
        if let Some(current) = self.scheduler().filter(|current| dispatcher.owns(current.thread())) {
            current.executor_shutdown.trigger(cause);
        }
    }

    pub(crate) fn on_spawn(target: &Thread, identity: TaskIdentity) -> Option<TaskObservers> {
        Self::with_scheduler(|current| current.and_then(|current| current.on_spawn(target, identity)))
    }

    pub(crate) fn on_panic(panic: arty_executor::TaskPanicPayload) -> (arty_executor::PanicAction, arty_executor::TaskPanicPayload) {
        let mut event = TaskPanic::new(panic);
        Self::with_scheduler(|current| {
            if let Some(current) = current {
                current.panic_hooks.execute(&mut event);
            }
        });
        event.into_parts()
    }

    pub(crate) fn install_hook(hook: HookRegistration, source: Option<&Thread>) {
        Self::with_scheduler(|current| {
            current
                .expect("a running worker retains its scheduler while processing hook registration")
                .install_hook(hook, source);
        });
    }

    pub(crate) fn clear_scheduler() {
        let scheduler = Self::with_current(|current| current.and_then(|current| current.scheduler.take()));
        drop(scheduler);
    }

    pub(crate) fn uninstall_driver_host() -> RuntimeDriverHost {
        Self::with_attached(|current| {
            current
                .driver_host
                .take()
                .expect("the task worker must uninstall the I/O driver host that it installed")
        })
    }

    pub(crate) fn driver_host(&self) -> Option<Ref<'_, RuntimeDriverHost>> {
        Ref::filter_map(self.driver_host.borrow(), Option::as_ref).ok()
    }

    pub(crate) fn active_driver(&self) -> Ref<'_, RuntimeDriverHost> {
        self.driver_host().expect("the running worker retains its I/O host")
    }

    pub(crate) fn with_driver_host<R>(f: impl FnOnce(&RuntimeDriverHost) -> R) -> R {
        Self::with_current(|current| current.and_then(Self::driver_host).as_deref().map(f))
            .expect("the task worker must install its I/O driver host before running")
    }

    pub(crate) fn try_with_driver_host<R>(f: impl FnOnce(&RuntimeDriverHost) -> R) -> Option<R> {
        Self::with_current(|current| current.and_then(Self::driver_host).as_deref().map(f))
    }

    #[cfg(test)]
    pub(crate) fn has_scheduler_context() -> bool {
        Self::with_scheduler(|current| current.is_some())
    }

    pub(crate) fn with_current<R>(f: impl FnOnce(Option<&Self>) -> R) -> R {
        ThreadContext::with(|ctx| f(ctx.and_then(ThreadContext::async_worker)))
    }

    pub(crate) fn with_attached<R>(f: impl FnOnce(&Self) -> R) -> R {
        Self::with_current(|current| f(current.expect("the worker thread attaches its local state before starting services")))
    }
}

/// Task worker state available while direct task registration is safe.
#[derive(Debug)]
pub(crate) struct SchedulerContext {
    context: Context,
    tasks: TaskSet,
    executor_shutdown: ExecutorShutdown,
    results: JoinHandlePool,
    spawn_hooks: LocalHooks<TaskSpawn>,
    panic_hooks: LocalHooks<TaskPanic>,
}

impl SchedulerContext {
    pub(crate) fn thread(&self) -> &Thread {
        self.context.thread()
    }

    pub(crate) fn tasks(&self) -> &TaskSet {
        &self.tasks
    }

    pub(crate) fn spawn<FF, F>(&self, future_factory: FF, options: SpawnOptions) -> JoinHandle<F::Output>
    where
        FF: FnOnce(Context) -> F + Send + 'static,
        F: Future + 'static,
        F::Output: Send + 'static,
    {
        if !self.spawn_hooks.is_empty() {
            return self.spawn_observed(future_factory, options);
        }

        let (handle, result_tx) = self.results.handle();
        let inner = DeferredTaskFactory::new(future_factory, self.context.clone());
        options.register(self.thread(), &self.tasks, inner, result_tx);
        handle
    }

    #[cold]
    fn spawn_observed<FF, F>(&self, future_factory: FF, options: SpawnOptions) -> JoinHandle<F::Output>
    where
        FF: FnOnce(Context) -> F + Send + 'static,
        F: Future + 'static,
        F::Output: Send + 'static,
    {
        let (handle, result_tx) = self.results.handle();
        let identity = options.identity();
        let observers = self.execute_spawn_hooks(self.thread(), identity);
        let inner = DeferredTaskFactory::new(future_factory, self.context.clone());
        options.observed_by(observers).register(self.thread(), &self.tasks, inner, result_tx);
        handle
    }

    pub(crate) fn install_hook(&self, hook: HookRegistration, source: Option<&Thread>) {
        match hook {
            HookRegistration::TaskSpawn(hook) => self.spawn_hooks.install(hook, source, self.thread()),
            HookRegistration::TaskPanic(hook) => self.panic_hooks.install(hook, source, self.thread()),
            HookRegistration::WorkerSpawn(mut hook) => {
                hook.relocate(source, self.thread());
                hook.execute(&mut WorkerSpawn::new(self.thread().clone()));
            }
        }
    }

    pub(crate) fn on_spawn(&self, target: &Thread, identity: TaskIdentity) -> Option<TaskObservers> {
        if self.spawn_hooks.is_empty() {
            return None;
        }
        self.execute_spawn_hooks(target, identity)
    }

    fn execute_spawn_hooks(&self, target: &Thread, identity: TaskIdentity) -> Option<TaskObservers> {
        let mut event = TaskSpawn::new(Some(self.thread().clone()), target.clone(), identity);
        self.spawn_hooks.execute(&mut event);
        event.into_observers()
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
// Public tasks cannot install partial TLS registrations or inspect local queue routing.
mod tests {
    use super::*;

    #[test]
    fn panic_without_installed_scheduler_defaults_to_shutdown() {
        let (action, panic) = LocalWorker::on_panic(Box::new(42_u32));

        assert_eq!(action, arty_executor::PanicAction::Shutdown);
        assert_eq!(*panic.downcast::<u32>().unwrap(), 42);
    }

    thread_local! {
        static EXTERNAL_OWNER: ExternalOwner = const { ExternalOwner };
    }

    struct ExternalOwner;

    impl Drop for ExternalOwner {
        fn drop(&mut self) {
            assert!(LocalWorker::try_with_driver_host(|_| ()).is_none());
        }
    }

    #[test]
    fn external_lookup_does_not_access_destroyed_worker_slot() {
        std::thread::spawn(|| {
            EXTERNAL_OWNER.with(|_| {});
            LocalWorker::with_scheduler(|_| ());
        })
        .join()
        .unwrap();
    }
}
