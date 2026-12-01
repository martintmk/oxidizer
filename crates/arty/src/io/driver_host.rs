// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use std::task::Waker;
use std::time::Duration;

use arty_io_core::IoContext;
use arty_io_host::{DriverHost, IoRuntime};
use thread_aware::Thread;

use super::handle::{fail_runtime, runtime_error};
use crate::runtime::Error;
use crate::runtime::dispatch::DispatcherClient;
use crate::runtime::worker::asynchronous::LocalWorker;

/// Adapter between a task worker's lifecycle and `arty_io_host`.
///
/// The adapter owns the host in worker TLS so lookup does not extend its
/// lifetime beyond worker shutdown. It also binds lookups to one runtime and
/// worker and translates fatal host failures into Arty runtime shutdown.
#[derive(Debug)]
pub(crate) struct RuntimeDriverHost {
    runtime: IoRuntime,
    dispatcher: DispatcherClient,
    thread: Thread,
    host: DriverHost,
}

impl RuntimeDriverHost {
    pub(crate) fn new(runtime: &IoRuntime, dispatcher: DispatcherClient, thread: &Thread, owner_waker: Waker) -> (Self, Waker) {
        let driver_host = runtime
            .clone()
            .driver_host(thread.clone(), owner_waker)
            .expect("the worker creates its I/O host on the thread identified by its own coordinate");
        let waker = driver_host.waker();
        (
            Self {
                runtime: runtime.to_owned(),
                dispatcher,
                thread: thread.to_owned(),
                host: driver_host,
            },
            waker,
        )
    }

    pub(crate) fn uninstall() -> Self {
        LocalWorker::uninstall_driver_host()
    }

    pub(crate) fn has_primary(&self) -> bool {
        self.host.has_primary()
    }

    pub(crate) fn matches(&self, runtime: &IoRuntime, thread: &Thread) -> bool {
        self.runtime == *runtime && self.thread == *thread
    }

    pub(crate) fn context<C>(&self, local: &LocalWorker, options: &C::ContextOptions) -> Result<C, Error>
    where
        C: IoContext,
        C::ContextOptions: Clone,
    {
        let context = self
            .host
            .context::<C>(options.clone())
            .map_err(|error| fail_runtime(&self.dispatcher, local, error))?;
        runtime_error(&self.dispatcher).map_or(Ok(context), Err)
    }

    pub(crate) fn execute_cycle(&self, local: &LocalWorker, max_wait: Duration) -> Result<(), Error> {
        self.host
            .execute_cycle(max_wait)
            .map_err(|error| fail_runtime(&self.dispatcher, local, error))
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))] // Test scaffolding is not runtime behavior.
// Public I/O access cannot manually install hosts or inspect their primary-driver bookkeeping.
mod tests {
    use std::error::Error as _;

    use arty_io_core::{Cycle, Driver, DriverError, DriverOptions};
    use thread_aware::{ThreadAware, ThreadBuilder};
    use tick::runtime::InactiveClock;

    use super::*;
    use crate::io::Io;
    use crate::runtime::worker::WorkerExecutor;
    use crate::task::Context;

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct TestContext {
        fail_cycle: bool,
    }

    impl ThreadAware for TestContext {
        fn relocate(&mut self, _source: Option<&Thread>, _destination: &Thread) {}
    }

    impl IoContext for TestContext {
        type ContextOptions = bool;
        type Driver = TestDriver;

        fn new(options: Self::ContextOptions) -> Self {
            Self { fail_cycle: options }
        }

        fn driver(&mut self, _options: DriverOptions) -> Result<Self::Driver, DriverError> {
            Ok(TestDriver {
                fail_cycle: self.fail_cycle,
            })
        }
    }

    struct TestDriver {
        fail_cycle: bool,
    }

    impl Driver for TestDriver {
        fn waker(&self) -> Waker {
            Waker::noop().clone()
        }

        fn execute_cycle(&mut self, _cycle: &mut Cycle) -> Result<(), DriverError> {
            if self.fail_cycle {
                return Err(DriverError::from_message("cycle failed"));
            }
            Ok(())
        }

        fn shutdown(self) -> Result<(), DriverError> {
            Ok(())
        }
    }

    struct InstalledHost {
        installed: bool,
        executor: Option<WorkerExecutor>,
    }

    impl Drop for InstalledHost {
        fn drop(&mut self) {
            LocalWorker::clear_scheduler();
            if let Some(executor) = self.executor.take() {
                executor.shutdown().trigger(arty_executor::ShutdownCause::default());
                drop(executor);
            }
            if self.installed {
                drop(RuntimeDriverHost::uninstall());
            }
        }
    }

    fn host() -> (IoRuntime, Thread, InstalledHost) {
        let thread = ThreadBuilder::default().build(std::thread::current().id());
        let runtime = IoRuntime::new(observed::Sink::noop());
        let dispatcher = DispatcherClient::for_test(&thread);
        let monitoring = dispatcher
            .monitoring()
            .async_worker(seismograph_runtime::WorkerMetadata::new(seismograph_runtime::WorkerRole::Core));
        let io = Io::new(runtime.clone(), dispatcher.clone(), thread.clone());
        let (clock, _clock_driver) = InactiveClock::new_isolated().activate(Waker::noop().clone());
        let context = Context::new(dispatcher.clone(), clock, io, thread.clone());
        let executor = WorkerExecutor::builder().build();
        let (driver_host, _driver_waker) = RuntimeDriverHost::new(&runtime, dispatcher, &thread, Waker::noop().clone());
        LocalWorker::install(monitoring, context, executor.tasks(), executor.shutdown(), driver_host, Vec::new());
        (
            runtime,
            thread,
            InstalledHost {
                installed: true,
                executor: Some(executor),
            },
        )
    }

    #[test]
    fn current_host_requires_matching_runtime_and_thread() {
        let (runtime, thread, _host) = host();

        assert!(LocalWorker::try_with_driver_host(|host| host.matches(&runtime, &thread)).unwrap());

        let other_runtime = IoRuntime::new(observed::Sink::noop());
        assert!(!LocalWorker::try_with_driver_host(|host| host.matches(&other_runtime, &thread)).unwrap());

        let other_thread = ThreadBuilder::default().build(std::thread::current().id());
        assert!(!LocalWorker::try_with_driver_host(|host| host.matches(&runtime, &other_thread)).unwrap());
    }

    #[test]
    fn uninstall_removes_current_host() {
        let (_, _, mut host) = host();

        let uninstalled = RuntimeDriverHost::uninstall();
        host.installed = false;

        assert!(LocalWorker::try_with_driver_host(|_| ()).is_none());
        drop(uninstalled);
    }

    #[test]
    fn current_context_is_returned_from_the_matching_host() {
        let (_, _, _host) = host();
        let context = LocalWorker::with_attached(|local| local.driver_host().unwrap().context::<TestContext>(local, &false)).unwrap();

        assert_eq!(context, TestContext { fail_cycle: false });
    }

    #[test]
    fn primary_driver_state_changes_after_context_initialization() {
        let (_, _, _host) = host();
        LocalWorker::with_attached(|local| {
            let host = local.driver_host().unwrap();
            let before = host.has_primary();
            host.context::<TestContext>(local, &false).unwrap();
            assert_eq!((before, host.has_primary()), (false, true));
        });
    }

    #[test]
    fn driver_cycle_failures_are_returned() {
        let (_, _, _host) = host();
        let error = LocalWorker::with_attached(|local| {
            let host = local.driver_host().unwrap();
            host.context::<TestContext>(local, &true).unwrap();
            host.execute_cycle(local, Duration::ZERO).unwrap_err()
        });

        assert_eq!(error.source().unwrap().to_string(), "cycle failed");
    }
}
