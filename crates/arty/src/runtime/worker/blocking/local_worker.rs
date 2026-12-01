// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use performables::arc::Arc;

use crate::runtime::worker::{AttachedWorker, ThreadContext};

/// Blocking worker identity and monitoring state attached to each pool thread.
#[derive(Debug)]
pub(crate) struct LocalWorker {
    pool: super::PoolIdentity,
    monitoring: seismograph_runtime::blocking::Worker,
}

impl LocalWorker {
    pub(crate) fn new(pool: super::PoolIdentity, monitoring: seismograph_runtime::blocking::Worker) -> Self {
        Self { pool, monitoring }
    }

    pub(crate) fn monitoring(&self) -> &seismograph_runtime::blocking::Worker {
        &self.monitoring
    }

    pub(crate) fn install(pool: super::PoolIdentity, monitoring: seismograph_runtime::blocking::Worker) {
        attach(pool, monitoring);
    }

    pub(crate) fn with_monitoring<R>(run: impl FnOnce(Option<&seismograph_runtime::blocking::Worker>) -> R) -> R {
        with_monitoring(run)
    }

    pub(crate) fn is_current_pool(pool: &super::PoolIdentity) -> bool {
        is_current_pool(pool)
    }
}

pub(crate) fn attach(pool: super::PoolIdentity, monitoring: seismograph_runtime::blocking::Worker) {
    ThreadContext::attach(AttachedWorker::Blocking(LocalWorker::new(pool, monitoring)));
}

pub(crate) fn with_monitoring<R>(run: impl FnOnce(Option<&seismograph_runtime::blocking::Worker>) -> R) -> R {
    ThreadContext::with(|ctx| run(ctx.and_then(ThreadContext::blocking_worker).map(LocalWorker::monitoring)))
}

pub(crate) fn is_current_pool(pool: &super::PoolIdentity) -> bool {
    ThreadContext::with(
        |ctx| matches!(ctx.and_then(ThreadContext::blocking_worker), Some(current) if Arc::ptr_eq(&current.pool, pool)),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use super::*;

    struct TeardownProbe(mpsc::Sender<bool>);

    impl Drop for TeardownProbe {
        fn drop(&mut self) {
            self.0.send(with_monitoring(|worker| worker.is_none())).unwrap();
        }
    }

    thread_local! {
        static PROBE: std::cell::RefCell<Option<TeardownProbe>> = const { std::cell::RefCell::new(None) };
    }

    #[test]
    fn destroyed_tls_reports_missing_monitoring_instead_of_panicking() {
        let (sender, receiver) = mpsc::channel();
        std::thread::spawn(move || {
            PROBE.set(Some(TeardownProbe(sender)));
            ThreadContext::with(|_| {});
        })
        .join()
        .unwrap();

        assert!(receiver.recv().unwrap());
    }
}
