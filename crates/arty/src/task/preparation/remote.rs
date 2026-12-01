// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use std::cell::Cell;

use arty_executor::TaskSet;
use plurality::{Box as PoolBox, MultiPool, coerce};

use crate::task::Context;
use crate::task::handle::{JoinHandle, JoinHandlePool};
use crate::task::preparation::{DeferredTaskFactory, SpawnOptions, discard_panicking_drop};

struct TaskFactory<F> {
    pending: Option<F>,
}

impl<F> TaskFactory<F> {
    fn new(inner: F) -> Self {
        Self { pending: Some(inner) }
    }

    fn into_inner(mut self) -> F {
        self.pending.take().expect("a queued factory is consumed exactly once")
    }
}

impl<F> Drop for TaskFactory<F> {
    fn drop(&mut self) {
        let Some(factory) = self.pending.take() else {
            return;
        };
        discard_panicking_drop(factory);
    }
}

/// A future factory for a remote future scheduled from a different thread.
///
/// The factory must be `Send` so Arty can move it to the destination thread.
/// The future that it creates does not need to be `Send`.
///
/// The factory occupies a reusable slot in the submitting thread's storage
/// pool. Its owning handle can cross threads and outlive that pool. It does not
/// depend on the submitting thread stack.
///
/// The factory registers its future with the provided task set instead of
/// returning it. This keeps the concrete future type visible during
/// registration. The executor can then store the future inline in its task
/// storage pool. Returning the future requires a `Pin<Box<dyn Future>>` and a
/// heap allocation for every remote spawn.
type ErasedRemoteFutureFactory = dyn Fn(Context, &TaskSet) + Send;

pub(crate) struct RemoteFutureFactory {
    inner: PoolBox<ErasedRemoteFutureFactory>,
}

impl RemoteFutureFactory {
    pub(crate) fn new(pool: Option<&MultiPool>, factory: impl FnOnce(Context, &TaskSet) + Send + 'static) -> Self {
        let factory = Cell::new(Some(factory));
        // A pooled box cannot move an erased FnOnce out of its slot. Take the concrete
        // closure through Cell instead, without requiring its captures to be Unpin.
        let factory = move |cx: Context, tasks: &TaskSet| {
            factory.take().expect("a remote factory is registered exactly once")(cx, tasks);
        };
        let inner = match pool {
            Some(pool) => PoolBox::unsize(pool.alloc_box(factory), coerce!(dyn Fn(Context, &TaskSet) + Send)),
            None => Self::allocate_fallback(factory),
        };
        Self { inner }
    }

    #[cold]
    fn allocate_fallback(factory: impl Fn(Context, &TaskSet) + Send + 'static) -> PoolBox<ErasedRemoteFutureFactory> {
        let pool = MultiPool::new();
        PoolBox::unsize(pool.alloc_box(factory), coerce!(dyn Fn(Context, &TaskSet) + Send))
    }

    pub(crate) fn register(self, cx: Context, tasks: &TaskSet) {
        (self.inner)(cx, tasks);
    }
}

pub(crate) fn prepare_remote<FF, F>(
    factories: Option<&MultiPool>,
    result_pool: &JoinHandlePool,
    future_factory: FF,
    options: SpawnOptions,
) -> (RemoteFutureFactory, JoinHandle<F::Output>)
where
    FF: FnOnce(Context) -> F + Send + 'static,
    F: Future + 'static,
    F::Output: Send + 'static,
{
    let (handle, result_tx) = result_pool.handle();
    let future_factory = TaskFactory::new(future_factory);
    let future_factory = RemoteFutureFactory::new(factories, move |cx, tasks| {
        let future_factory = future_factory.into_inner();
        let destination = cx.thread().clone();
        let inner = DeferredTaskFactory::new(future_factory, cx);
        options.register(&destination, tasks, inner, result_tx);
    });
    (future_factory, handle)
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))] // Test scaffolding is not runtime behavior.
// Public spawning cannot inject missing TLS pools or inspect private result disposal.
mod tests {
    use std::cell::RefCell;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;

    use super::*;
    use crate::runtime::worker::SubmissionOrigin;

    thread_local! {
        static FACTORY_ON_DROP: RefCell<Option<FactoryOnDrop>> = const { RefCell::new(None) };
    }

    struct FactoryOnDrop(mpsc::Sender<()>);

    impl Drop for FactoryOnDrop {
        fn drop(&mut self) {
            SubmissionOrigin::with_current(|origin| {
                assert!(origin.factories().is_none());
                drop(RemoteFutureFactory::new(origin.factories(), |_, _| {}));
            });
            self.0.send(()).unwrap();
        }
    }

    #[test]
    fn remote_factory_reuses_its_pool_slot() {
        fn factory(_: Context, _: &TaskSet) {}

        let first = SubmissionOrigin::with_current(|origin| RemoteFutureFactory::new(origin.factories(), factory));
        let address = std::ptr::from_ref(&*first.inner).cast::<()>();
        let chunks = SubmissionOrigin::with_current(|origin| origin.factories().unwrap().chunks_allocated());
        drop(first);
        let second = SubmissionOrigin::with_current(|origin| RemoteFutureFactory::new(origin.factories(), factory));

        assert_eq!(std::ptr::from_ref(&*second.inner).cast::<()>(), address);
        assert_eq!(
            SubmissionOrigin::with_current(|origin| origin.factories().unwrap().chunks_allocated()),
            chunks
        );
    }

    #[test]
    fn remote_factory_falls_back_during_thread_local_destruction() {
        let (completed, observed) = mpsc::channel();
        std::thread::spawn(move || {
            FACTORY_ON_DROP.with(|slot| {
                assert!(slot.replace(Some(FactoryOnDrop(completed))).is_none());
            });
            SubmissionOrigin::with_current(|origin| assert!(origin.factories().is_some()));
        })
        .join()
        .unwrap();

        observed.recv_timeout(testing_aids::TEST_TIMEOUT).unwrap();
    }

    #[test]
    fn queued_factory_disposes_a_panicking_factory_without_unwinding() {
        let dropped = AtomicBool::new(false);
        let result = catch_unwind(AssertUnwindSafe(|| {
            struct PanicOnDrop<'a>(&'a AtomicBool);

            impl Drop for PanicOnDrop<'_> {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::Release);
                    panic!("factory drop");
                }
            }

            drop(TaskFactory::new(PanicOnDrop(&dropped)));
        }));
        result.unwrap();
        assert!(dropped.load(Ordering::Acquire));
    }
}
