// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use thread_aware::{Thread, ThreadAware};

use super::{ErasedHookFn, Hook};

type HookSnapshot<H> = Rc<Vec<Rc<ErasedHookFn<H>>>>;

#[derive(Debug)]
pub(crate) struct LocalHooks<H: Hook> {
    has_hooks: Cell<bool>,
    snapshot: RefCell<Option<HookSnapshot<H>>>,
}

impl<H: Hook> LocalHooks<H> {
    pub(crate) const fn new() -> Self {
        Self {
            has_hooks: Cell::new(false),
            snapshot: RefCell::new(None),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        !self.has_hooks.get()
    }

    pub(crate) fn install(&self, mut hook: ErasedHookFn<H>, source: Option<&Thread>, destination: &Thread) {
        hook.relocate(source, destination);
        Rc::make_mut(self.snapshot.borrow_mut().get_or_insert_with(Rc::default)).push(Rc::new(hook));
        self.has_hooks.set(true);
    }

    pub(crate) fn execute(&self, event: &mut H) {
        // A callback can install another hook. The current delivery retains its original list.
        let snapshot = self.snapshot.borrow().clone();
        if let Some(hooks) = snapshot {
            for hook in hooks.iter() {
                hook.execute(event);
            }
        }
    }
}
