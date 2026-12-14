// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Bounded leases on immutable public cuts. The catalog never owns the input journal.

use super::{CounterCommit, JournalError, checkpoint::select_retained};
use parking_lot::Mutex;
use std::{num::NonZeroU16, ops::Deref, sync::Arc};

enum View<T> {
    Published(Vec<Arc<T>>),
    Unresolved,
    Closed,
}

impl<T> View<T> {
    fn history(&self) -> Result<&[Arc<T>], JournalError> {
        match self {
            Self::Published(history) => Ok(history),
            Self::Unresolved => Err(JournalError::PublicationUnresolved),
            Self::Closed => Err(JournalError::ReaderClosed),
        }
    }
}

struct State<T> {
    view: View<T>,
    in_use: u16,
}

pub(super) struct Reader<T> {
    incarnation: u128,
    limit: NonZeroU16,
    // Transport may drop its pin on another thread. Only selection, slot accounting
    // and replacing at most two Arc refs use the lock; no encoding or I/O holds it.
    state: Arc<Mutex<State<T>>>,
}

impl<T> Clone for Reader<T> {
    fn clone(&self) -> Self {
        Self {
            incarnation: self.incarnation,
            limit: self.limit,
            state: self.state.clone(),
        }
    }
}

impl<T> Reader<T> {
    pub(super) fn ready(&self) -> Result<(), JournalError> {
        self.state.lock().view.history().map(|_| ())
    }

    pub(super) fn pin(
        &self,
        at: Option<CounterCommit>,
        sequence: impl Fn(&T) -> u64,
    ) -> Result<Option<Lease<T>>, JournalError> {
        let mut state = self.state.lock();
        let Some(cut) = select_retained(state.view.history()?, self.incarnation, at, sequence)?
        else {
            return Ok(None);
        };
        if state.in_use == self.limit.get() {
            return Err(JournalError::ReadLimit {
                limit: self.limit.get(),
            });
        }
        let cut = Arc::clone(cut);
        state.in_use += 1;
        Ok(Some(Lease {
            cut,
            _slot: Slot(self.state.clone()),
        }))
    }
}

pub(super) struct Lease<T> {
    // Fields drop in order: release the cut before reusing its slot.
    cut: Arc<T>,
    _slot: Slot<T>,
}

impl<T> Deref for Lease<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.cut
    }
}

struct Slot<T>(Arc<Mutex<State<T>>>);
impl<T> Drop for Slot<T> {
    fn drop(&mut self) {
        self.0.lock().in_use -= 1;
    }
}

pub(super) struct Binding<T>(Reader<T>);

impl<T> Binding<T> {
    pub(super) fn new(incarnation: u128, limit: NonZeroU16, history: Vec<Arc<T>>) -> Self {
        Self(Reader {
            incarnation,
            limit,
            state: Arc::new(Mutex::new(State {
                view: View::Published(history),
                in_use: 0,
            })),
        })
    }
    pub(super) fn reader(&self, limit: NonZeroU16) -> Result<Reader<T>, JournalError> {
        if limit != self.0.limit {
            return Err(JournalError::Invalid(
                "snapshot routes must share one reader limit",
            ));
        }
        Ok(self.0.clone())
    }
}

impl<T> Drop for Binding<T> {
    fn drop(&mut self) {
        self.0.state.lock().view = View::Closed;
    }
}

// Keep the last confirmed head readable while staging. Losing the publishing
// future after ownership of the checkpoint passes to the worker fences new pins.
pub(super) struct Pending<'a, T>(Option<&'a Binding<T>>);

impl<'a, T> Pending<'a, T> {
    pub(super) const fn new(binding: Option<&'a Binding<T>>) -> Self {
        Self(binding)
    }
    pub(super) fn confirm(mut self, cuts: impl FnOnce(u128) -> Vec<Arc<T>>) {
        if let Some(binding) = self.0.take() {
            let view = View::Published(cuts(binding.0.incarnation));
            binding.0.state.lock().view = view;
        }
    }
    pub(super) fn confirm_unchanged(mut self) {
        let _ = self.0.take();
    }
}

impl<T> Drop for Pending<'_, T> {
    fn drop(&mut self) {
        if let Some(binding) = self.0 {
            binding.0.state.lock().view = View::Unresolved;
        }
    }
}
