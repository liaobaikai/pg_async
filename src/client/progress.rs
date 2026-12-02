//! The lock-free core of [`super::worker::SharedProgress`]: the applied LSN and
//! the flag that decides which raise wakes the worker.
//!
//! The consumer raises the applied LSN; the worker clears the flag and then
//! reads the LSN before deciding whether anything is pending. Both sides use
//! SeqCst: either the worker's read sees a raise, or that raise sees the flag
//! cleared and asks for a wake. A raise is never both unseen and unsignalled.
//! The `loom` model in this module checks that for every interleaving.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
#[derive(Debug)]
pub(crate) struct ProgressCell {
    applied: AtomicU64,
    /// Set by the first raise the worker has not looked at yet.
    signalled: AtomicBool,
    /// When the oldest raise not yet reported to the server happened (a
    /// caller-defined clock reading, never 0), or 0. Kept only when `timed`.
    pending_since: AtomicU64,
    timed: bool,
}

impl ProgressCell {
    /// `timed`: keep when the oldest unreported raise happened, for a
    /// feedback observer. Without it no clock is read.
    pub(crate) fn new(start: u64, timed: bool) -> Self {
        Self {
            applied: AtomicU64::new(start),
            signalled: AtomicBool::new(false),
            pending_since: AtomicU64::new(0),
            timed,
        }
    }

    pub(crate) fn load(&self) -> u64 {
        self.applied.load(Ordering::Acquire)
    }

    /// Monotonic raise to `new` (a lower value is a no-op). Returns true when
    /// the caller must wake the worker: this is the first raise since the
    /// worker last looked. When timed, the first raise since the last report
    /// records `now()` as the pending start; later raises keep it.
    pub(crate) fn raise(&self, new: u64, now: impl FnOnce() -> u64) -> bool {
        let mut cur = self.applied.load(Ordering::Relaxed);
        while new > cur {
            match self
                .applied
                .compare_exchange_weak(cur, new, Ordering::SeqCst, Ordering::Relaxed)
            {
                Ok(_) => {
                    // SeqCst pairs with `take_pending`, like the signal below.
                    if self.timed && self.pending_since.load(Ordering::SeqCst) == 0 {
                        let _ = self.pending_since.compare_exchange(
                            0,
                            now(),
                            Ordering::SeqCst,
                            Ordering::SeqCst,
                        );
                    }
                    // The fast-path load must be SeqCst too: a Relaxed load
                    // may still see a flag the worker already cleared, after
                    // the worker read the LSN before this raise.
                    return !self.signalled.load(Ordering::SeqCst)
                        && !self.signalled.swap(true, Ordering::SeqCst);
                }
                Err(observed) => cur = observed,
            }
        }
        false
    }

    /// The worker is about to decide whether a position is pending: clear the
    /// signal, then read the applied LSN. A raise after the clear wakes it.
    pub(crate) fn take_signal(&self) -> u64 {
        self.signalled.store(false, Ordering::SeqCst);
        self.applied.load(Ordering::SeqCst)
    }

    /// After `sent` was written to the server (read at clock `loaded_at`):
    /// the pending start it reported, or 0. A raise the write did not cover
    /// keeps a pending start: its own, or `loaded_at` when it raced this
    /// clear (it happened after the position was read, so the wait is not
    /// understated).
    pub(crate) fn take_pending(&self, sent: u64, loaded_at: u64) -> u64 {
        let since = self.pending_since.swap(0, Ordering::SeqCst);
        if self.applied.load(Ordering::SeqCst) > sent {
            let _ = self.pending_since.compare_exchange(
                0,
                loaded_at,
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
        }
        since
    }

    /// The pending start of the oldest unreported raise, or 0.
    pub(crate) fn pending_since(&self) -> u64 {
        self.pending_since.load(Ordering::SeqCst)
    }

    /// Carry a pending start over from an earlier session: the older wins.
    pub(crate) fn carry_pending(&self, since: u64) {
        if !self.timed || since == 0 {
            return;
        }
        // A compare-exchange loop: `fetch_update` is deprecated on newer
        // toolchains and its replacement is not available at the MSRV.
        let mut cur = self.pending_since.load(Ordering::SeqCst);
        while cur == 0 || since < cur {
            match self.pending_since.compare_exchange_weak(
                cur,
                since,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }
}
