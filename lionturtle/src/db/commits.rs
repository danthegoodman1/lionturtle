//! Writer in-flight tracking and lock-free commit ordering.

use parking_lot::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};

const INFLIGHT_SHARDS: usize = 16;

#[derive(Default)]
#[repr(align(128))]
struct PaddedCount(AtomicUsize);

/// A count of writers split across cache lines, so that writers on
/// different threads update different lines. It only needs to reach zero
/// once no writer can join.
#[derive(Default)]
pub(super) struct Inflight {
    shards: [PaddedCount; INFLIGHT_SHARDS],
    waiting: AtomicBool,
}

impl Inflight {
    /// The calling thread's shard.
    pub(super) fn shard() -> usize {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        thread_local! {
            static SHARD: usize = NEXT.fetch_add(1, Relaxed) % INFLIGHT_SHARDS;
        }
        SHARD.with(|s| *s)
    }

    /// Counts a writer in on `shard`.
    pub(super) fn enter(&self, shard: usize) {
        self.shards[shard].0.fetch_add(1, SeqCst);
    }

    pub(super) fn exit(&self, shard: usize) {
        self.shards[shard].0.fetch_sub(1, SeqCst);
        if self.waiting.load(SeqCst) && self.is_zero() {
            // SAFETY: no callback panics or calls into parking_lot.
            unsafe { parking_lot_core::unpark_all(self as *const Inflight as usize, parking_lot_core::DEFAULT_UNPARK_TOKEN) };
        }
    }

    fn is_zero(&self) -> bool {
        self.shards.iter().all(|c| c.0.load(SeqCst) == 0)
    }

    /// Waits until every writer counted into this memtable has exited.
    pub(super) fn wait_zero(&self) {
        if self.is_zero() {
            return;
        }
        for _ in 0..32 {
            std::hint::spin_loop();
            if self.is_zero() {
                return;
            }
        }
        self.waiting.store(true, SeqCst);
        let key = self as *const Inflight as usize;
        while !self.is_zero() {
            let validate = || !self.is_zero();
            // SAFETY: callback neither panics nor calls into parking_lot.
            unsafe {
                parking_lot_core::park(key, validate, || {}, |_, _| {}, parking_lot_core::DEFAULT_PARK_TOKEN, None);
            }
        }
        self.waiting.store(false, Relaxed);
    }
}

/// Batches between taking their sequence numbers and becoming visible.
///
/// A writer registers its batch under the writer lock, inserts its ops into
/// the memtable, and commits the batch; a get takes the newest version
/// whose batch has committed. A batch thus shows whole or not at all, and no
/// writer waits for another's inserts. `visible` trails behind as the prefix
/// of committed batches: every version at or below it is committed, and an
/// iterator reads that prefix as its snapshot.
///
/// Every commit writes `folded` and takes `fold_lock`, so they keep to
/// their own cache line, away from the writer lock.
#[repr(align(128))]
pub(super) struct Commits {
    /// Every batch ending at or below this sequence number has committed.
    pub(super) visible: AtomicU64,
    /// The last sequence number of the newest registered batch.
    pub(super) assigned: AtomicU64,
    /// Each in-flight batch, by ticket modulo the ring size.
    slots: Box<[CommitSlot]>,
    /// The oldest ticket not yet folded into `visible`.
    folded: AtomicU64,
    /// Held while folding committed batches into `visible`.
    fold_lock: Mutex<()>,
    /// Threads currently parked waiting for `visible` or `folded` to advance.
    waiters: AtomicUsize,
}

#[repr(align(128))]
#[derive(Default)]
struct CommitSlot {
    /// `ticket << 1`, plus one once the batch commits.
    state: AtomicU64,
    /// The batch's last sequence number.
    last: AtomicU64,
}

/// Batches that may be in flight at once. Each writer thread has at most
/// one, and a turn at the writer lock registers at most [`super::TURN_LIMIT`].
pub(super) const COMMIT_RING: u64 = 1024;

/// Brief spin iterations before parking on `Commits` progress.
const COMMIT_SPINS: u32 = 32;

impl Commits {
    /// Tickets start at 1, so an empty slot names no batch.
    pub(super) fn new(visible: u64) -> Self {
        Self {
            visible: AtomicU64::new(visible),
            assigned: AtomicU64::new(visible),
            slots: (0..COMMIT_RING).map(|_| CommitSlot::default()).collect(),
            folded: AtomicU64::new(1),
            fold_lock: Mutex::new(()),
            waiters: AtomicUsize::new(0),
        }
    }

    fn slot(&self, ticket: u64) -> &CommitSlot {
        &self.slots[(ticket % COMMIT_RING) as usize]
    }

    /// Registers batch `ticket`, ending at sequence number `last`. Called
    /// under the writer lock, in ticket order.
    pub(super) fn register(&self, ticket: u64, last: u64) {
        // A slot is reused once the batch a ring earlier has folded.
        if self.folded.load(Acquire) + COMMIT_RING <= ticket {
            self.wait_until(|| self.folded.load(Acquire) + COMMIT_RING > ticket);
        }
        let slot = self.slot(ticket);
        slot.last.store(last, Relaxed);
        slot.state.store(ticket << 1, Release);
        self.assigned.store(last, Release);
    }

    /// Makes batch `ticket` visible.
    pub(super) fn commit(&self, ticket: u64) {
        self.slot(ticket).state.store(ticket << 1 | 1, SeqCst);
        std::sync::atomic::fence(SeqCst);
        self.fold();
    }

    /// Advances `visible` over the committed batches at the front.
    fn fold(&self) {
        let mut advanced = false;
        loop {
            let Some(guard) = self.fold_lock.try_lock() else { return };
            let mut t = self.folded.load(Relaxed);
            let start = t;
            loop {
                let slot = self.slot(t);
                if slot.state.load(Acquire) != t << 1 | 1 {
                    break;
                }
                self.visible.store(slot.last.load(Relaxed), Release);
                t += 1;
            }
            if t > start {
                self.folded.store(t, Release);
                advanced = true;
            }
            drop(guard);
            // A batch that committed while the lock was held, and found it
            // taken, leaves its folding to this thread.
            std::sync::atomic::fence(SeqCst);
            if self.slot(t).state.load(SeqCst) != t << 1 | 1 {
                break;
            }
        }
        if advanced && self.waiters.load(SeqCst) > 0 {
            // SAFETY: no callback panics or calls into parking_lot.
            unsafe { parking_lot_core::unpark_all(self as *const Commits as usize, parking_lot_core::DEFAULT_UNPARK_TOKEN) };
        }
    }

    /// Whether a get that loaded `visible` sees the version at `seq`
    /// written by batch `ticket`.
    pub(super) fn sees(&self, visible: u64, seq: u64, ticket: u64) -> bool {
        if seq <= visible {
            return true;
        }
        let state = self.slot(ticket).state.load(Acquire);
        // A later ticket in the slot means this batch folded long ago.
        state == ticket << 1 | 1 || state >> 1 > ticket
    }

    /// Waits until every batch ending at or below `upto` has committed.
    pub(super) fn wait_visible(&self, upto: u64) -> u64 {
        if self.visible.load(Acquire) < upto {
            self.wait_until(|| self.visible.load(Acquire) >= upto);
        }
        upto
    }

    /// Spins briefly and then parks until `done()` returns true.
    /// `done` must only read atomics (never lock into `parking_lot`).
    #[cold]
    fn wait_until(&self, done: impl Fn() -> bool) {
        self.fold();
        if done() {
            return;
        }
        for _ in 0..COMMIT_SPINS {
            std::hint::spin_loop();
            if done() {
                return;
            }
        }
        let key = self as *const Commits as usize;
        self.waiters.fetch_add(1, SeqCst);
        while !done() {
            // Fold outside `validate` (which runs under parking_lot's lock).
            self.fold();
            if done() {
                break;
            }
            let validate = || !done();
            // SAFETY: `validate` reads only atomics and never panics or calls
            // into `parking_lot`.
            unsafe {
                parking_lot_core::park(key, validate, || {}, |_, _| {}, parking_lot_core::DEFAULT_PARK_TOKEN, None);
            }
        }
        self.waiters.fetch_sub(1, Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    /// Parked waiters on `Commits::wait_visible` and `Commits::register` wake
    /// promptly when a delayed batch commits and folds.
    #[test]
    fn commits_park_and_wake_waiters() {
        let commits = Arc::new(Commits::new(0));
        commits.register(1, 10);
        commits.register(2, 20);
        // Batch 2 commits before batch 1, so `visible` stays at 0 until 1 commits.
        commits.commit(2);
        let c = commits.clone();
        let waiter = std::thread::spawn(move || c.wait_visible(20));
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert_eq!(commits.waiters.load(SeqCst), 1);
        commits.commit(1);
        assert_eq!(waiter.join().unwrap(), 20);
        assert_eq!(commits.waiters.load(SeqCst), 0);

        // Fill the commit ring so `register` must park until the oldest slot folds.
        let base = 3u64;
        for i in 0..COMMIT_RING {
            commits.register(base + i, 20 + i + 1);
        }
        let c = commits.clone();
        let reg = std::thread::spawn(move || {
            c.register(base + COMMIT_RING, 20 + COMMIT_RING + 1);
        });
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert_eq!(commits.waiters.load(SeqCst), 1);
        commits.commit(base);
        reg.join().unwrap();
        assert_eq!(commits.waiters.load(SeqCst), 0);
    }

    /// `Inflight::wait_zero` parks while writers remain active and wakes as
    /// soon as the last writer exits.
    #[test]
    fn inflight_wait_zero_parks_and_wakes() {
        let inflight = Arc::new(Inflight::default());
        inflight.enter(0);
        inflight.enter(1);
        let inf = inflight.clone();
        let waiter = std::thread::spawn(move || inf.wait_zero());
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert!(inflight.waiting.load(SeqCst));
        inflight.exit(0);
        std::thread::sleep(std::time::Duration::from_millis(10));
        assert!(inflight.waiting.load(SeqCst));
        inflight.exit(1);
        waiter.join().unwrap();
        assert!(!inflight.waiting.load(SeqCst));
    }
}
