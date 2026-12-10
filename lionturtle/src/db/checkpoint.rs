//! Background checkpoint pipeline: batch building, tree apply, commit, and epoch reclamation.

use super::{FIRST_CHECKPOINT_IO, Inner, LiveVersion, Mem, PACE_SHARE, PREPARE_LOG_SECS, Version, since};
use crate::blob::BlobPtr;
use crate::error::{Error, Result};
use crate::page::{EntryRef, PageBuilder};
use crate::pagestore::{PagePtr, Superblock};
use crate::rangedel::FrozenDeletes;
use crate::tree::io::{DataPage, Pace, PageIo};
use crate::tree::{self, Ctx, Subtree};
use crate::wal;
use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering::*;
use std::sync::mpsc::Receiver;

/// Holds the pages that became garbage when the checkpoint after this epoch
/// committed. They return to the allocator when this epoch drops, which
/// happens only after every older epoch has dropped, because each epoch
/// keeps the next one alive.
pub(super) struct Epoch {
    io: Arc<PageIo>,
    garbage: Mutex<Garbage>,
    next: Mutex<Option<Arc<Epoch>>>,
}

/// Slots no durable tree references: pages, and blobs.
#[derive(Default)]
struct Garbage {
    pages: Vec<PagePtr>,
    blobs: Vec<PagePtr>,
}

impl Epoch {
    pub(super) fn new(io: Arc<PageIo>) -> Self {
        Self { io, garbage: Mutex::new(Garbage::default()), next: Mutex::new(None) }
    }

    fn retire(&self, garbage: Garbage, next: Arc<Epoch>) {
        *self.garbage.lock() = garbage;
        *self.next.lock() = Some(next);
    }
}

impl Drop for Epoch {
    fn drop(&mut self) {
        // Free iteratively: dropping a long chain recursively could overflow
        // the stack.
        let mut garbage = std::mem::take(self.garbage.get_mut());
        let mut next = self.next.get_mut().take();
        loop {
            for ptr in &garbage.pages {
                self.io.evict(ptr.id);
            }
            for ptr in &garbage.blobs {
                self.io.evict_blob(ptr.id);
            }
            self.io.store.free(garbage.pages);
            self.io.blobs.free(garbage.blobs);
            let Some(arc) = next else { break };
            match Arc::try_unwrap(arc) {
                Ok(mut e) => {
                    garbage = std::mem::take(e.garbage.get_mut());
                    next = e.next.get_mut().take();
                }
                Err(_) => break,
            }
        }
    }
}

pub(super) struct Durable {
    pub(super) sb: Superblock,
    pub(super) live: HashSet<PagePtr>,
    pub(super) blobs: BlobRefs,
    pub(super) epoch: Arc<Epoch>,
}

/// The blobs the durable tree references. A blob stays allocated while any
/// page of the tree lists it. A flush copies an entry to a child and leaves
/// the original in its segment's page, so two pages can list one blob.
#[derive(Default)]
pub(super) struct BlobRefs {
    /// The tree's pages that list blobs.
    pages: HashMap<PagePtr, Arc<DataPage>>,
    /// How many of those pages list each blob.
    pub(super) counts: HashMap<BlobPtr, u32>,
    /// Bytes the blobs occupy, as stored.
    pub(super) bytes: u64,
}

impl BlobRefs {
    /// Counts the blobs `page` lists, unless they are counted already.
    fn add(&mut self, page: Arc<DataPage>) {
        let ptr = page.ptr().expect("a durable page is written");
        if self.pages.contains_key(&ptr) {
            return;
        }
        for blob in page.meta.blobs() {
            let count = self.counts.entry(blob).or_insert(0);
            if *count == 0 {
                self.bytes += blob.len as u64;
            }
            *count += 1;
        }
        self.pages.insert(ptr, page);
    }

    /// Stops counting the blobs that the page at `ptr` lists, and adds the
    /// slot of each blob no page lists any more to `dead`.
    fn remove(&mut self, ptr: &PagePtr, dead: &mut Vec<PagePtr>) {
        let Some(page) = self.pages.remove(ptr) else { return };
        for blob in page.meta.blobs() {
            let count = self.counts.get_mut(&blob).expect("a listed blob is counted");
            *count -= 1;
            if *count == 0 {
                self.counts.remove(&blob);
                self.bytes -= blob.len as u64;
                dead.push(blob.page_ptr());
            }
        }
    }

    /// Counts the blobs of every page in `pages`.
    pub(super) fn of(pages: Vec<Arc<DataPage>>) -> Self {
        let mut refs = Self::default();
        pages.into_iter().for_each(|p| refs.add(p));
        refs
    }
}

/// The applier's view: the newest tree, which may be ahead of the committed
/// one by checkpoints still waiting to commit.
pub(super) struct Applier {
    pub(super) root: Option<Subtree>,
    pub(super) last_applied: u64,
}

/// A checkpoint whose pages are written but not yet synced and committed.
pub(super) struct Applied {
    mem: Arc<Mem>,
    pub(super) root: Option<Subtree>,
    /// Pages written while the checkpoint applied. Any that a later batch
    /// superseded are garbage no committed tree references.
    pub(super) written: Vec<PagePtr>,
    /// Every blob written for the memtable: by its writers before they
    /// logged, and by the checkpoint for large values that arrived without
    /// one. Those the new tree leaves unreferenced are garbage: their puts
    /// were overwritten or deleted within the memtable.
    pub(super) blobs: Vec<BlobPtr>,
    /// Whether the checkpoint wrote any of them.
    wrote_blobs: bool,
}

/// An applied checkpoint's tree and the pages it wrote while applying.
type Checkpointed = (Option<Subtree>, Vec<PagePtr>);

/// The blobs written while cutting a checkpoint's batches.
type Built = Vec<BlobPtr>;

impl Inner {
    /// Runs one pipeline stage until shutdown or failure.
    pub(super) fn stage_loop(self: Arc<Self>, stage: Stage) {
        loop {
            // The committer also wakes to give memtable memory that has
            // gone unused back to the system.
            let trim_in = matches!(stage, Stage::Commit).then(|| self.mem_pool.trim().unwrap_or(crate::arena::TRIM_INTERVAL));
            let mut timed_out = false;
            {
                let mut g = self.signal_lock.lock();
                while !timed_out && !self.stage_ready(stage) && !self.shutdown.load(SeqCst) && !self.poisoned.load(SeqCst) {
                    match trim_in {
                        Some(wait) => timed_out = self.signal.wait_for(&mut g, wait).timed_out(),
                        None => self.signal.wait(&mut g),
                    }
                }
            }
            if self.shutdown.load(SeqCst) || self.poisoned.load(SeqCst) {
                return;
            }
            if timed_out {
                continue;
            }
            let r = match stage {
                Stage::Apply => self.apply_step(),
                Stage::Commit => self.commit_step(),
                // After a failed write, segments grow as they are written.
                Stage::PrepareLog if self.prepare_log() => Ok(true),
                Stage::PrepareLog => return,
            };
            if self.poison_on_err(r).is_err() {
                return;
            }
            self.notify();
        }
    }

    fn stage_ready(&self, stage: Stage) -> bool {
        match stage {
            // Apply ahead of the committer by at most one checkpoint.
            Stage::Apply => {
                let idle = self.pending.lock().is_empty();
                idle && self.next_to_apply().is_some()
            }
            Stage::Commit => !self.pending.lock().is_empty(),
            Stage::PrepareLog => self.recycler.is_empty(),
        }
    }

    /// Writes a log segment of zeros for a coming memtable to take, paced
    /// to stay ahead of the active memtable's filling at twice its pace,
    /// and to finish within [`PREPARE_LOG_SECS`] regardless. Returns
    /// whether it wrote one.
    fn prepare_log(&self) -> bool {
        let len = self.recycler.segment_len(self.opts.log_segment_len());
        let limit = self.opts.memtable_limit() as f64;
        let began = std::time::Instant::now();
        self.recycler.prepare(&*self.storage, len, |written| {
            loop {
                if self.shutdown.load(SeqCst) || self.poisoned.load(SeqCst) {
                    return false;
                }
                let filled = self.version.load().active.bytes() as f64 / limit;
                let share = (began.elapsed().as_secs_f64() / PREPARE_LOG_SECS).max(filled * 2.0);
                if written as f64 <= share * len as f64 {
                    return true;
                }
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        })
    }

    /// The oldest frozen memtable not yet applied.
    fn next_to_apply(&self) -> Option<Arc<Mem>> {
        let last = self.applier.lock().last_applied;
        self.version.load().frozen.iter().rev().find(|m| m.id > last).cloned()
    }

    /// Cuts a frozen memtable into sorted batches of about one leaf each and
    /// hands each to `send`, stopping early if it returns false.
    ///
    /// With the memtable's range deletes, the batches leave out the entries
    /// a newer range delete covers, and carry a tombstone for each key of
    /// `tombstones`, the tree's keys the range deletes left, unless the
    /// memtable has a newer entry for it.
    ///
    /// An entry whose value is at least [`Options::blob_threshold`] bytes
    /// carries a pointer to its blob: the one its writer wrote, or one
    /// written as the entry is cut, for a value that arrived without one,
    /// as when the threshold was higher when its put was logged. Returns
    /// the blobs written here.
    fn build_batches(
        &self,
        mem: &Mem,
        deletes: Option<&FrozenDeletes>,
        tombstones: &[Bytes],
        send: &mut dyn FnMut(Arc<DataPage>) -> bool,
    ) -> Result<Built> {
        let mut b = Batcher::new(self, mem.blobs.lock().iter().copied().collect(), send);
        let Some(deletes) = deletes else {
            mem.table.for_each(&mut |key, value, seq| b.push(key, value, seq));
            return b.finish();
        };
        let mut cover = deletes.cursor();
        let mut t = 0;
        mem.table.for_each(&mut |key, value, seq| {
            while t < tombstones.len() && tombstones[t][..] < *key {
                b.push(&tombstones[t], None, 0);
                t += 1;
            }
            let hidden = cover.newest(key) > seq;
            let in_tree = t < tombstones.len() && tombstones[t][..] == *key;
            t += in_tree as usize;
            match (hidden, in_tree) {
                (false, _) => b.push(key, value, seq),
                (true, true) => b.push(key, None, 0),
                (true, false) => {}
            }
        });
        for key in &tombstones[t..] {
            b.push(key, None, 0);
        }
        b.finish()
    }

    /// Runs `f` on the store's merge pool, if it has one.
    fn in_pool<T: Send>(&self, f: impl FnOnce() -> T + Send) -> T {
        match &self.merge_pool {
            Some(pool) => pool.install(f),
            None => f(),
        }
    }

    pub(super) fn checkpoint_step(&self) -> Result<bool> {
        let r = if !self.pending.lock().is_empty() { self.commit_step() } else { self.apply_step() };
        let r = self.poison_on_err(r);
        self.notify();
        self.mem_pool.trim();
        r
    }

    /// Applies the oldest unapplied frozen memtable to the newest tree and
    /// writes the resulting pages, leaving the checkpoint for the committer.
    fn apply_step(&self) -> Result<bool> {
        self.check_poisoned()?;
        let mut applier = self.applier.lock();
        let Some(mem) = self.version.load().frozen.iter().rev().find(|m| m.id > applier.last_applied).cloned() else {
            return Ok(false);
        };
        mem.inflight.wait_zero();
        let ctx = Ctx { cfg: &self.opts.tree, io: &self.io, next_page_id: &self.next_page_id };
        // Pace the checkpoint of a memtable that filled, if no other frozen
        // memtable waits behind it, expecting as much I/O as the largest of
        // the last few checkpoints, or FIRST_CHECKPOINT_IO times its memtable
        // after open. One a caller froze early runs at full speed, as does
        // one whose writers waited on the checkpoint before it: when writers
        // outrun checkpoints, every checkpoint is late.
        let expected = self.checkpoint_io.lock().iter().copied().max().unwrap_or_else(|| mem.bytes() * FIRST_CHECKPOINT_IO);
        let version = self.version.load();
        if self.opts.pace_checkpoints
            && self.opts.background
            && expected > 0
            && version.frozen.len() == 1
            && !mem.waited.load(Relaxed)
            && let Some(filled) = mem.filled.get()
        {
            let active = version.active.clone();
            let limit = self.opts.memtable_limit() as f64;
            self.io.pacer.start(Pace {
                expected,
                target: filled.duration_since(mem.created).mul_f64(PACE_SHARE),
                progress: Box::new(move || active.bytes() as f64 / limit),
                fill: PACE_SHARE,
            });
        }
        drop(version);
        let io_bytes = || {
            let c = &self.io.counters;
            c.span_read_bytes.load(Relaxed) + c.page_bytes_written.load(Relaxed) + c.checkpoint_blob_bytes.load(Relaxed)
        };
        let io_before = io_bytes();
        // The memtable's range deletes go first: everything in the tree is
        // older than they are.
        let deletes = mem.ranges.load().map(|i| FrozenDeletes::new(i.all().cloned().collect()));
        let (root, tombstones) = match &deletes {
            None => (applier.root.clone(), Vec::new()),
            Some(d) => {
                let t = std::time::Instant::now();
                let (ranges, base) = (d.ranges(), applier.root.clone());
                let deleted = self.in_pool(|| -> Result<_> {
                    let root = tree::delete_ranges(&ctx, base.as_ref(), &ranges)?;
                    let left = tree::live_keys(&self.io, root.as_ref(), &ranges, self.opts.tree.parallel)?;
                    Ok((root, left))
                });
                self.timing.apply_ns.fetch_add(since(t), Relaxed);
                match deleted {
                    Ok(out) => out,
                    Err(e) => {
                        self.io.pacer.stop();
                        return Err(e);
                    }
                }
            }
        };
        let apply = |batches| {
            let root = root.clone();
            if self.opts.background { self.apply_writing(&ctx, root, batches) } else { self.apply_then_write(&ctx, root, batches) }
        };
        let run = |rx| self.in_pool(|| apply(rx));
        let (applied, built) = if self.opts.background {
            // Another thread cuts the batches while this one applies them,
            // one batch ahead, so the checkpoint never holds a copy of the
            // memtable.
            std::thread::scope(|scope| {
                let (tx, rx) = std::sync::mpsc::sync_channel(1);
                let frozen = &*mem;
                let builder = scope.spawn(move || {
                    let t = std::time::Instant::now();
                    let mut blocked = 0;
                    let built = self.build_batches(frozen, deletes.as_ref(), &tombstones, &mut |batch| {
                        let t = std::time::Instant::now();
                        let open = tx.send(batch).is_ok();
                        blocked += since(t);
                        open
                    });
                    self.timing.build_ns.fetch_add(since(t) - blocked, Relaxed);
                    built
                });
                let applied = run(rx);
                (applied, builder.join().expect("batch builder panicked"))
            })
        } else {
            // Cut every batch first, so page ids, and with them simulated
            // runs, stay deterministic.
            let (tx, rx) = std::sync::mpsc::channel();
            let t = std::time::Instant::now();
            let built = self.build_batches(&mem, deletes.as_ref(), &tombstones, &mut |batch| tx.send(batch).is_ok());
            self.timing.build_ns.fetch_add(since(t), Relaxed);
            drop(tx);
            (run(rx), built)
        };
        self.io.pacer.stop();
        let mut blobs = built?;
        let wrote_blobs = !blobs.is_empty();
        let (root, written) = applied?;
        blobs.extend(mem.blobs.lock().iter().map(|&(_, blob)| blob));
        let mut recent = self.checkpoint_io.lock();
        if recent.len() == 3 {
            recent.pop_front();
        }
        recent.push_back(io_bytes() - io_before);
        drop(recent);
        applier.root = root.clone();
        applier.last_applied = mem.id;
        self.pending.lock().push_back(Applied { mem, root, written, blobs, wrote_blobs });
        Ok(true)
    }

    /// Applies a checkpoint's batches while writer threads write the pages
    /// each leaves below the root, so the checkpoint's writes overlap its
    /// merges and the pacer can spread them over the whole checkpoint. The
    /// newest quarter of the cache in queued pages waits, so a page a later
    /// batch supersedes goes unwritten. Queued pages stay within half the
    /// cache: past that, applying waits.
    fn apply_writing(&self, ctx: &Ctx, mut root: Option<Subtree>, batches: Receiver<Arc<DataPage>>) -> Result<Checkpointed> {
        std::thread::scope(|scope| {
            let mut writer = tree::PageWriter::spawn(scope, ctx.io, self.opts.cache_bytes / 4, &self.timing.write_ns);
            let mut applied = Ok(());
            for batch in batches {
                let t = std::time::Instant::now();
                match tree::apply_batch(ctx, root.as_ref(), batch) {
                    Ok(r) => root = r,
                    Err(e) => {
                        applied = Err(e);
                        break;
                    }
                }
                self.timing.apply_ns.fetch_add(since(t), Relaxed);
                if let Some(r) = &root {
                    writer.queue(tree::unwritten_below_root(r));
                }
                if !writer.wait_below(self.opts.cache_bytes / 2) {
                    break;
                }
            }
            if applied.is_ok()
                && let Some(r) = &root
            {
                writer.queue(tree::unwritten(r));
            }
            let written = writer.finish();
            applied?;
            let written = written?;
            if let Some(r) = &root {
                tree::write_nodes(ctx, r)?;
            }
            Ok((root, written))
        })
    }

    /// Applies a checkpoint's batches and writes its pages on this thread,
    /// in an order that depends only on the batches.
    fn apply_then_write(&self, ctx: &Ctx, mut root: Option<Subtree>, batches: Receiver<Arc<DataPage>>) -> Result<Checkpointed> {
        let mut early = Vec::new();
        for batch in batches {
            let t = std::time::Instant::now();
            root = tree::apply_batch(ctx, root.as_ref(), batch)?;
            self.timing.apply_ns.fetch_add(since(t), Relaxed);
            // Pages a checkpoint has yet to write count against half the
            // cache: past that, write the new pages below the root now
            // rather than hold them all until the checkpoint ends. A later
            // batch may still supersede one, wasting its write, so a large
            // cache keeps them all in memory.
            if let Some(r) = &root {
                let pages = tree::unwritten_below_root(r);
                if pages.iter().map(|p| p.meta.image_len()).sum::<u64>() > self.opts.cache_bytes / 2 {
                    let t = std::time::Instant::now();
                    tree::write_pages(ctx, &pages)?;
                    early.extend(pages.iter().filter_map(|p| p.ptr()));
                    self.timing.write_ns.fetch_add(since(t), Relaxed);
                }
            }
        }
        let t = std::time::Instant::now();
        if let Some(r) = &root {
            tree::write_tree(ctx, r)?;
        }
        self.timing.write_ns.fetch_add(since(t), Relaxed);
        Ok((root, early))
    }

    /// Makes the oldest applied checkpoint durable, commits it, and swaps it
    /// into the read path in place of its memtable.
    fn commit_step(&self) -> Result<bool> {
        self.check_poisoned()?;
        let mut durable = self.durable.lock();
        let Some(Applied { mem, root, written, blobs, wrote_blobs }) = self.pending.lock().pop_front() else {
            return Ok(false);
        };
        let t = std::time::Instant::now();
        // The memtable's writers wrote its blobs before they logged, and a
        // segment's sync makes durable the blobs its records point to. So
        // settling the newest segment, which syncs every segment before it
        // that has yet to sync, the memtable's among them, leaves those
        // blobs durable. It also leaves the memtable's segment with nothing
        // more to write, and its file is reused once it retires. Only blobs
        // the checkpoint wrote itself are left to sync, and of the page
        // arenas, those it wrote to: each sync has the drive flush its
        // cache, which holds up the writes then in flight.
        let newest = self.newest_log.lock().clone();
        newest.settle()?;
        self.io.store.sync_new()?;
        if wrote_blobs {
            self.io.blobs.sync_new()?;
        }
        self.timing.sync_ns.fetch_add(since(t), Relaxed);
        let t = std::time::Instant::now();
        let sb = Superblock {
            checkpoint_id: durable.sb.checkpoint_id + 1,
            last_seq: mem.counts.last_seq.load(SeqCst),
            last_memtable_id: mem.id,
            next_page_id: self.next_page_id.load(SeqCst),
            root: root.as_ref().and_then(tree::root_ptr),
            range_deletes: durable.sb.range_deletes,
            blobs: durable.sb.blobs,
            next_blob_id: durable.sb.next_blob_id,
        };
        sb.store(&*self.storage)?;
        if crate::debug_enabled() {
            eprintln!("commit {sb:?}");
        }

        let mut live = HashSet::new();
        let mut blob_pages = Vec::new();
        if let Some(r) = &root {
            tree::reachable(r, &mut live, &mut blob_pages);
        }
        let mut garbage: Vec<PagePtr> = durable.live.difference(&live).copied().collect();
        // The new tree's pages count their blobs before the old tree's
        // pages stop counting theirs, so a blob whose entry moved from one
        // page to another stays counted throughout. A blob no page lists
        // after that is garbage, as is one written for the memtable whose
        // put never reached the tree.
        blob_pages.into_iter().for_each(|p| durable.blobs.add(p));
        let mut dead = Vec::new();
        for ptr in &garbage {
            durable.blobs.remove(ptr, &mut dead);
        }
        dead.extend(blobs.iter().filter(|b| !durable.blobs.counts.contains_key(b)).map(BlobPtr::page_ptr));
        self.io.counters.blobs_live.store(durable.blobs.counts.len() as u64, Relaxed);
        self.io.counters.blob_bytes_live.store(durable.blobs.bytes, Relaxed);
        garbage.extend(written.into_iter().filter(|p| !live.contains(p)));
        let garbage = Garbage { pages: garbage, blobs: dead };
        let epoch = Arc::new(Epoch::new(self.io.clone()));
        let old_epoch = std::mem::replace(&mut durable.epoch, epoch.clone());
        durable.live = live;
        durable.sb = sb;
        {
            let _g = self.version_lock.lock();
            let cur = self.version.load();
            let frozen = cur.frozen.iter().filter(|m| m.id != mem.id).cloned().collect();
            old_epoch.retire(garbage, epoch.clone());
            self.version.store(Arc::new(Version {
                active: cur.active.clone(),
                frozen,
                tree: root,
                _epoch: epoch,
                _live: LiveVersion::new(&self.live_versions),
            }));
        }
        drop(old_epoch);
        // Reclaiming returns freed slots to the free pool and takes slots
        // left free out of it while it punches their holes; holding `durable`
        // meanwhile keeps a leak check from finding a slot in neither.
        self.io.store.reclaim();
        self.io.blobs.reclaim();
        drop(durable);
        self.timing.commit_ns.fetch_add(since(t), Relaxed);
        self.checkpoints.fetch_add(1, Relaxed);
        for id in wal::list_segments(&*self.storage)? {
            if id <= mem.id {
                self.recycler.retire(&*self.storage, id)?;
            }
        }
        Ok(true)
    }
}

/// Cuts sorted entries into batches of about one leaf each, giving each
/// large value's entry a pointer to its blob; see [`Inner::build_batches`].
struct Batcher<'a> {
    inner: &'a Inner,
    send: &'a mut dyn FnMut(Arc<DataPage>) -> bool,
    b: PageBuilder,
    open: bool,
    limit: u64,
    bits: u32,
    /// The blobs the memtable's writers wrote, by sequence number.
    logged: HashMap<u64, BlobPtr>,
    /// Blobs written here so far.
    written: Vec<BlobPtr>,
    /// The failed blob write that closed the batcher.
    failed: Option<Error>,
}

impl<'a> Batcher<'a> {
    fn new(inner: &'a Inner, logged: HashMap<u64, BlobPtr>, send: &'a mut dyn FnMut(Arc<DataPage>) -> bool) -> Self {
        let (limit, bits) = (inner.opts.tree.leaf_size, inner.opts.tree.filter_bits);
        Self { b: Self::builder(inner, limit), inner, send, open: true, limit, bits, logged, written: Vec::new(), failed: None }
    }

    fn builder(inner: &Inner, limit: u64) -> PageBuilder {
        inner.io.builder(inner.next_page_id.fetch_add(1, Relaxed), (limit + limit / 16) as usize + 4096)
    }

    /// Adds `key` with `value`, written at `seq`, or a tombstone for `None`.
    #[inline]
    fn push(&mut self, key: &[u8], value: Option<&[u8]>, seq: u64) {
        if !self.open {
            return;
        }
        match value {
            Some(v) if v.len() >= self.inner.opts.blob_threshold => self.push_blob(key, v, seq),
            _ => self.push_entry(EntryRef::new(key, value)),
        }
    }

    /// Adds `key` with a pointer to the blob that holds `value`: the one
    /// the put at `seq` wrote, or else one written now.
    #[cold]
    fn push_blob(&mut self, key: &[u8], value: &[u8], seq: u64) {
        let ptr = match self.logged.get(&seq) {
            Some(ptr) => *ptr,
            None => match self.inner.write_blob(value, true) {
                Ok(ptr) => {
                    self.written.push(ptr);
                    ptr
                }
                Err(e) => {
                    self.failed = Some(e);
                    self.open = false;
                    return;
                }
            },
        };
        self.push_entry(EntryRef { key, value: Some(&ptr.encode()), blob: true });
    }

    fn push_entry(&mut self, e: EntryRef<'_>) {
        if !self.b.is_empty() && self.b.data_bytes() + e.size() > self.limit {
            let full = std::mem::replace(&mut self.b, Self::builder(self.inner, self.limit));
            self.open = (self.send)(Arc::new(DataPage::unwritten(full.finish(self.bits))));
        }
        self.b.push(e);
    }

    fn finish(self) -> Result<Built> {
        if let Some(e) = self.failed {
            return Err(e);
        }
        if self.open && !self.b.is_empty() {
            (self.send)(Arc::new(DataPage::unwritten(self.b.finish(self.bits))));
        }
        Ok(self.written)
    }
}

#[derive(Clone, Copy)]
pub(super) enum Stage {
    Apply,
    Commit,
    /// Keeps a log segment ready; see [`Options::preallocate_log`].
    PrepareLog,
}
