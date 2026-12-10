//! The key-value store.
//!
//! Writes go to the write-ahead log and the active memtable. When the active
//! memtable reaches the checkpoint distance (χ leaf-sized batches), it is
//! frozen and a new one takes its place. The checkpointer drains frozen
//! memtables oldest first: it cuts each into leaf-sized sorted batches,
//! applies them to an in-memory copy of the TurtleTree, writes the new pages,
//! syncs, and commits a superblock naming the new root. Only then does the
//! frozen memtable leave the read path and its log segment get deleted.
//!
//! Readers see an immutable [`Version`]: the active memtable, the frozen
//! memtables, and the last committed tree. Pages the new tree no longer
//! references return to the allocator once every reader of an older version
//! is gone (see [`Epoch`]).

use crate::arena::ChunkPool;
use crate::backup::{Backup, BackupOptions};
use crate::blob::BlobPtr;
use crate::bloom::{self, SharedFilter};
use crate::error::{Error, Result};
use crate::memtable::{Entry, MemTable, MemTableKind, View, new_memtable};
use crate::page::{Compression, entry_size};
use crate::pagestore::{PagePtr, PageStore, Superblock};
use crate::rangedel::{Overlay, RangeDelete, RangeDeletes};
use crate::storage::Storage;
use crate::tree::io::PageIo;
use crate::tree::{self, Subtree, TreeConfig};
use crate::types::{MAX_KEY_LEN, MAX_VALUE_LEN, Op, OpRef, Value, WriteOp, prefix_end};
use crate::wal::{self, WalWriter};
use arc_swap::ArcSwap;
use bytes::Bytes;
use parking_lot::{Condvar, Mutex};
use std::cell::UnsafeCell;
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, AtomicUsize, Ordering::*};
use std::thread::JoinHandle;

mod checkpoint;
mod commits;
mod scan;

use checkpoint::{Applied, Applier, BlobRefs, Durable, Epoch, Stage};
use commits::{COMMIT_RING, Commits, Inflight};
pub use scan::DbIter;
use scan::{Forward, Reverse, Walk, collect_scan};

#[derive(Clone, Debug)]
pub struct Options {
    pub tree: TreeConfig,
    /// Leaf-sized batches per memtable (χ). Each frozen memtable becomes one
    /// checkpoint, so this is the checkpoint distance.
    pub checkpoint_distance: u64,
    pub cache_bytes: u64,
    pub memtable: MemTableKind,
    /// Write buffered log records to the file once this many bytes accumulate.
    pub wal_buffer_bytes: usize,
    /// Frozen memtables allowed to await checkpointing before writers block.
    /// A second one lets a checkpoint run past the next memtable's filling,
    /// as when the drive slows for a few seconds, without stopping writers.
    pub max_frozen: usize,
    /// Checkpoint on a background thread. Without it, callers drive
    /// checkpoints through [`Db::checkpoint_step`], and a writer that finds no
    /// room for another frozen memtable checkpoints inline.
    pub background: bool,
    /// Threads in the store's own pool for parallel merges and page writes;
    /// 0 runs them on the caller's rayon pool. Merges spend most of their
    /// time waiting on reads, so each thread mostly adds reads in flight: on
    /// an EC2 instance-store drive, 8 threads raised peak throughput on 1 KB
    /// records by 13% over 4, and 16 by 18%. Each thread costs memory, since
    /// an allocator keeps what other threads free from a worker's buffers
    /// resident in that worker's heap until the worker allocates again: 16
    /// threads held about 440 MB more than 4, and under 128 durable writers
    /// outgrew a 3 GB memory cap within six minutes, where 8 stayed under it.
    pub merge_threads: usize,
    /// Spread each background checkpoint's I/O over most of the time the
    /// next memtable takes to fill, rather than run it at full speed, so
    /// client reads queue behind less of it. See `PACE_SHARE`.
    pub pace_checkpoints: bool,
    /// Write whole log segments of zeros ahead of the memtables that use
    /// them, so that a durable write overwrites allocated space instead of
    /// extending the file, and its sync has no file size or block
    /// allocation to journal. On ext4 over NVMe, that halved the cost of
    /// each sync. A segment written over a retired one already gets this,
    /// so the option speeds up only segments with none to reuse: a new
    /// store's first three, each written twice, once as zeros.
    ///
    /// Opening a store with no segment to reuse writes the first one before
    /// it returns. After that a background thread writes one whenever none
    /// is kept, spread over `PREPARE_LOG_SECS` or half the time the
    /// active memtable takes to fill, whichever is shorter, in a file the
    /// log is not writing. A memtable that fills before its segment is
    /// ready gets a new, empty one, which grows as it is written.
    pub preallocate_log: bool,
    /// How data pages written from now on are stored. With
    /// [`Compression::Lz4`], the default, each block holds about as many
    /// entries as compress into one 4 KiB page, judged from the pages
    /// written before, and is compressed on its own as its page is written.
    /// Fewer bytes reach the drive and the files shrink, while a point read
    /// still reads one aligned page. Blocks in memory and in the block cache
    /// stay uncompressed, so only a read from disk decompresses, about 1 µs
    /// for a block that compressed by half. While blocks would gain less
    /// than an eighth more entries per page, pages are stored as they would
    /// be without compression, and one block in eight is compressed only to
    /// tell when that changes. A store may switch either way between opens:
    /// each page records how it was stored. lionturtle 0.4.0 and later read
    /// compressed pages; earlier versions report them as corrupt.
    pub compression: Compression,
    /// Values of at least this many bytes are stored apart from the tree,
    /// each in a slot of its own, a blob. A writer writes the blob before it
    /// logs the put, and the log and the tree hold a pointer of 21 bytes in
    /// the value's place. The value thus reaches the drive once, where the
    /// tree rewrites a value it holds at each buffer level the value passes,
    /// and writers of large values write in parallel instead of through the
    /// log. A read of such a value reads its tree entry and then its blob.
    ///
    /// Each blob takes about 60 bytes of memory while the tree references
    /// it, and its slot is padded to 4 KiB, so both costs double with each
    /// halving of the threshold. Values of 8 KiB and over loaded, updated,
    /// read and scanned faster as blobs than in the tree; the default of
    /// 32 KiB keeps the memory near 2 GB per TB of the smallest blobs and
    /// the padding near an eighth of them.
    ///
    /// With [`Compression::Lz4`], a blob is compressed whole when that saves
    /// at least an eighth of it. A store may change the threshold between
    /// opens: each entry records whether its value is a blob. `usize::MAX`
    /// keeps every value in the tree. A store that has written a blob opens
    /// only with a version of lionturtle that has blobs.
    pub blob_threshold: usize,
}

/// A paced checkpoint aims to finish its I/O within this share of the time
/// its memtable took to fill, or by the time the next memtable is this full.
pub const PACE_SHARE: f64 = 0.75;

/// Seconds a background thread takes to write a log segment of zeros while
/// writers are idle; see [`Options::preallocate_log`]. One memtable's log
/// over two seconds is a few percent of an NVMe drive's write rate.
pub const PREPARE_LOG_SECS: f64 = 2.0;

/// Checkpoint I/O per memtable byte that pacing expects before any
/// checkpoint has run. Checkpoints of uniform 1 KB updates read and wrote 9
/// to 15 times their memtable, more as the tree grows.
const FIRST_CHECKPOINT_IO: u64 = 12;

impl Default for Options {
    fn default() -> Self {
        Self {
            tree: TreeConfig::default(),
            checkpoint_distance: 32,
            cache_bytes: 1 << 30,
            memtable: MemTableKind::BBTree,
            wal_buffer_bytes: 1 << 20,
            max_frozen: 2,
            background: true,
            merge_threads: 8,
            pace_checkpoints: true,
            preallocate_log: false,
            compression: Compression::Lz4,
            blob_threshold: 32 << 10,
        }
    }
}

impl Options {
    fn validate(&self) -> Result<()> {
        let invalid = |msg: &str| Error::InvalidArgument(msg.into());
        if self.max_frozen == 0 {
            return Err(invalid("max_frozen must be at least 1"));
        }
        let max_slot = crate::pagestore::MIN_SLOT << (crate::pagestore::CLASSES - 1);
        let max_leaf = max_slot / 4;
        if self.tree.leaf_size == 0 || self.tree.leaf_size > max_leaf {
            return Err(invalid("tree.leaf_size must be between 1 and 512 MiB"));
        }
        if self.checkpoint_distance.max(1).checked_mul(self.tree.leaf_size).is_none() {
            return Err(invalid("checkpoint_distance * tree.leaf_size overflows"));
        }
        if self.tree.max_levels == 0 {
            return Err(invalid("tree.max_levels must be at least 1"));
        }
        if self.tree.min_pivots == 0 {
            return Err(invalid("tree.min_pivots must be at least 1"));
        }
        if self.tree.max_pivots < 2.max(self.tree.min_pivots.saturating_mul(2)) {
            return Err(invalid("tree.max_pivots must be at least max(2, 2 * tree.min_pivots)"));
        }
        if self.tree.max_segments == 0 {
            return Err(invalid("tree.max_segments must be at least 1"));
        }
        Ok(())
    }

    fn memtable_limit(&self) -> u64 {
        self.checkpoint_distance.max(1) * self.tree.leaf_size
    }

    /// Bytes of log one memtable is expected to fill: its entries, and an
    /// eighth more for the log's record headers.
    fn log_segment_len(&self) -> u64 {
        self.memtable_limit() + self.memtable_limit() / 8
    }
}

/// Memtable bytes per bit of its filter: 16 bits per key for 128-byte
/// entries.
const MEM_BYTES_PER_FILTER_BIT: u64 = 8;

/// A memtable and the log segment that shares its id.
pub struct Mem {
    pub id: u64,
    created: std::time::Instant,
    /// When the memtable filled, or a backup froze it; unset if any other
    /// caller froze it early. Its checkpoint is paced only when this is set.
    filled: std::sync::OnceLock<std::time::Instant>,
    /// Whether its writers waited for the previous checkpoint before it
    /// could freeze: checkpoints are falling behind.
    waited: AtomicBool,
    table: Box<dyn MemTable>,
    /// The keys inserted, so a get of a key the memtable lacks skips the
    /// search: in a large memtable, a cache miss at every level.
    filter: SharedFilter,
    /// Range deletes, which the filter does not cover.
    ranges: RangeDeletes,
    counts: MemCounts,
    /// Writers assigned to this memtable that have not finished inserting.
    inflight: Inflight,
    /// The blob each large put wrote before it was logged, by the put's
    /// sequence number. The memtable keeps the value too, for reads; its
    /// checkpoint gives the tree the pointer.
    blobs: Mutex<Vec<(u64, BlobPtr)>>,
}

/// Counters the writer lock's holder updates for every batch. They sit on a
/// cache line of their own: every get and insert loads `Mem::table`, and a
/// shared line would cost each of them a cache miss after every batch.
#[derive(Default)]
#[repr(align(128))]
struct MemCounts {
    /// Entry bytes assigned to the memtable.
    bytes: AtomicU64,
    /// Sequence number of the newest op assigned to the memtable.
    last_seq: AtomicU64,
}

/// A value on a cache line of its own, for one that many threads write.
#[repr(align(128))]
struct CachePadded<T>(T);

impl<T> std::ops::Deref for CachePadded<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl Mem {
    fn new(id: u64, opts: &Options, last_seq: u64, pool: &Arc<ChunkPool>) -> Self {
        Self {
            id,
            created: std::time::Instant::now(),
            filled: std::sync::OnceLock::new(),
            waited: AtomicBool::new(false),
            table: new_memtable(opts.memtable, pool),
            filter: SharedFilter::new_in(pool, (opts.memtable_limit() / MEM_BYTES_PER_FILTER_BIT / 8) as usize),
            ranges: RangeDeletes::default(),
            counts: MemCounts { bytes: AtomicU64::new(0), last_seq: AtomicU64::new(last_seq) },
            inflight: Inflight::default(),
            blobs: Mutex::new(Vec::new()),
        }
    }

    /// Adds a logged op, with the blob its record pointed to, if any.
    fn replay(&self, op: &WriteOp, seq: u64, blob: Option<BlobPtr>) {
        self.insert_op(op.op(), seq, 0);
        self.counts.bytes.fetch_add(op_entry_bytes(op.op()), Relaxed);
        if let Some(blob) = blob {
            self.blobs.lock().push((seq, blob));
        }
    }

    /// Adds the version of `key` written at `seq` by batch `ticket`. The
    /// filter takes the key first, so a get that can see the version finds
    /// the key in the filter.
    fn insert(&self, key: &[u8], value: Option<&[u8]>, seq: u64, ticket: u64) {
        self.filter.insert(bloom::hash_key(key));
        self.table.insert(key, value, seq, ticket);
    }

    fn insert_op(&self, op: OpRef<'_>, seq: u64, ticket: u64) {
        match op {
            OpRef::Put(key, value) => self.insert(key, Some(value), seq, ticket),
            OpRef::Delete(key) => self.insert(key, None, seq, ticket),
            OpRef::DeleteRange(start, end) => {
                self.ranges.insert(RangeDelete { start: Bytes::copy_from_slice(start), end: end.map(Bytes::copy_from_slice), seq, ticket })
            }
        }
    }

    /// Adds a version of each of `ops`, at sequence numbers counting up
    /// from `seq`, a group at a time so the table can look a group's keys
    /// up together. A batch holding a range delete goes one op at a time.
    fn insert_all<O: Op>(&self, ops: &[O], mut seq: u64, ticket: u64, ranges: bool) {
        if ranges {
            for (i, op) in ops.iter().enumerate() {
                self.insert_op(op.op(), seq + i as u64, ticket);
            }
            return;
        }
        const GROUP: usize = 64;
        for group in ops.chunks(GROUP) {
            let mut entries: [Entry<'_>; GROUP] = [(&[], None); GROUP];
            for (entry, op) in entries.iter_mut().zip(group) {
                *entry = match op.op() {
                    OpRef::Put(key, value) => (key, Some(value)),
                    OpRef::Delete(key) => (key, None),
                    OpRef::DeleteRange(..) => unreachable!("a batch with range deletes inserts one op at a time"),
                };
                self.filter.insert(bloom::hash_key(entry.0));
            }
            self.table.insert_many(&entries[..group.len()], seq, ticket);
            seq += group.len() as u64;
        }
    }

    /// Whether no write has been assigned to this memtable yet. Checking
    /// `bytes()` rather than the table also sees batches assigned under the
    /// writer lock that are still syncing or inserting outside it.
    fn is_empty(&self) -> bool {
        self.bytes() == 0
    }

    /// The newest value of the key hashing to `hash` that `view` sees.
    fn get(&self, key: &[u8], hash: u64, view: View) -> Option<Value> {
        if !self.filter.may_contain(hash) {
            return None;
        }
        self.table.get(key, view)
    }

    pub fn bytes(&self) -> u64 {
        self.counts.bytes.load(Relaxed)
    }
}

/// Bytes `op` adds to its memtable. A range delete counts as an entry
/// holding both of its bounds.
fn op_entry_bytes(op: OpRef<'_>) -> u64 {
    match op {
        OpRef::Put(key, value) => entry_size(key.len(), value.len()),
        OpRef::Delete(key) => entry_size(key.len(), 0),
        OpRef::DeleteRange(start, end) => entry_size(start.len(), end.map_or(0, <[u8]>::len)),
    }
}

/// An immutable view of the store.
pub struct Version {
    active: Arc<Mem>,
    /// Newest first.
    frozen: Vec<Arc<Mem>>,
    tree: Option<Subtree>,
    _epoch: Arc<Epoch>,
    /// Declared after `_epoch`, so a version counts as live until its
    /// epoch has released what it could.
    _live: LiveVersion,
}

/// Counts a version in [`Inner::live_versions`] while it exists.
struct LiveVersion(Arc<AtomicUsize>);

impl LiveVersion {
    fn new(count: &Arc<AtomicUsize>) -> Self {
        count.fetch_add(1, SeqCst);
        Self(count.clone())
    }
}

impl Drop for LiveVersion {
    fn drop(&mut self) {
        self.0.fetch_sub(1, SeqCst);
    }
}

struct Writer {
    wal: WalWriter,
    /// Log bytes some writer has been told to flush; see [`Inner::assign`].
    flush_claimed: u64,
    /// Requests a turn left unserved, oldest first, for the next turn; see
    /// [`Inner::serve`].
    carried: VecDeque<usize>,
    next_seq: u64,
    /// Commit ticket of the next batch; see [`Commits`].
    next_ticket: u64,
    active: Arc<Mem>,
    user_bytes: u64,
    wal_bytes: u64,
}

/// A batch waiting for its sequence numbers. Writers push requests onto
/// [`Inner::queue`], and whichever writer holds the writer lock serves every
/// queued request in one turn, so many writers cost one lock handoff. It
/// lives on its writer's stack, which waits until `done` before reading
/// `out` or returning.
struct Request {
    body: *const wal::Body,
    ops: u64,
    entry_bytes: u64,
    user_bytes: u64,
    sync: bool,
    shard: usize,
    next: AtomicPtr<Request>,
    out: UnsafeCell<Option<Result<Assigned>>>,
    done: AtomicBool,
}

/// What a batch learns from the writer lock.
struct Assigned {
    /// The memtable the batch goes into. The batch's writer is counted in
    /// its `inflight`, and a memtable leaves the store only once that count
    /// is zero, so it outlives the writer's use without a reference count.
    mem: *const Mem,
    seq: u64,
    ticket: u64,
    /// The log and the end of the batch's record, for a synchronous batch.
    sync_to: Option<(Arc<wal::Log>, u64)>,
    /// A log whose buffer this batch should flush.
    flush: Option<Arc<wal::Log>>,
}

/// Requests one turn at the writer lock serves at most. A turn registers
/// their tickets while its own batch waits to commit, so it must leave the
/// commit ring room for them.
const TURN_LIMIT: usize = COMMIT_RING as usize / 2;
/// Spins before a waiting writer parks.
const REQUEST_SPINS: u32 = 200;
/// How long a parked writer sleeps before checking whether it should take
/// the writer lock itself. Releasing the lock wakes the writer next in line
/// (see [`WriterGuard`]), so this is a backstop: a short one would have
/// every parked writer polling, and with many more writers than cores those
/// wake-ups starve the turn they wait on.
const REQUEST_PARK: std::time::Duration = std::time::Duration::from_millis(50);

/// The writer lock. Releasing it wakes the writer whose request is next in
/// line to take a turn, so a writer that parks waiting for the lock sleeps
/// until its request is served or it is that writer.
struct WriterGuard<'a> {
    inner: &'a Inner,
    w: Option<parking_lot::MutexGuard<'a, Writer>>,
}

impl std::ops::Deref for WriterGuard<'_> {
    type Target = Writer;
    fn deref(&self) -> &Writer {
        self.w.as_ref().expect("held until dropped")
    }
}

impl std::ops::DerefMut for WriterGuard<'_> {
    fn deref_mut(&mut self) -> &mut Writer {
        self.w.as_mut().expect("held until dropped")
    }
}

impl Drop for WriterGuard<'_> {
    fn drop(&mut self) {
        let w = self.w.take().expect("held until dropped");
        // The oldest request a turn left goes first, or else the newest
        // queued one, read once the lock is free.
        let carried = w.carried.front().copied();
        drop(w);
        // Pairs with the fence in `Inner::await_request`: a writer that
        // queued a request and then saw the lock held is parked or about to
        // park, and this load sees its request or a later one.
        std::sync::atomic::fence(SeqCst);
        let next = carried.or_else(|| {
            let head = self.inner.queue.load(Acquire);
            (!head.is_null()).then_some(head as usize)
        });
        if let Some(key) = next {
            Inner::wake(&[key]);
        }
    }
}

/// Seconds spent in each checkpoint stage, plus writer stall and pacer wait
/// times.
#[derive(Debug, Default, Clone, Copy)]
pub struct StageSecs {
    pub build: f64,
    pub apply: f64,
    pub write: f64,
    pub sync: f64,
    pub commit: f64,
    pub stall: f64,
    pub pace: f64,
}

impl StageSecs {
    /// Returns `[build, apply, write, sync, commit, stall, pace]`.
    pub fn as_array(self) -> [f64; 7] {
        [self.build, self.apply, self.write, self.sync, self.commit, self.stall, self.pace]
    }
}

#[derive(Debug, Default, Clone)]
pub struct DbStats {
    pub checkpoints: u64,
    pub user_bytes: u64,
    pub wal_bytes: u64,
    pub page_bytes_written: u64,
    pub pages_written: u64,
    pub block_reads: u64,
    pub span_reads: u64,
    pub span_read_bytes: u64,
    pub cache_bytes: u64,
    /// Cache bytes held as whole page images rather than single blocks.
    pub cache_image_bytes: u64,
    pub memtable_bytes: u64,
    pub frozen_memtables: usize,
    /// Range deletes in memtables, which reads check until their
    /// checkpoints apply them to the tree.
    pub range_deletes: usize,
    pub tree: tree::TreeStats,
    /// Blobs the durable tree references, and the bytes they occupy as
    /// stored.
    pub blobs: u64,
    pub blob_bytes: u64,
    /// Blobs written and read since the store opened, and the bytes written
    /// as stored.
    pub blobs_written: u64,
    pub blob_bytes_written: u64,
    pub blob_reads: u64,
    pub arena_bytes: u64,
    /// Seconds in each checkpoint stage, plus writer stall and pacer waits.
    pub stage_secs: StageSecs,
}

struct Inner {
    storage: Arc<dyn Storage>,
    opts: Options,
    io: Arc<PageIo>,
    next_page_id: AtomicU64,
    version: ArcSwap<Version>,
    /// Versions in existence: the current one, and older ones that readers
    /// or background threads still hold. Garbage pages wait for every
    /// version older than the current one to drop.
    live_versions: Arc<AtomicUsize>,
    /// Serializes version replacements.
    version_lock: Mutex<()>,
    /// The writer lock and the queue of requests waiting for it, newest
    /// first, which every writer updates. Each keeps to a cache line of its
    /// own, as [`Commits`] does: Rust orders these fields as it likes, and
    /// when the writer lock came to share a line with the commit counters, a
    /// load of 10M inserts by 16 writers lost 9% of its throughput.
    writer: CachePadded<Mutex<Writer>>,
    queue: CachePadded<AtomicPtr<Request>>,
    /// Paired with `signal`: wakes the checkpointer when a memtable freezes
    /// and blocked writers when a checkpoint commits.
    signal_lock: Mutex<()>,
    signal: Condvar,
    durable: Mutex<Durable>,
    applier: Mutex<Applier>,
    pending: Mutex<VecDeque<Applied>>,
    poisoned: AtomicBool,
    shutdown: AtomicBool,
    checkpoints: AtomicU64,
    commits: Commits,
    timing: Timing,
    merge_pool: Option<rayon::ThreadPool>,
    /// Bytes the last few checkpoints read for merges and wrote as pages.
    checkpoint_io: Mutex<VecDeque<u64>>,
    recycler: wal::Recycler,
    /// The memory of dropped memtables, for new ones.
    mem_pool: Arc<ChunkPool>,
    /// Whether the superblock marks the store for range deletes; see
    /// [`Superblock::range_deletes`].
    range_deletes: AtomicBool,
    /// Ids for new blobs, none of them used before.
    blob_ids: BlobIds,
    /// Makes the blobs written so far durable. Each log sync runs it first,
    /// so no record becomes durable ahead of a blob it points to.
    sync_blobs: wal::PreSync,
    /// The buffers of a log segment that has written its last record, for
    /// the next memtable rotation's segment.
    log_buffers: Arc<Mutex<Option<wal::Buffers>>>,
    /// The newest log segment, for the committer, which must not take the
    /// writer lock: a writer holds that lock while it waits for a commit.
    newest_log: Mutex<Arc<wal::Log>>,
}

/// Where blob ids come from. No id is used twice, across crashes too: the
/// superblock reserves a range durably before the store uses an id in it
/// (see [`Superblock::next_blob_id`]), and each open starts past the last
/// reservation, leaving the rest of it unused.
struct BlobIds {
    next: AtomicU64,
    /// The end of the reserved range.
    reserved: AtomicU64,
}

/// Freed blob slots keep their disk space for reuse up to this many
/// memtables' worth: what a few checkpoints of overwrites free and take
/// again. See [`PageStore::open_blobs`].
const FREE_BLOB_MEMTABLES: u64 = 4;

/// Blob ids reserved at a time. Each reservation writes the superblock, and
/// the writer whose blob needs it waits for that write.
const BLOB_ID_BATCH: u64 = 1 << 24;

/// How long a checkpoint that a backup waits on may still take: long enough
/// to spread a memtable's checkpoint out, and short against the backup.
const BACKUP_FLUSH_WITHIN: std::time::Duration = std::time::Duration::from_secs(4);

/// Cumulative nanoseconds spent in each checkpoint stage, and by writers
/// waiting for a frozen-memtable slot.
#[derive(Default, Debug)]
pub struct Timing {
    pub build_ns: AtomicU64,
    pub apply_ns: AtomicU64,
    pub write_ns: AtomicU64,
    pub sync_ns: AtomicU64,
    pub commit_ns: AtomicU64,
    pub stall_ns: AtomicU64,
}

fn since(t: std::time::Instant) -> u64 {
    t.elapsed().as_nanos() as u64
}

pub struct Db {
    inner: Arc<Inner>,
    workers: Vec<JoinHandle<()>>,
}

impl Db {
    /// Opens the store in `storage`, creating it if empty, and recovers the
    /// last checkpoint plus every logged write after it.
    pub fn open(storage: Arc<dyn Storage>, opts: Options) -> Result<Self> {
        opts.validate()?;
        let lock = storage.lock()?;
        let sb = match Superblock::load(&*storage) {
            Ok(Some(sb)) => sb,
            // Creating the superblock is the first durable step of a new
            // store. If nothing else exists, a crash interrupted creation.
            Ok(None) | Err(Error::Corruption(_)) if storage.list()?.iter().all(|n| n == "superblock" || n == crate::storage::LOCK_FILE) => {
                let sb = Superblock { next_page_id: 1, ..Default::default() };
                sb.create(&*storage)?;
                sb
            }
            Ok(None) => return Err(crate::error::corruption("store files exist without a superblock")),
            Err(e) => return Err(e),
        };
        let max_image = opts.tree.leaf_size * 2 + (1 << 20);
        // Load the tree and replay the log through provisional stores, then
        // reopen the arenas knowing which slots the tree and the log use.
        let probe = PageIo::open(storage.clone(), 0, max_image, Compression::None)?;
        let root = sb.root.map(|r| tree::load_tree(&probe, r)).transpose()?;
        let mut live = HashSet::new();
        let mut blob_pages = Vec::new();
        if let Some(r) = &root {
            tree::reachable(r, &mut live, &mut blob_pages);
        }
        let blobs = BlobRefs::of(blob_pages);

        // Replay the log into one memtable. A put that points to a blob
        // takes its value from the blob, which shows the blob is whole.
        let mem_pool = ChunkPool::new(opts.memtable_limit());
        let mut last_seq = sb.last_seq;
        let mut max_id = sb.last_memtable_id;
        let replayed = Mem::new(0, &opts, last_seq, &mem_pool);
        let segments = wal::list_segments(&*storage)?;
        let mut gap = false;
        for &id in &segments {
            max_id = max_id.max(id);
            if id <= sb.last_memtable_id || gap {
                // Covered by the checkpoint, or written after the crash point
                // that a gap revealed.
                storage.remove(&wal::segment_name(id))?;
                continue;
            }
            let before = last_seq;
            let blobs_before = replayed.blobs.lock().len();
            let read = |ptr: &BlobPtr| match probe.read_blob(ptr) {
                Ok(value) => Ok(Some(value)),
                // The blob's write was lost or torn, or its arena never
                // grew to hold it.
                Err(Error::Corruption(_)) => Ok(None),
                Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => Ok(None),
                Err(e) => Err(e),
            };
            let r = wal::replay_blobs(&*storage, id, last_seq, read, |seq, op, blob| replayed.replay(&op, seq, blob))?;
            // Replay may have read records that only reached the OS cache
            // (after a process crash). New writes build on them, so they must
            // be durable before the store accepts any: the blobs they point
            // to first, as in any sync.
            if replayed.blobs.lock().len() > blobs_before {
                probe.blobs.sync()?;
                storage.sync_dir()?;
            }
            storage.open(&wal::segment_name(id), false)?.sync_data()?;
            if crate::debug_enabled() {
                eprintln!("recovery: sb {sb:?}, segment {id}: {} -> {} {:?}", last_seq, r.last_seq, r.end);
            }
            last_seq = r.last_seq;
            // A gap after replayed records ends this segment's history like a
            // torn record: the segment is the last one written before the
            // crash, and replay always stops at the same place. A gap before
            // any record means this segment and every later one were written
            // after the crash point.
            if r.end == wal::End::Gap && r.last_seq == before {
                gap = true;
                storage.remove(&wal::segment_name(id))?;
            }
        }
        storage.sync_dir()?;
        drop(probe);
        // The slots in use are the tree's and those of the blobs that
        // replayed puts point to.
        let logged: Vec<BlobPtr> = replayed.blobs.lock().iter().map(|&(_, blob)| blob).collect();
        let live_vec: Vec<PagePtr> = live.iter().copied().collect();
        let live_blobs: Vec<PagePtr> = blobs.counts.keys().chain(&logged).map(BlobPtr::page_ptr).collect();
        let io = Arc::new(
            PageIo::new(
                PageStore::open(storage.clone(), &live_vec)?,
                PageStore::open_blobs(storage.clone(), &live_blobs, FREE_BLOB_MEMTABLES * opts.memtable_limit())?,
                opts.cache_bytes,
                max_image,
                opts.compression,
            )
            .with_lock(lock),
        );
        io.store.punch_free();
        io.blobs.punch_free();
        io.counters.blobs_live.store(blobs.counts.len() as u64, Relaxed);
        io.counters.blob_bytes_live.store(blobs.bytes, Relaxed);
        let sync_blobs: wal::PreSync = {
            let io = io.clone();
            Arc::new(move || io.blobs.sync_new())
        };
        let mut frozen = Vec::new();
        if !replayed.is_empty() {
            replayed.counts.last_seq.store(last_seq, Release);
            let mem = Mem { id: max_id, ..replayed };
            frozen.push(Arc::new(mem));
        }
        let active_id = max_id + 1;
        let recycler = wal::Recycler::open(&*storage, active_id)?;
        if opts.preallocate_log && recycler.is_empty() {
            recycler.prepare(&*storage, recycler.segment_len(opts.log_segment_len()), |_| true);
        }
        let wal = WalWriter::create_after(&*storage, active_id, recycler.take(), wal::Buffers::default(), Some(sync_blobs.clone()))?;
        let newest_log = Mutex::new(wal.log());
        let active = Arc::new(Mem::new(active_id, &opts, last_seq, &mem_pool));
        let epoch = Arc::new(Epoch::new(io.clone()));
        let applier = Applier { root: root.clone(), last_applied: sb.last_memtable_id };
        let live_versions = Arc::new(AtomicUsize::new(0));
        let version =
            Version { active: active.clone(), frozen, tree: root, _epoch: epoch.clone(), _live: LiveVersion::new(&live_versions) };
        let merge_pool = if opts.tree.parallel && opts.merge_threads > 0 {
            Some(
                rayon::ThreadPoolBuilder::new()
                    .num_threads(opts.merge_threads)
                    .thread_name(|i| format!("lionturtle-merge-{i}"))
                    .build()
                    .map_err(std::io::Error::other)?,
            )
        } else {
            None
        };
        let inner = Arc::new(Inner {
            storage,
            next_page_id: AtomicU64::new(sb.next_page_id),
            io,
            version: ArcSwap::from_pointee(version),
            live_versions,
            version_lock: Mutex::new(()),
            writer: CachePadded(Mutex::new(Writer {
                wal,
                flush_claimed: 0,
                carried: VecDeque::new(),
                next_seq: last_seq + 1,
                next_ticket: 1,
                active,
                user_bytes: 0,
                wal_bytes: 0,
            })),
            queue: CachePadded(AtomicPtr::new(std::ptr::null_mut())),
            signal_lock: Mutex::new(()),
            signal: Condvar::new(),
            range_deletes: AtomicBool::new(sb.range_deletes),
            blob_ids: BlobIds { next: AtomicU64::new(sb.next_blob_id), reserved: AtomicU64::new(sb.next_blob_id) },
            sync_blobs,
            log_buffers: Arc::default(),
            newest_log,
            durable: Mutex::new(Durable { sb, live, blobs, epoch }),
            applier: Mutex::new(applier),
            pending: Mutex::new(VecDeque::new()),
            poisoned: AtomicBool::new(false),
            shutdown: AtomicBool::new(false),
            checkpoints: AtomicU64::new(0),
            commits: Commits::new(last_seq),
            timing: Timing::default(),
            merge_pool,
            checkpoint_io: Mutex::new(VecDeque::new()),
            recycler,
            mem_pool,
            opts,
        });
        // Two pipeline stages, as in the paper: one thread applies the next
        // frozen memtable while the other syncs and commits the last one.
        let mut workers = Vec::new();
        if inner.opts.background {
            let prepare = inner.opts.preallocate_log.then_some(("lionturtle-log", Stage::PrepareLog));
            for (name, stage) in [("lionturtle-apply", Stage::Apply), ("lionturtle-commit", Stage::Commit)].into_iter().chain(prepare) {
                let inner_clone = inner.clone();
                match std::thread::Builder::new().name(name.into()).spawn(move || inner_clone.stage_loop(stage)) {
                    Ok(handle) => workers.push(handle),
                    Err(e) => {
                        inner.shutdown.store(true, SeqCst);
                        inner.io.pacer.shutdown();
                        {
                            let _g = inner.signal_lock.lock();
                            inner.signal.notify_all();
                        }
                        for w in workers {
                            let _ = w.join();
                        }
                        return Err(e.into());
                    }
                }
            }
        }
        Ok(Self { inner, workers })
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.inner.write(&[(key, Some(value))], false)
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.inner.write(&[(key, None)], false)
    }

    /// Deletes every key in `[start, end)`; `None` leaves the range
    /// unbounded above. The cost does not depend on how many keys the range
    /// holds: until the next checkpoint, reads check the range, and the
    /// checkpoint drops the subtrees inside it without reading them. An empty
    /// or inverted range deletes nothing.
    ///
    /// A store that has taken a range delete opens only with lionturtle
    /// 0.7.0 or later.
    pub fn delete_range(&self, start: &[u8], end: Option<&[u8]>) -> Result<()> {
        self.inner.write(&[OpRef::DeleteRange(start, end)], false)
    }

    /// Deletes every key that starts with `prefix`; see [`Db::delete_range`].
    pub fn delete_prefix(&self, prefix: &[u8]) -> Result<()> {
        let end = prefix_end(prefix);
        self.inner.write(&[OpRef::DeleteRange(prefix, end.as_deref())], false)
    }

    /// Applies `ops` atomically. With `sync`, returns once they are durable.
    ///
    /// The ops are [`WriteOp`]s, or `(key, value)` pairs of borrowed bytes
    /// with `None` for a delete. The store copies the keys and values into
    /// its log and its memtable, and keeps none of the caller's buffers, so
    /// a caller that holds its keys and values as slices need not allocate
    /// to write them.
    pub fn write<O: Op>(&self, ops: &[O], sync: bool) -> Result<()> {
        self.inner.write(ops, sync)
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        self.inner.get(key)
    }

    /// Up to `limit` live entries with keys in `[start, end)`, in order, as
    /// of one snapshot.
    pub fn scan(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> Result<Vec<(Bytes, Bytes)>> {
        self.snapshot().scan(start, end, limit)
    }

    /// A consistent view of the store for reads that must agree with each
    /// other; see [`Snapshot`].
    pub fn snapshot(&self) -> Snapshot {
        Snapshot::new(self.inner.clone())
    }

    /// An iterator over live entries with keys in `[start, end)`, in key
    /// order, as of a snapshot taken by this call: it sees every batch
    /// written before the call and none after.
    pub fn iter(&self, start: &[u8], end: Option<&[u8]>) -> DbIter {
        self.snapshot().iter(start, end)
    }

    /// [`Db::iter`] in descending key order.
    pub fn iter_rev(&self, start: &[u8], end: Option<&[u8]>) -> DbIter {
        self.snapshot().iter_rev(start, end)
    }

    /// An iterator over live entries whose keys start with `prefix`, in key
    /// order, as of a snapshot taken by this call.
    pub fn prefix(&self, prefix: &[u8]) -> DbIter {
        self.snapshot().prefix(prefix)
    }

    /// [`Db::prefix`] in descending key order.
    pub fn prefix_rev(&self, prefix: &[u8]) -> DbIter {
        self.snapshot().prefix_rev(prefix)
    }

    /// Makes every completed write durable.
    pub fn sync(&self) -> Result<()> {
        self.inner.check_poisoned()?;
        let (log, end) = {
            let w = self.inner.lock_writer();
            (w.wal.log(), w.wal.len())
        };
        let r = log.sync_to(end);
        self.inner.poison_on_err(r)
    }

    /// Freezes the active memtable (if it holds anything) and waits until
    /// every frozen memtable is checkpointed.
    pub fn checkpoint(&self) -> Result<()> {
        self.inner.check_poisoned()?;
        {
            let mut w = self.inner.lock_writer();
            if !w.active.is_empty() {
                let r = self.inner.rotate(&mut w);
                self.inner.poison_on_err(r)?;
            }
        }
        // The caller waits on any checkpoint under way.
        self.inner.io.pacer.stop();
        loop {
            if self.inner.version.load().frozen.is_empty() {
                return Ok(());
            }
            self.inner.check_poisoned()?;
            if self.inner.opts.background {
                let mut g = self.inner.signal_lock.lock();
                if !self.inner.version.load().frozen.is_empty() && !self.inner.poisoned.load(SeqCst) {
                    self.inner.signal.wait_for(&mut g, std::time::Duration::from_millis(50));
                }
            } else {
                self.inner.checkpoint_step()?;
            }
        }
    }

    /// Starts a backup of the store as it stands: every write completed
    /// before this call, and none made after it returns. Writes and
    /// checkpoints go on while the backup is copied; see [`Backup`].
    ///
    /// The backup is one checkpoint, so this first brings the writes made so
    /// far into the durable tree: it freezes the active memtable, if it
    /// holds anything, and waits for its checkpoint, which keeps its pace.
    /// That took 2 to 3 s on a store serving 500,000 operations a second,
    /// and with nothing to flush it takes none. A caller that would rather
    /// start at once and pay a checkpoint at full speed can call
    /// [`Db::checkpoint`] first.
    pub fn backup(&self, opts: BackupOptions) -> Result<Backup> {
        self.inner.check_poisoned()?;
        let through = self.inner.flush_paced()?;
        // A commit swaps the version in while it holds `durable`, so the
        // version loaded here holds the tree that superblock names.
        let (mut sb, version) = {
            let durable = self.inner.durable.lock();
            (durable.sb.clone(), self.inner.version.load_full())
        };
        // The checkpoint's last write may fall short of the last sequence
        // number given out before the flush: a range delete that covers no
        // key takes a number and writes nothing. Every write up to that
        // number is in the tree, so the backup stands there, as the store
        // does.
        sb.last_seq = sb.last_seq.max(through);
        debug_assert_eq!(sb.root, version.tree.as_ref().and_then(tree::root_ptr));
        let images = version.tree.as_ref().map(tree::images).unwrap_or_default();
        // `version` keeps every one of those slots until the backup has
        // pinned them.
        let backup = Backup::new(self.inner.io.clone(), sb, images, &opts);
        drop(version);
        Ok(backup)
    }

    /// Advances the checkpoint pipeline by one stage: commits an applied
    /// checkpoint if one is waiting, or else applies the oldest unapplied
    /// frozen memtable. Returns false if there was nothing to do. For callers
    /// that run without background threads.
    pub fn checkpoint_step(&self) -> Result<bool> {
        self.inner.checkpoint_step()
    }

    /// Freezes the active memtable if it holds anything, without waiting.
    pub fn freeze(&self) -> Result<()> {
        let mut w = self.inner.lock_writer();
        if !w.active.is_empty() {
            let r = self.inner.rotate(&mut w);
            self.inner.poison_on_err(r)?;
        }
        Ok(())
    }

    /// Sequence number of the newest write, durable or not.
    pub fn last_seq(&self) -> u64 {
        self.inner.lock_writer().next_seq - 1
    }

    pub fn is_poisoned(&self) -> bool {
        self.inner.poisoned.load(SeqCst)
    }

    pub fn stats(&self) -> DbStats {
        let inner = &self.inner;
        let (user_bytes, wal_bytes) = {
            let w = inner.lock_writer();
            (w.user_bytes, w.wal_bytes)
        };
        let v = inner.version.load();
        let c = &inner.io.counters;
        DbStats {
            checkpoints: inner.checkpoints.load(Relaxed),
            user_bytes,
            wal_bytes,
            page_bytes_written: c.page_bytes_written.load(Relaxed),
            pages_written: c.pages_written.load(Relaxed),
            block_reads: c.block_reads.load(Relaxed),
            span_reads: c.span_reads.load(Relaxed),
            span_read_bytes: c.span_read_bytes.load(Relaxed),
            cache_bytes: inner.io.cache_weight(),
            cache_image_bytes: inner.io.cache_image_bytes(),
            memtable_bytes: v.active.bytes() + v.frozen.iter().map(|m| m.bytes()).sum::<u64>(),
            frozen_memtables: v.frozen.len(),
            range_deletes: std::iter::once(&v.active).chain(&v.frozen).map(|m| m.ranges.len()).sum(),
            tree: v.tree.as_ref().map(tree::stats).unwrap_or_default(),
            blobs: c.blobs_live.load(Relaxed),
            blob_bytes: c.blob_bytes_live.load(Relaxed),
            blobs_written: c.blobs_written.load(Relaxed),
            blob_bytes_written: c.blob_bytes_written.load(Relaxed),
            blob_reads: c.blob_reads.load(Relaxed),
            arena_bytes: inner.io.store.arena_bytes() + inner.io.blobs.arena_bytes(),
            stage_secs: StageSecs {
                build: inner.timing.build_ns.load(Relaxed) as f64 / 1e9,
                apply: inner.timing.apply_ns.load(Relaxed) as f64 / 1e9,
                write: inner.timing.write_ns.load(Relaxed) as f64 / 1e9,
                sync: inner.timing.sync_ns.load(Relaxed) as f64 / 1e9,
                commit: inner.timing.commit_ns.load(Relaxed) as f64 / 1e9,
                stall: inner.timing.stall_ns.load(Relaxed) as f64 / 1e9,
                pace: inner.io.pacer.waited_ns.load(Relaxed) as f64 / 1e9,
            },
        }
    }

    /// Checks the tree's structure and that the allocators hold exactly the
    /// pages and blobs that the durable tree, the checkpoints under way and
    /// the memtables reference, plus garbage still pinned by readers. Reads
    /// every page; for tests and simulation, while no write is in flight.
    pub fn check_invariants(&self) -> Result<()> {
        let inner = &self.inner;
        // A commit holds `durable` from replacing the version until it lets
        // go of the old one, so no commit is half done while this runs.
        let durable = inner.durable.lock();
        let v = inner.version.load_full();
        if let Some(t) = &v.tree {
            tree::check_invariants(&inner.io, &inner.opts.tree, t)?;
        }
        // The durable tree's blob counts match a count from scratch.
        let (mut pages, mut blob_pages) = (HashSet::new(), Vec::new());
        if let Some(t) = &v.tree {
            tree::reachable(t, &mut pages, &mut blob_pages);
        }
        let recount = BlobRefs::of(blob_pages);
        assert!(recount.counts == durable.blobs.counts && recount.bytes == durable.blobs.bytes, "blob counts drifted from the tree");
        let mut expected = durable.live.clone();
        let mut blobs: HashSet<PagePtr> = durable.blobs.counts.keys().map(BlobPtr::page_ptr).collect();
        for a in inner.pending.lock().iter() {
            let mut blob_pages = Vec::new();
            if let Some(r) = &a.root {
                tree::reachable(r, &mut expected, &mut blob_pages);
            }
            // Its superseded pages stay allocated until it commits, as do
            // the blobs written for its memtable.
            expected.extend(a.written.iter().copied());
            blobs.extend(blob_pages.iter().flat_map(|p| p.meta.blobs()).chain(a.blobs.iter().copied()).map(|b| b.page_ptr()));
        }
        // A memtable's blobs stay allocated until its checkpoint commits.
        for m in std::iter::once(&v.active).chain(&v.frozen) {
            blobs.extend(m.blobs.lock().iter().map(|(_, b)| b.page_ptr()));
        }
        for (what, store, expected) in [("page", &inner.io.store, &expected), ("blob", &inner.io.blobs, &blobs)] {
            let allocated: HashSet<(u8, u32)> = store.allocated().into_iter().collect();
            let live: HashSet<(u8, u32)> = expected.iter().map(|p| (p.class, p.slot)).collect();
            assert!(live.is_subset(&allocated), "a live {what} is not allocated");
            // With no older version left, no garbage awaits release. A
            // background thread can hold an older version for a moment
            // after a commit, so a check after `checkpoint` may find one.
            if inner.live_versions.load(SeqCst) == 1 {
                let leaked: Vec<_> = allocated.difference(&live).collect();
                assert!(leaked.is_empty(), "leaked {what} slots: {leaked:?}");
            }
        }
        Ok(())
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        self.inner.shutdown.store(true, SeqCst);
        self.inner.io.pacer.shutdown();
        {
            let _g = self.inner.signal_lock.lock();
            self.inner.signal.notify_all();
        }
        for w in self.workers.drain(..) {
            let _ = w.join();
        }
        if !self.inner.poisoned.load(SeqCst) {
            let _ = self.inner.lock_writer().wal.sync();
        }
    }
}

impl Inner {
    /// Takes the writer lock for a caller that serves no requests; see
    /// [`WriterGuard`].
    fn lock_writer(&self) -> WriterGuard<'_> {
        WriterGuard { inner: self, w: Some(self.writer.lock()) }
    }

    fn check_poisoned(&self) -> Result<()> {
        if self.poisoned.load(SeqCst) { Err(Error::Poisoned) } else { Ok(()) }
    }

    /// A failed write leaves the log or arenas in an unknown state, so the
    /// store stops accepting writes until it is reopened.
    fn poison_on_err<T>(&self, r: Result<T>) -> Result<T> {
        if r.is_err() {
            self.poisoned.store(true, SeqCst);
            let _g = self.signal_lock.lock();
            self.signal.notify_all();
        }
        r
    }

    fn notify(&self) {
        let _g = self.signal_lock.lock();
        self.signal.notify_all();
    }

    /// Marks the superblock for range deletes before the first one reaches
    /// the log.
    fn mark_range_deletes(&self) -> Result<()> {
        let mut durable = self.durable.lock();
        if !durable.sb.range_deletes {
            durable.sb.mark_range_deletes(&*self.storage)?;
        }
        self.range_deletes.store(true, Release);
        Ok(())
    }

    /// An id for a new blob, reserved durably before it is returned. The
    /// first reservation also marks the superblock for blobs.
    fn new_blob_id(&self) -> Result<u64> {
        let id = self.blob_ids.next.fetch_add(1, Relaxed);
        if id >= self.blob_ids.reserved.load(Acquire) {
            let mut durable = self.durable.lock();
            if id >= self.blob_ids.reserved.load(Acquire) {
                // Past every id handed out so far, this one included.
                let upto = self.blob_ids.next.load(Relaxed).max(id + 1) + BLOB_ID_BATCH;
                durable.sb.reserve_blob_ids(upto, &*self.storage)?;
                self.blob_ids.reserved.store(upto, Release);
            }
        }
        Ok(id)
    }

    /// Writes `value` to a blob of its own and returns the blob's pointer.
    /// A checkpoint's write is `paced`; see [`PageIo::write_blob`].
    fn write_blob(&self, value: &[u8], paced: bool) -> Result<BlobPtr> {
        self.io.write_blob(self.new_blob_id()?, value, paced)
    }

    /// Logs `ops` and inserts them in the memtable, each of which copies
    /// the bytes it keeps.
    ///
    /// A put of at least [`Options::blob_threshold`] bytes first writes its
    /// value to a blob, on this thread and outside every lock, and its
    /// record carries the blob's pointer. Writers thus write their large
    /// values in parallel, and the value reaches the drive once. The
    /// memtable keeps the value for reads and the pointer for the
    /// checkpoint.
    fn write<O: Op>(&self, ops: &[O], sync: bool) -> Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        if u32::try_from(ops.len()).is_err() {
            return Err(Error::InvalidArgument("too many ops in write batch".into()));
        }
        let threshold = self.opts.blob_threshold;
        // Count (4) + ops + first_seq (8) must fit in the WAL record's u32 length.
        let mut wal_body_len: u64 = 12;
        let (mut entry_bytes, mut user_bytes, mut ranges, mut large) = (0, 0, false, false);
        for op in ops {
            let op = op.op();
            let (key, value, op_wal) = match op {
                OpRef::Put(key, value) => {
                    let is_blob = value.len() >= threshold;
                    large |= is_blob;
                    let op_wal = if is_blob {
                        1 + 4 + key.len() as u64 + BlobPtr::ENCODED_LEN as u64
                    } else {
                        1 + 4 + key.len() as u64 + 4 + value.len() as u64
                    };
                    (key.len(), value.len(), op_wal)
                }
                OpRef::Delete(key) => (key.len(), 0, 1 + 4 + key.len() as u64),
                OpRef::DeleteRange(start, end) => {
                    ranges = true;
                    if end.is_some_and(|e| e.len() > MAX_KEY_LEN) {
                        return Err(Error::InvalidArgument("range end too large".into()));
                    }
                    let op_wal = 1 + 4 + start.len() as u64 + 1 + end.map_or(0, |e| 4 + e.len() as u64);
                    (start.len(), end.map_or(0, <[u8]>::len), op_wal)
                }
            };
            if key > MAX_KEY_LEN || value > MAX_VALUE_LEN {
                return Err(Error::InvalidArgument("key or value too large".into()));
            }
            wal_body_len = wal_body_len.saturating_add(op_wal);
            if wal_body_len > u32::MAX as u64 {
                return Err(Error::InvalidArgument("write batch exceeds maximum WAL record size".into()));
            }
            entry_bytes += op_entry_bytes(op);
            user_bytes += (key + value) as u64;
        }
        self.check_poisoned()?;
        if ranges && !self.range_deletes.load(Acquire) {
            let r = self.mark_range_deletes();
            self.poison_on_err(r)?;
        }
        let blobs: Vec<Option<BlobPtr>> = match large {
            true => {
                let written = ops.iter().map(|op| match op.op() {
                    OpRef::Put(_, value) if value.len() >= threshold => self.write_blob(value, false).map(Some),
                    _ => Ok(None),
                });
                let written = written.collect();
                self.poison_on_err(written)?
            }
            false => Vec::new(),
        };
        thread_local! {
            static BODY: std::cell::RefCell<wal::Body> = Default::default();
        }
        BODY.with_borrow_mut(|body| {
            // Everything but the sequence number is encoded and checksummed
            // before queueing, which keeps the writer lock's turns short.
            body.encode(ops, &blobs);
            let request = Request {
                body,
                ops: ops.len() as u64,
                entry_bytes,
                user_bytes,
                sync,
                shard: Inflight::shard(),
                next: AtomicPtr::new(std::ptr::null_mut()),
                out: UnsafeCell::new(None),
                done: AtomicBool::new(false),
            };
            self.enqueue(&request);
            self.await_request(&request);
            // SAFETY: `done` is set, so the writer that served the request
            // has stored `out` and no longer touches it.
            let a = unsafe { (*request.out.get()).take() }.expect("served request")?;
            // A synchronous batch becomes visible once it is durable.
            let flushed = a.flush.map_or(Ok(()), |log| log.flush()).and_then(|()| a.sync_to.map_or(Ok(()), |(log, end)| log.sync_to(end)));
            // SAFETY: see `Assigned::mem`; this writer stays counted in
            // until the `exit` below, its last use of the memtable.
            let mem = unsafe { &*a.mem };
            if large {
                let logged = blobs.iter().enumerate().filter_map(|(i, blob)| blob.map(|blob| (a.seq + i as u64, blob)));
                mem.blobs.lock().extend(logged);
            }
            mem.insert_all(ops, a.seq, a.ticket, ranges);
            self.commits.commit(a.ticket);
            mem.inflight.exit(request.shard);
            self.poison_on_err(flushed)
        })
    }

    fn enqueue(&self, request: &Request) {
        let p = request as *const Request as *mut Request;
        let mut head = self.queue.load(Relaxed);
        loop {
            request.next.store(head, Relaxed);
            match self.queue.compare_exchange_weak(head, p, Release, Relaxed) {
                Ok(_) => return,
                Err(h) => head = h,
            }
        }
    }

    /// Returns once `request` is served: by this thread, if it takes the
    /// writer lock, or by whichever writer holds it.
    fn await_request(&self, request: &Request) {
        let mut spins = 0;
        loop {
            if request.done.load(Acquire) {
                return;
            }
            if let Some(w) = self.writer.try_lock() {
                thread_local! {
                    /// The requests a turn served, kept between turns so a
                    /// turn allocates nothing.
                    static SERVED: std::cell::RefCell<Vec<usize>> = const { std::cell::RefCell::new(Vec::new()) };
                }
                SERVED.with_borrow_mut(|served| {
                    let mut w = WriterGuard { inner: self, w: Some(w) };
                    served.clear();
                    self.serve(&mut w, served);
                    // Releasing the lock wakes a writer to take the next turn.
                    drop(w);
                    Self::wake(served);
                });
                continue;
            }
            if spins < REQUEST_SPINS {
                spins += 1;
                std::hint::spin_loop();
                continue;
            }
            let key = request as *const Request as usize;
            let deadline = std::time::Instant::now() + REQUEST_PARK;
            // Park only while the lock is held. The fence pairs with the one
            // in `WriterGuard::drop`: either this check sees the lock free,
            // or the writer releasing it sees this request queued and wakes
            // a writer to serve it.
            let waiting = || {
                std::sync::atomic::fence(SeqCst);
                !request.done.load(Acquire) && self.writer.is_locked()
            };
            // SAFETY: the callbacks neither panic nor call into the parking
            // lot.
            unsafe {
                parking_lot_core::park(key, waiting, || {}, |_, _| {}, parking_lot_core::DEFAULT_PARK_TOKEN, Some(deadline));
            }
        }
    }

    /// One turn at the writer lock: serves the requests the last turn left,
    /// then those queued now, oldest first, and adds their keys to `served`
    /// for [`Self::wake`] once the lock is released.
    ///
    /// A turn takes the queue once and serves at most [`TURN_LIMIT`]
    /// requests, so it ends and lets its own batch commit. A turn rotates the
    /// memtable only before serving anything: its writer's own batch, once
    /// served, sits in the memtable a rotation may have to wait to
    /// checkpoint. A request needing a rotation after that waits for the next
    /// turn.
    fn serve(&self, w: &mut Writer, served: &mut Vec<usize>) {
        let mut p = self.queue.swap(std::ptr::null_mut(), Acquire);
        // The queue runs newest first: its requests join the carried ones
        // in that order, then turn around in place.
        let carried = w.carried.len();
        while !p.is_null() {
            w.carried.push_back(p as usize);
            // SAFETY: a queued request stays alive until it is done.
            p = unsafe { (*p).next.load(Relaxed) };
        }
        w.carried.make_contiguous()[carried..].reverse();
        while let Some(&key) = w.carried.front() {
            if served.len() == TURN_LIMIT || !served.is_empty() && w.active.bytes() >= self.opts.memtable_limit() {
                break;
            }
            w.carried.pop_front();
            // SAFETY: as above; its writer reads `out` only after `done`.
            let request = unsafe { &*(key as *const Request) };
            let out = self.assign(w, request);
            unsafe { *request.out.get() = Some(out) };
            request.done.store(true, Release);
            served.push(key);
        }
    }

    /// Wakes the writers of served requests that parked. Only the keys are
    /// used: the requests themselves may be gone.
    fn wake(keys: &[usize]) {
        for &key in keys {
            // SAFETY: the callback neither panics nor calls into the
            // parking lot.
            unsafe { parking_lot_core::unpark_one(key, |_| parking_lot_core::DEFAULT_UNPARK_TOKEN) };
        }
    }

    /// Gives one batch its sequence numbers, logs it, and registers its
    /// ticket.
    fn assign(&self, w: &mut Writer, r: &Request) -> Result<Assigned> {
        self.check_poisoned()?;
        if w.active.bytes() >= self.opts.memtable_limit() {
            let _ = w.active.filled.set(std::time::Instant::now());
            let res = self.rotate(w);
            self.poison_on_err(res)?;
        }
        // SAFETY: the request's writer waits, keeping its body alive.
        let body = unsafe { &*r.body };
        let seq = w.next_seq;
        w.next_seq += r.ops;
        w.wal.append_body(body, seq);
        w.user_bytes += r.user_bytes;
        w.wal_bytes += body.record_len() as u64;
        // A synchronous batch syncs after the lock is released, sharing a
        // write and fsync with batches that arrive meanwhile. Otherwise one
        // batch per `wal_buffer_bytes` of log flushes it.
        let len = w.wal.len();
        let mut sync_to = None;
        let mut flush = None;
        if r.sync {
            sync_to = Some((w.wal.log(), len));
        } else if len - w.flush_claimed >= self.opts.wal_buffer_bytes as u64 {
            w.flush_claimed = len;
            flush = Some(w.wal.log());
        }
        w.active.counts.last_seq.store(seq + r.ops - 1, Release);
        w.active.counts.bytes.fetch_add(r.entry_bytes, Relaxed);
        w.active.inflight.enter(r.shard);
        let ticket = w.next_ticket;
        w.next_ticket += 1;
        self.commits.register(ticket, seq + r.ops - 1);
        Ok(Assigned { mem: Arc::as_ptr(&w.active), seq, ticket, sync_to, flush })
    }

    /// Brings every write made so far into the durable tree, for a backup,
    /// and leaves checkpoints their pace.
    ///
    /// [`Db::checkpoint`] would run the checkpoint at full speed, which on a
    /// store serving 500,000 operations a second held client p99 near 170 ms
    /// for the second it took, against 39 ms at most paced. This freezes the active memtable once
    /// nothing is frozen ahead of it, so its checkpoint is paced as one that
    /// filled, and brings the deadline of each checkpoint it waits on in to
    /// [`BACKUP_FLUSH_WITHIN`]. While a checkpoint is under way it waits
    /// without the writer lock, since a rotation then would make writers
    /// wait for a frozen slot and lift the pace.
    ///
    /// Returns the last sequence number given out before the flush began.
    /// Once this returns, every write up to it is in the durable tree.
    fn flush_paced(&self) -> Result<u64> {
        // The newest memtable that holds a write: every write made so far
        // is in it or in one frozen before it.
        let (want, through) = {
            let w = self.lock_writer();
            let want = if w.active.is_empty() { self.version.load().frozen.first().map(|m| m.id) } else { Some(w.active.id) };
            (want, w.next_seq - 1)
        };
        let Some(want) = want else { return Ok(through) };
        loop {
            self.check_poisoned()?;
            let pending = |v: &Version| v.active.id == want || v.frozen.iter().any(|m| m.id <= want);
            let (waiting, idle) = {
                let v = self.version.load();
                (pending(&v), v.frozen.is_empty())
            };
            if !waiting {
                return Ok(through);
            }
            if idle {
                let mut w = self.lock_writer();
                if w.active.id == want && self.version.load().frozen.is_empty() {
                    let _ = w.active.filled.set(std::time::Instant::now());
                    let r = self.rotate(&mut w);
                    self.poison_on_err(r)?;
                }
            }
            if self.opts.background {
                self.io.pacer.finish_within(BACKUP_FLUSH_WITHIN);
                let mut g = self.signal_lock.lock();
                if pending(&self.version.load()) && !self.poisoned.load(SeqCst) {
                    self.signal.wait_for(&mut g, std::time::Duration::from_millis(50));
                }
            } else {
                self.checkpoint_step()?;
            }
        }
    }

    /// Freezes the active memtable and starts a new one with a new log
    /// segment. Waits (or checkpoints inline) until a frozen slot is free.
    fn rotate(&self, w: &mut Writer) -> Result<()> {
        let stall = std::time::Instant::now();
        loop {
            if self.version.load().frozen.len() < self.opts.max_frozen {
                break;
            }
            // Writers wait on the checkpoint: let it run at full speed.
            self.io.pacer.stop();
            w.active.waited.store(true, Relaxed);
            self.check_poisoned()?;
            if self.opts.background {
                let mut g = self.signal_lock.lock();
                if self.version.load().frozen.len() >= self.opts.max_frozen && !self.poisoned.load(SeqCst) {
                    self.signal.wait_for(&mut g, std::time::Duration::from_millis(50));
                }
            } else {
                self.checkpoint_step()?;
            }
        }
        self.timing.stall_ns.fetch_add(since(stall), Relaxed);
        let id = w.active.id + 1;
        if self.opts.preallocate_log && !self.opts.background && self.recycler.is_empty() {
            // No thread prepares segments ahead, so this one is prepared
            // now, and a simulated run stays deterministic.
            self.recycler.prepare(&*self.storage, self.recycler.segment_len(self.opts.log_segment_len()), |_| true);
        }
        // The old segment must be durable before the new one's file takes a
        // record, so that recovery always replays a prefix of history. This
        // thread holds the writer lock, so it leaves that sync, and the sync
        // of the new segment's directory entry, to the new segment's first
        // write: the new segment buffers its records until then, and its
        // first flush or sync, outside the writer lock, runs this first.
        // The old segment's buffers then wait here for the next rotation.
        let settle = {
            let (old, storage, spare) = (w.wal.log(), self.storage.clone(), self.log_buffers.clone());
            move || -> Result<()> {
                old.sync_to(old.len())?;
                storage.sync_dir()?;
                *spare.lock() = Some(old.take_buffers());
                Ok(())
            }
        };
        let buffers = self.log_buffers.lock().take().unwrap_or_default();
        let sync_blobs = Some(self.sync_blobs.clone());
        let wal = WalWriter::create_deferred(&*self.storage, id, self.recycler.take(), buffers, sync_blobs, Box::new(settle))?;
        let mem = Arc::new(Mem::new(id, &self.opts, w.next_seq - 1, &self.mem_pool));
        {
            let _g = self.version_lock.lock();
            let v = self.version.load();
            let mut frozen = vec![w.active.clone()];
            frozen.extend(v.frozen.iter().cloned());
            if frozen.len() > 1 {
                // A frozen memtable now waits behind the checkpoint under way.
                self.io.pacer.stop();
            }
            let epoch = v._epoch.clone();
            self.version.store(Arc::new(Version {
                active: mem.clone(),
                frozen,
                tree: v.tree.clone(),
                _epoch: epoch,
                _live: LiveVersion::new(&self.live_versions),
            }));
        }
        *self.newest_log.lock() = wal.log();
        w.wal = wal;
        w.flush_claimed = 0;
        w.active = mem;
        self.notify();
        Ok(())
    }

    /// The newest committed value of `key`.
    fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let v = self.version.load();
        let visible = self.commits.visible.load(Acquire);
        self.get_in(&v, key, &|seq, ticket| self.commits.sees(visible, seq, ticket))
    }

    /// The value of `key` in version `v`, reading the memtables through
    /// `view`. The tree holds only committed batches.
    ///
    /// A get reads the range deletes after the versions it returns. A
    /// batch's range deletes are in their memtable before it commits, so a
    /// get that saw a version from a committed batch then sees that batch's
    /// range deletes too, and never half of a batch that both writes and
    /// range-deletes a key. A get that finds a range delete covering the key
    /// looks for a version newer than the delete, and reads the deletes
    /// again after finding one, since its batch may have committed since.
    fn get_in(&self, v: &Version, key: &[u8], view: View) -> Result<Option<Bytes>> {
        let hash = bloom::hash_key(key);
        let mems = || std::iter::once(&v.active).chain(&v.frozen);
        let covering = || mems().map(|m| m.ranges.covering(key, view)).max().unwrap_or(0);
        let found = mems().find_map(|m| m.get(key, hash, view));
        let mut covered = covering();
        if covered == 0 {
            return match (found, &v.tree) {
                (Some(val), _) => Ok(val.into_put()),
                (None, Some(t)) => match tree::get(&self.io, t, key, hash)? {
                    Some(found) => found.resolve(&self.io),
                    None => Ok(None),
                },
                (None, None) => Ok(None),
            };
        }
        loop {
            // Memtables run newest first, and each holds newer versions than
            // the next.
            let newer = move |seq, ticket| seq > covered && view(seq, ticket);
            let Some(val) = mems().take_while(|m| m.counts.last_seq.load(Acquire) > covered).find_map(|m| m.get(key, hash, &newer)) else {
                return Ok(None);
            };
            match covering() {
                again if again == covered => return Ok(val.into_put()),
                again => covered = again,
            }
        }
    }
}

/// A consistent view of the store: every batch committed when it was
/// taken, and none after. Reads through one snapshot agree with each other
/// however long they run. Holding one keeps its memtables in memory and its
/// tree's pages on disk. Drop snapshots and iterators before reopening the
/// store, which may reuse the pages they read.
#[derive(Clone)]
pub struct Snapshot {
    inner: Arc<Inner>,
    version: Arc<Version>,
    seq: u64,
}

impl Snapshot {
    fn new(inner: Arc<Inner>) -> Self {
        let version = inner.version.load_full();
        Self::from_version(inner, version)
    }

    fn from_version(inner: Arc<Inner>, version: Arc<Version>) -> Self {
        // Read `assigned` before `version.active.counts.last_seq`, opposite
        // `assign`'s Release stores, and clamp to `version`'s active memtable
        // so a concurrent rotation cannot advance `seq` past the memtables
        // this snapshot holds.
        let assigned = inner.commits.assigned.load(Acquire);
        let limit = version.active.counts.last_seq.load(Acquire);
        let seq = inner.commits.wait_visible(assigned.min(limit));
        Self { inner, version, seq }
    }

    /// The sequence number of the last write the snapshot holds.
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// The range deletes in the snapshot's memtables, if any.
    fn overlay(&self) -> Option<Overlay> {
        let v = &self.version;
        Overlay::new(std::iter::once(&v.active).chain(&v.frozen).filter_map(|m| m.ranges.load()).collect(), self.seq)
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let seq = self.seq;
        self.inner.get_in(&self.version, key, &|s, _| s <= seq)
    }

    /// Up to `limit` live entries with keys in `[start, end)`, in order.
    pub fn scan(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> Result<Vec<(Bytes, Bytes)>> {
        collect_scan(Forward::new(self, start, end), limit)
    }

    /// An iterator over live entries with keys in `[start, end)`, in key
    /// order.
    pub fn iter(&self, start: &[u8], end: Option<&[u8]>) -> DbIter {
        DbIter(Walk::Forward(Forward::new(self, start, end)))
    }

    /// [`Snapshot::iter`] in descending key order.
    pub fn iter_rev(&self, start: &[u8], end: Option<&[u8]>) -> DbIter {
        DbIter(Walk::Reverse(Reverse::new(self, start, end)))
    }

    /// An iterator over live entries whose keys start with `prefix`.
    pub fn prefix(&self, prefix: &[u8]) -> DbIter {
        self.iter(prefix, prefix_end(prefix).as_deref())
    }

    /// [`Snapshot::prefix`] in descending key order.
    pub fn prefix_rev(&self, prefix: &[u8]) -> DbIter {
        self.iter_rev(prefix, prefix_end(prefix).as_deref())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::{FaultConfig, SimStorage};

    /// A snapshot whose loaded `Version` predates a memtable rotation must
    /// clamp `seq()` to that version's active memtable rather than reporting
    /// writes only present in newer memtables.
    #[test]
    fn snapshot_seq_clamps_to_loaded_version() {
        let disk = Arc::new(SimStorage::new(11, FaultConfig::default()));
        let opts = Options { background: false, ..Options::default() };
        let db = Db::open(disk, opts).unwrap();
        db.put(b"k1", b"v1").unwrap();
        let version = db.inner.version.load_full();

        db.freeze().unwrap();
        db.put(b"k2", b"v2").unwrap();
        assert_eq!(db.last_seq(), 2);

        let snap = Snapshot::from_version(db.inner.clone(), version);
        assert_eq!(snap.seq(), 1);
        assert_eq!(snap.get(b"k1").unwrap().as_deref(), Some(&b"v1"[..]));
        assert_eq!(snap.get(b"k2").unwrap(), None);
    }

    /// Dropping a `Db` while a slow-paced background checkpoint is waiting in
    /// the pacer must stop pacing and finish promptly.
    #[test]
    fn drop_stops_paced_checkpoint() {
        let disk = Arc::new(SimStorage::new(12, FaultConfig::default()));
        let opts = Options {
            tree: TreeConfig { leaf_size: 4 << 10, max_pivots: 8, min_pivots: 2, max_levels: 3, ..TreeConfig::default() },
            checkpoint_distance: 4,
            cache_bytes: 64 << 10,
            background: true,
            merge_threads: 1,
            pace_checkpoints: true,
            ..Options::default()
        };
        let db = Db::open(disk, opts).unwrap();
        // Start a very long pace schedule directly and trigger a background
        // checkpoint so `lionturtle-apply` hits `pacer.take()`.
        db.inner.io.pacer.start(crate::tree::io::Pace {
            expected: 32 << 10,
            target: std::time::Duration::from_secs(60),
            progress: Box::new(|| 0.0),
            fill: 0.75,
        });
        for i in 0..200u32 {
            db.put(format!("k{i:05}").as_bytes(), &[b'v'; 64]).unwrap();
        }
        db.freeze().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(50));
        let t = std::time::Instant::now();
        drop(db);
        assert!(t.elapsed() < std::time::Duration::from_secs(2), "Db::drop blocked for {:?}", t.elapsed());
    }
}
