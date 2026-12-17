//! The write-ahead log.
//!
//! Each memtable owns one log segment, `wal-<id>.log`, which is retired as
//! soon as the checkpoint that absorbs its memtable is durable. A segment's
//! file takes its first record only once the segment before it is durable
//! (see [`Log::settle`]), so the segments on disk always hold a prefix of
//! history, without a sync when the memtable rotates. A retired
//! segment is kept for reuse (see [`Recycler`]) or deleted. A segment is a
//! sequence of records, one per write batch:
//!
//! ```text
//! crc32c: u32 | len: u32 | count: u32 | op* | first_seq: u64
//! op = kind: u8 | key_len: u32 | key | (value_len: u32 | value)?   (value only for puts)
//!    | kind: u8 | start_len: u32 | start | has_end: u8 | (end_len: u32 | end)?   (range deletes)
//!    | kind: u8 | key_len: u32 | key | blob pointer   (puts of values written to blobs)
//! ```
//!
//! lionturtle 0.6 and earlier read a range delete as a torn record, so a
//! store marks its superblock before it logs one; see
//! [`crate::pagestore::Superblock::range_deletes`]. The same holds for a
//! put that carries a blob pointer and [`crate::pagestore::Superblock::blobs`].
//!
//! A writer writes a large value to a blob before it logs the put, and the
//! record carries the blob's pointer in the value's place. A sync makes the
//! blobs durable before the records that point to them, so every synced
//! record's blobs are whole. An unsynced record can outlive its blob in a
//! crash; replay reads each blob a record points to, and a record whose blob
//! fails its checksum ends replay as a torn record does. A blob's checksum
//! covers its id, and no id is used twice, so such a record fails in every
//! later recovery too, whatever its blob's slot holds by then.
//!
//! The checksum covers everything after itself. The sequence number comes
//! last so that writers can encode and checksum the rest of a record before
//! taking the lock that assigns sequence numbers.
//!
//! Records are written in whole 4 KiB blocks, the last one zero-filled past
//! the final record. Replay stops at the first record that is truncated,
//! zeroed, fails its checksum, or breaks the sequence-number chain: that
//! record and everything after it are the zero fill or the torn tail of the
//! last unsynced write. A reused segment still holds its old records past the
//! new ones; their sequence numbers are all covered by a checkpoint, so
//! replay skips them.

use crate::blob::BlobPtr;
use crate::error::Result;
use crate::storage::{DIRECT_ALIGN, File, Storage};
use crate::types::{Op, OpRef, WriteOp};
use bytes::Bytes;
use parking_lot::{Mutex, lock_api::ArcMutexGuard};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

const HEADER_LEN: usize = 8;
const KIND_PUT: u8 = 0;
const KIND_DELETE: u8 = 1;
const KIND_DELETE_RANGE: u8 = 2;
const KIND_PUT_BLOB: u8 = 3;

/// Makes durable whatever the log's records point to, before a sync makes
/// the records durable.
pub type PreSync = Arc<dyn Fn() -> Result<()> + Send + Sync>;

/// What a segment's first write to its file waits for; see
/// [`WalWriter::create_deferred`].
pub type Settle = Box<dyn FnOnce() -> Result<()> + Send>;

pub fn segment_name(id: u64) -> String {
    format!("wal-{id:016x}.log")
}

fn recycled_name(n: u64) -> String {
    format!("recycled-{n:016x}.log")
}

/// Log segments kept for the memtables to come: retired ones, and ones
/// written ahead as zeros (see [`Recycler::prepare`]).
///
/// A new segment written over one of these keeps the file's length and its
/// allocated blocks, so fdatasync has no file size or block allocation to
/// journal, only data to write. On ext4 that halves the cost of a
/// synchronous write.
///
/// Of retired segments, only those created since the store opened are kept.
/// Once retired, every record in one has a sequence number its checkpoint
/// covers. A segment replayed at recovery can hold records past a crash
/// point, which are not covered, so it is deleted instead.
pub struct Recycler {
    pool: Mutex<Pool>,
    /// The first segment created since the store opened.
    first_new: u64,
    /// Bytes in the longest segment kept so far.
    longest: AtomicU64,
}

struct Pool {
    names: Vec<String>,
    next: u64,
}

/// Segments kept at most. Each memtable rotation takes one, and each
/// checkpoint returns one.
const MAX_RECYCLED: usize = 2;

/// Bytes of zeros written at a time while preparing a segment.
const PREPARE_STEP: u64 = 1 << 20;

fn preparing_name(n: u64) -> String {
    format!("preparing-{n:016x}.log")
}

impl Recycler {
    /// Adopts the kept segments left in storage, and removes any left half
    /// prepared. A retired segment enters the pool only after its
    /// checkpoint is durable, and a prepared one holds zeros, so none holds
    /// a record recovery would apply. `first_new` is the id of the first
    /// segment this store creates.
    pub fn open(storage: &dyn Storage, first_new: u64) -> Result<Self> {
        let mut found = Vec::new();
        for name in storage.list()? {
            if name.starts_with("preparing-") && name.ends_with(".log") {
                storage.remove(&name)?;
            } else if let Some(hex) = name.strip_prefix("recycled-").and_then(|n| n.strip_suffix(".log"))
                && let Ok(n) = u64::from_str_radix(hex, 16)
            {
                found.push((n, name));
            }
        }
        found.sort_unstable();
        let next = found.last().map_or(0, |(n, _)| n + 1);
        let keep = found.len().min(MAX_RECYCLED);
        for (_, name) in found.drain(keep..) {
            storage.remove(&name)?;
        }
        let mut longest = 0;
        for (_, name) in &found {
            longest = longest.max(storage.open(name, false)?.len()?);
        }
        let names = found.into_iter().map(|(_, name)| name).collect();
        Ok(Self { pool: Mutex::new(Pool { names, next }), first_new, longest: AtomicU64::new(longest) })
    }

    /// Retires segment `id`, whose checkpoint is durable: keeps it for reuse
    /// if it qualifies and the pool has room, and deletes it otherwise.
    pub fn retire(&self, storage: &dyn Storage, id: u64) -> Result<()> {
        let mut pool = self.pool.lock();
        if id >= self.first_new && pool.names.len() < MAX_RECYCLED {
            let name = recycled_name(pool.next);
            pool.next += 1;
            storage.rename(&segment_name(id), &name)?;
            self.longest.fetch_max(storage.open(&name, false)?.len()?, Ordering::Relaxed);
            pool.names.push(name);
        } else {
            storage.remove(&segment_name(id))?;
        }
        Ok(())
    }

    /// A kept segment to write the next one over, if any.
    pub fn take(&self) -> Option<String> {
        self.pool.lock().names.pop()
    }

    pub fn is_empty(&self) -> bool {
        self.pool.lock().names.is_empty()
    }

    /// Bytes a prepared segment should span to hold one memtable's log:
    /// `expected`, or the longest segment kept so far if that was longer.
    pub fn segment_len(&self, expected: u64) -> u64 {
        expected.max(self.longest.load(Ordering::Relaxed)).next_multiple_of(DIRECT_ALIGN as u64)
    }

    /// Writes a segment of `len` zeroed bytes and adds it to the pool, so
    /// that the memtable rotation that takes it finds every block
    /// allocated. Returns whether it did: a failed write only leaves the
    /// pool as it was, and the next segment then grows as it is written.
    ///
    /// The zeros go to a file of their own, under a name recovery removes,
    /// and the file joins the pool once they are durable. Zeroing the file
    /// that takes the log's writes would hold up each write that overlaps a
    /// fill: on XFS, a durable 20 KB write took 219 us at the median while
    /// 16 MiB of its segment was being zeroed, against 46 us otherwise.
    ///
    /// `pace` is called with the bytes written so far, after each
    /// [`PREPARE_STEP`]. It returns when the next step may go ahead, or
    /// false to abandon the segment.
    pub fn prepare(&self, storage: &dyn Storage, len: u64, mut pace: impl FnMut(u64) -> bool) -> bool {
        let n = {
            let mut pool = self.pool.lock();
            pool.next += 1;
            pool.next - 1
        };
        let (tmp, name) = (preparing_name(n), recycled_name(n));
        let mut fill = || -> std::io::Result<bool> {
            let file = storage.open_direct(&tmp, true)?;
            let mut zeros = Vec::new();
            let mut written = 0;
            while written < len {
                let step = PREPARE_STEP.min(len - written);
                write_zeros(&*file, written, step, &mut zeros)?;
                written += step;
                if !pace(written) {
                    return Ok(false);
                }
            }
            file.sync_data()?;
            storage.rename(&tmp, &name)?;
            Ok(true)
        };
        if !matches!(fill(), Ok(true)) {
            let _ = storage.remove(&tmp);
            return false;
        }
        let mut pool = self.pool.lock();
        if pool.names.len() < MAX_RECYCLED {
            self.longest.fetch_max(len, Ordering::Relaxed);
            pool.names.push(name);
        } else {
            // Checkpoints filled the pool meanwhile.
            let _ = storage.remove(&name);
        }
        true
    }
}

/// Zeroes `[start, start + len)` of `file` as written blocks, without making
/// them durable. Both ends must be multiples of [`DIRECT_ALIGN`]. `zeros`
/// keeps the buffer of zeros between calls.
fn write_zeros(file: &dyn File, start: u64, len: u64, zeros: &mut Vec<Block>) -> std::io::Result<()> {
    match file.write_zeroes(start, len) {
        Err(e) if e.kind() == std::io::ErrorKind::Unsupported => {}
        r => return r,
    }
    if zeros.is_empty() {
        zeros.resize((len as usize).div_ceil(DIRECT_ALIGN).min((PREPARE_STEP as usize) / DIRECT_ALIGN), Block([0; DIRECT_ALIGN]));
    }
    // SAFETY: a `Block` is a byte array without padding, as in
    // `Staging::write`.
    let bytes = unsafe { std::slice::from_raw_parts(zeros.as_ptr().cast::<u8>(), zeros.len() * DIRECT_ALIGN) };
    let mut offset = start;
    while offset < start + len {
        let n = bytes.len().min((start + len - offset) as usize);
        file.write_all_at(&bytes[..n], offset)?;
        offset += n as u64;
    }
    Ok(())
}

/// Ids of all log segments in storage, ascending.
pub fn list_segments(storage: &dyn Storage) -> Result<Vec<u64>> {
    let mut ids: Vec<u64> = storage
        .list()?
        .iter()
        .filter_map(|name| name.strip_prefix("wal-")?.strip_suffix(".log"))
        .filter_map(|hex| u64::from_str_radix(hex, 16).ok())
        .collect();
    ids.sort_unstable();
    Ok(ids)
}

/// Bytes a batch occupies in the log.
#[cfg(test)]
pub fn encoded_len(ops: &[WriteOp]) -> usize {
    let op_len = |op: &WriteOp| match op.op() {
        OpRef::Put(key, value) => 1 + 4 + key.len() + 4 + value.len(),
        OpRef::Delete(key) => 1 + 4 + key.len(),
        OpRef::DeleteRange(start, end) => 1 + 4 + start.len() + 1 + end.map_or(0, |e| 4 + e.len()),
    };
    HEADER_LEN + 12 + ops.iter().map(op_len).sum::<usize>()
}

/// A record without its sequence number: the bytes between the header and
/// the sequence number, and the checksum of everything before the sequence
/// number.
#[derive(Default)]
pub struct Body {
    bytes: Vec<u8>,
    crc: u32,
}

impl Body {
    /// Encodes `ops`, reusing this body's buffer. Where `blobs` holds a
    /// pointer at an op's position, the op is a put whose value is in that
    /// blob, and the record carries the pointer; `blobs` may be empty.
    pub fn encode<O: Op>(&mut self, ops: &[O], blobs: &[Option<BlobPtr>]) {
        debug_assert!(u32::try_from(ops.len()).is_ok(), "batch op count exceeds u32");
        let buf = &mut self.bytes;
        buf.clear();
        buf.extend_from_slice(&(ops.len() as u32).to_le_bytes());
        encode_ops(buf, ops, blobs);
        debug_assert!(u32::try_from(buf.len() + 8).is_ok(), "WAL record length exceeds u32");
        let len = (buf.len() + 8) as u32;
        self.crc = crc32c::crc32c_append(crc32c::crc32c(&len.to_le_bytes()), buf);
    }

    /// Bytes the full record occupies in the log.
    pub fn record_len(&self) -> usize {
        HEADER_LEN + self.bytes.len() + 8
    }

    fn append_to(&self, buf: &mut Vec<u8>, first_seq: u64) {
        let seq = first_seq.to_le_bytes();
        let crc = crc32c::crc32c_append(self.crc, &seq);
        buf.extend_from_slice(&crc.to_le_bytes());
        buf.extend_from_slice(&((self.bytes.len() + 8) as u32).to_le_bytes());
        buf.extend_from_slice(&self.bytes);
        buf.extend_from_slice(&seq);
    }
}

#[cfg(test)]
pub fn encode(buf: &mut Vec<u8>, first_seq: u64, ops: &[WriteOp]) {
    let mut body = Body::default();
    body.encode(ops, &[]);
    body.append_to(buf, first_seq);
}

fn encode_ops<O: Op>(buf: &mut Vec<u8>, ops: &[O], blobs: &[Option<BlobPtr>]) {
    let put_bytes = |buf: &mut Vec<u8>, b: &[u8]| {
        buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
        buf.extend_from_slice(b);
    };
    for (i, op) in ops.iter().enumerate() {
        match op.op() {
            OpRef::Put(key, _) if blobs.get(i).is_some_and(Option::is_some) => {
                buf.push(KIND_PUT_BLOB);
                put_bytes(buf, key);
                buf.extend_from_slice(&blobs[i].expect("checked").encode());
            }
            OpRef::Put(key, value) => {
                buf.push(KIND_PUT);
                put_bytes(buf, key);
                put_bytes(buf, value);
            }
            OpRef::Delete(key) => {
                buf.push(KIND_DELETE);
                put_bytes(buf, key);
            }
            OpRef::DeleteRange(start, end) => {
                buf.push(KIND_DELETE_RANGE);
                put_bytes(buf, start);
                match end {
                    Some(end) => {
                        buf.push(1);
                        put_bytes(buf, end);
                    }
                    None => buf.push(0),
                }
            }
        }
    }
}

/// Appends records to one segment. Records accumulate in memory until
/// [`flush`](Self::flush) writes them or [`sync`](Self::sync) makes them durable.
pub struct WalWriter {
    log: Arc<Log>,
}

/// One segment's buffered records, writes and fsyncs. It has its own locks,
/// so synchronous writers sync it after releasing the writer's lock.
///
/// Writes bypass the page cache. A buffered write of a few bytes into a page
/// cached as a large folio dirties the whole folio, so each fsync would write
/// back up to megabytes; a direct write of whole blocks writes only those.
///
/// Synchronous writers share fsyncs. One at a time leads: it writes every
/// buffered record, its own and the others', in one write, then fsyncs. The
/// rest wait for that fsync to end and return if it covered them. A group of
/// writers costs one write and one fsync, and none waits behind an fsync it
/// does not need. Waiters park without a lock and wake to check atomics, so
/// a large group wakes at once rather than taking turns at a mutex.
pub struct Log {
    file: Arc<dyn File>,
    pending: Mutex<Pending>,
    /// Held while writing to the file, so writes complete in offset order.
    io: Arc<Mutex<Staging>>,
    /// Bytes whose writes have completed, contiguous from the start of the
    /// segment.
    completed: AtomicU64,
    /// Bytes known durable.
    synced: AtomicU64,
    /// Whether a leader is writing and fsyncing.
    syncing: AtomicBool,
    group: SyncGroup,
    /// A failed write leaves a gap no fsync can fill, and after a failed
    /// fsync, a later one can succeed without the data being durable, so
    /// after either, no sync of this segment succeeds.
    failed: AtomicBool,
    /// Run by each sync before it writes; see [`PreSync`].
    pre_sync: Option<PreSync>,
    /// What the segment's first write to its file waits for, until it has
    /// run; see [`Log::settle`].
    unsettled: Mutex<Option<Settle>>,
    /// Whether the file may take writes: nothing is left to settle.
    settled: AtomicBool,
}

/// On a slow drive, starting the next sync as soon as one writer wakes
/// tends to split a busy group in two. Other writers waking from the
/// same sync miss the next one and have to wait for a second round.
///
/// If the previous sync had waiters but nobody joined in its last
/// millisecond, give those writers a short window to rejoin. The window
/// starts when that sync finishes, so a writer arriving after a lull
/// skips it. Relaxed timestamps only guide batching. The durable offset
/// still decides when a writer may return.
struct SyncGroup {
    origin: Instant,
    last_waiter: AtomicU64,
    until: AtomicU64,
}

impl SyncGroup {
    const QUIET_US: u64 = 1_000;
    const WINDOW_US: u64 = 150;

    fn new() -> Self {
        Self { origin: Instant::now(), last_waiter: AtomicU64::new(0), until: AtomicU64::new(0) }
    }

    fn micros(&self) -> u64 {
        // Reserve zero for a sync that had no waiters.
        self.origin.elapsed().as_micros() as u64 + 1
    }

    fn join(&self) {
        self.last_waiter.store(self.micros(), Ordering::Relaxed);
    }

    fn begin(&self) {
        self.last_waiter.store(0, Ordering::Relaxed);
        let until = self.until.load(Ordering::Relaxed);
        if until != 0 {
            let remaining = until.saturating_sub(self.micros());
            if remaining > 0 {
                std::thread::sleep(Duration::from_micros(remaining));
            }
        }
    }

    fn finish(&self) {
        let last = self.last_waiter.load(Ordering::Relaxed);
        let until = if last == 0 { 0 } else { Self::deadline(last, self.micros()) };
        self.until.store(until, Ordering::Relaxed);
    }

    fn deadline(last: u64, now: u64) -> u64 {
        if now.saturating_sub(last) >= Self::QUIET_US { now + Self::WINDOW_US } else { 0 }
    }
}

struct Pending {
    buf: Vec<u8>,
    /// File offset of `buf[0]`: the bytes handed to writes so far.
    offset: u64,
    /// A flushed buffer kept for the next flush. Appends then fill memory
    /// that is already resident: in a fresh buffer each new page faults,
    /// and under a memory limit one fault can wait milliseconds in reclaim
    /// while the writer lock is held.
    spare: Vec<u8>,
}

/// The memory a segment's records pass through on their way to its file,
/// handed from each segment to the next. A new segment then appends, and
/// composes its writes, in memory that is resident, and a memtable rotation
/// asks the allocator for none: an allocation can wait milliseconds while
/// the allocator returns other threads' freed memory to the system.
#[derive(Default)]
pub struct Buffers {
    pending: Vec<u8>,
    spare: Vec<u8>,
    tail: Vec<u8>,
    blocks: Vec<Block>,
}

/// One aligned block of a direct write.
#[derive(Clone, Copy)]
#[repr(C, align(4096))]
struct Block([u8; DIRECT_ALIGN]);

/// What a direct write needs from the one before it: the segment's last,
/// partly written block, which the next write rewrites, and an aligned
/// buffer to compose writes in.
struct Staging {
    /// File offset of the first block not yet completely written.
    base: u64,
    /// File length, including any zero fill and a recycled segment's old tail.
    allocated: u64,
    /// The bytes written so far of the block at `base`.
    tail: Vec<u8>,
    blocks: Vec<Block>,
    /// After a failed write, the file no longer matches `tail`, so every
    /// later write fails too.
    failed: bool,
}

impl Staging {
    const SYNC_GROWTH: usize = 128 << 10;

    /// Writes `data`, which continues the tail, as whole blocks from `base`,
    /// zero-filling the last, and keeps the new partial block as the tail.
    /// With `durable`, the write is durable when this returns.
    fn write(&mut self, file: &dyn File, data: &[u8], durable: bool) -> Result<()> {
        if self.failed {
            return Err(std::io::Error::other("an earlier log write failed").into());
        }
        let len = self.tail.len() + data.len();
        // Extending a log can cost an extra journal flush. Once the first
        // write has established the file, grow it in 128 KiB steps on small
        // durable writes. The padding is part of the very same write and
        // never counts toward the log offset or the next partial block.
        let mut nblocks = len.div_ceil(DIRECT_ALIGN);
        if durable && len <= Self::SYNC_GROWTH / 2 && self.allocated != 0 && self.base + len as u64 > self.allocated {
            nblocks = Self::SYNC_GROWTH / DIRECT_ALIGN;
        }
        if self.blocks.len() < nblocks {
            self.blocks.resize(nblocks, Block([0; DIRECT_ALIGN]));
        }
        // SAFETY: a `Block` is a byte array without padding, so `nblocks`
        // blocks are that many times `DIRECT_ALIGN` initialized bytes.
        let bytes = unsafe { std::slice::from_raw_parts_mut(self.blocks.as_mut_ptr().cast::<u8>(), nblocks * DIRECT_ALIGN) };
        bytes[..self.tail.len()].copy_from_slice(&self.tail);
        bytes[self.tail.len()..len].copy_from_slice(data);
        bytes[len..].fill(0);
        let written = if durable { file.write_all_at_durable(bytes, self.base) } else { file.write_all_at(bytes, self.base) };
        if let Err(e) = written {
            self.failed = true;
            return Err(e.into());
        }
        self.allocated = self.allocated.max(self.base + bytes.len() as u64);
        let full = len / DIRECT_ALIGN * DIRECT_ALIGN;
        self.tail.clear();
        self.tail.extend_from_slice(&bytes[full..len]);
        self.base += full as u64;
        Ok(())
    }
}

impl Log {
    /// Total bytes appended, written or not.
    pub fn len(&self) -> u64 {
        let p = self.pending.lock();
        p.offset + p.buf.len() as u64
    }

    /// Runs what the segment's first write waits for, if it has yet to run:
    /// the sync of the segment before this one, and of this one's directory
    /// entry. Every write to the file comes after it, so the file holds a
    /// record only once the segment before it is durable, and recovery
    /// replays a prefix of history.
    ///
    /// Appends go to memory and wait for nothing, so the memtable rotation
    /// that starts a segment syncs nothing under the writer lock: the first
    /// writer to flush or sync the new segment does, outside that lock.
    /// Callers take turns, and after a failure the segment takes no write.
    pub fn settle(&self) -> Result<()> {
        if self.settled.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut unsettled = self.unsettled.lock();
        if let Some(settle) = unsettled.take()
            && let Err(e) = settle()
        {
            self.failed.store(true, Ordering::Release);
            self.io.lock().failed = true;
            return Err(e);
        }
        if self.failed.load(Ordering::Acquire) {
            return Err(std::io::Error::other("the log segment before this one failed to sync").into());
        }
        self.settled.store(true, Ordering::Release);
        Ok(())
    }

    /// Writes the buffered records to the file.
    pub fn flush(self: &Arc<Self>) -> Result<()> {
        self.settle()?;
        self.start_flush().write()
    }

    /// Takes the segment's buffers for a later segment. Call once every
    /// record is durable: the segment takes no more.
    pub fn take_buffers(&self) -> Buffers {
        let mut p = self.pending.lock();
        let mut io = self.io.lock();
        debug_assert!(p.buf.is_empty(), "records await a write");
        io.tail.clear();
        Buffers {
            pending: std::mem::take(&mut p.buf),
            spare: std::mem::take(&mut p.spare),
            tail: std::mem::take(&mut io.tail),
            blocks: std::mem::take(&mut io.blocks),
        }
    }

    /// Takes the buffered records for the caller to write after releasing
    /// its locks, once the segment is settled (see [`Log::settle`]). Call
    /// [`Flush::write`] promptly: later writes of this segment wait for it.
    pub fn start_flush(self: &Arc<Self>) -> Flush {
        let mut p = self.pending.lock();
        let io = self.io.lock_arc();
        let offset = p.offset;
        // The records go to the write in their buffer, and the buffer the
        // last write returned takes its place, so a flush allocates only
        // until the segment has two.
        let buf = if p.buf.is_empty() {
            Vec::new()
        } else {
            let next = match std::mem::take(&mut p.spare) {
                spare if spare.capacity() > 0 => spare,
                _ => Vec::with_capacity(1 << 20),
            };
            std::mem::replace(&mut p.buf, next)
        };
        p.offset += buf.len() as u64;
        Flush { buf, offset, log: self.clone(), io }
    }

    // The log and its pending mutex can have the same address. A
    // mutex unlock could then hand the lock to a sync waiter, which
    // would never release it. Reserve the flag's address for syncs.
    fn sync_key(&self) -> usize {
        std::ptr::from_ref(&self.syncing) as usize
    }

    /// Returns once the first `end` bytes of the segment are durable, leading
    /// a write and fsync if none is running that covers them.
    pub fn sync_to(self: &Arc<Self>, end: u64) -> Result<()> {
        // A segment is durable only with the segments before it, whatever
        // it holds itself: a sync of one that has taken no record yet still
        // makes the one before it durable.
        self.settle()?;
        let key = self.sync_key();
        loop {
            if self.failed.load(Ordering::Acquire) {
                return Err(std::io::Error::other("an earlier log write or fsync failed").into());
            }
            if self.synced.load(Ordering::Acquire) >= end {
                return Ok(());
            }
            if self.syncing.compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed).is_ok() {
                // A leader that finished meanwhile may have covered `end`.
                let mut err = None;
                if self.synced.load(Ordering::Acquire) < end {
                    self.group.begin();
                    match self.write_and_sync() {
                        // Everything appended before the call is written by
                        // now, unless an earlier write failed.
                        Ok(target) if target >= end => {
                            self.group.finish();
                            self.synced.fetch_max(target, Ordering::Release);
                        }
                        Ok(_) => {
                            self.failed.store(true, Ordering::Release);
                            err = Some(std::io::Error::other("an earlier log write failed").into());
                        }
                        Err(e) => {
                            self.failed.store(true, Ordering::Release);
                            err = Some(e);
                        }
                    }
                }
                self.syncing.store(false, Ordering::Release);
                // SAFETY: no callback panics or calls into parking_lot.
                unsafe { parking_lot_core::unpark_all(key, parking_lot_core::DEFAULT_UNPARK_TOKEN) };
                if let Some(e) = err {
                    return Err(e);
                }
                continue;
            }
            self.group.join();
            // Sleep until the running fsync ends. The check runs under the
            // parking lot's own lock, after which the leader's `unpark_all`
            // cannot be missed.
            let still_syncing = || self.syncing.load(Ordering::Acquire) && self.synced.load(Ordering::Acquire) < end;
            // SAFETY: no callback panics or calls into parking_lot.
            unsafe {
                parking_lot_core::park(key, still_syncing, || {}, |_, _| {}, parking_lot_core::DEFAULT_PARK_TOKEN, None);
            }
        }
    }

    /// Writes every buffered record and makes everything written durable.
    /// Returns the bytes now durable.
    ///
    /// When every earlier write is already durable, one durable write
    /// (RWF_DSYNC) of the rest does it, without an fsync: on Linux that
    /// saves a system call and, on RAID, a flush sent to every member drive.
    /// Otherwise a plain write and an fsync cover the earlier writes too.
    fn write_and_sync(self: &Arc<Self>) -> Result<u64> {
        let mut flush = self.start_flush();
        // The flush holds every record this sync can cover, and a writer
        // finishes whatever its record points to before appending it. So
        // syncing those things now, with the records taken and before any
        // is written, makes them durable ahead of every record this sync
        // makes durable.
        if let Some(pre_sync) = &self.pre_sync
            && let Err(e) = pre_sync()
        {
            // The records in the flush never reach the file, so no later
            // write may follow them.
            flush.io.failed = true;
            return Err(e);
        }
        // The flush holds the I/O lock, so no write is in flight and
        // `completed` counts every write so far.
        let completed = self.completed.load(Ordering::Acquire);
        if !flush.buf.is_empty() && self.synced.load(Ordering::Acquire) == completed {
            return flush.write_durable();
        }
        // `write_as` captures `completed` while still holding `io`, so
        // `target` never advances past records appended after `pre_sync` ran.
        let target = flush.write_as(false)?;
        self.file.sync_data()?;
        Ok(target)
    }

    /// Records a completed write at `offset`. Writes complete in offset
    /// order, so after a failed one, later ones leave `completed` below them.
    fn complete(&self, offset: u64, len: usize) {
        let _ = self.completed.compare_exchange(offset, offset + len as u64, Ordering::Release, Ordering::Relaxed);
    }
}

/// Buffered records taken from a [`Log`] to write without holding the locks
/// that guard appends. It holds the segment's I/O lock, so writes that come
/// after it wait for it.
pub struct Flush {
    buf: Vec<u8>,
    offset: u64,
    log: Arc<Log>,
    io: ArcMutexGuard<parking_lot::RawMutex, Staging>,
}

impl Flush {
    pub fn write(self) -> Result<()> {
        self.write_as(false).map(|_| ())
    }

    /// Writes the records durably; see [`File::write_all_at_durable`].
    fn write_durable(self) -> Result<u64> {
        self.write_as(true)
    }

    fn write_as(self, durable: bool) -> Result<u64> {
        let Flush { mut buf, offset, log, mut io } = self;
        if io.failed {
            return Err(std::io::Error::other("an earlier log write failed").into());
        }
        if !buf.is_empty() {
            // A failed write leaves `base` short of later offsets, and
            // `Staging::write` returns that failure.
            debug_assert!(io.base + io.tail.len() as u64 == offset);
            io.write(&*log.file, &buf, durable)?;
            log.complete(offset, buf.len());
        }
        // Capture `completed` before dropping `io` so later flushes cannot
        // extend the synced range past what this flush's `pre_sync` covered.
        let completed = log.completed.load(Ordering::Acquire);
        // Appends take `pending` before `io`, so `io` goes first.
        drop(io);
        if buf.capacity() > 0 {
            buf.clear();
            let mut p = log.pending.lock();
            if p.spare.capacity() < buf.capacity() {
                p.spare = buf;
            }
        }
        Ok(completed)
    }
}

impl WalWriter {
    /// Creates segment `id`, over the kept segment `reuse` if given, and
    /// makes its directory entry durable. Its records pass through
    /// `buffers`: the last segment's, or `Buffers::default()` for new ones.
    #[cfg(test)]
    pub fn create(storage: &dyn Storage, id: u64, reuse: Option<String>, buffers: Buffers) -> Result<Self> {
        Self::create_after(storage, id, reuse, buffers, None)
    }

    /// [`WalWriter::create`], for a segment whose syncs each run `pre_sync`
    /// first.
    pub fn create_after(
        storage: &dyn Storage,
        id: u64,
        reuse: Option<String>,
        buffers: Buffers,
        pre_sync: Option<PreSync>,
    ) -> Result<Self> {
        let writer = Self::open(storage, id, reuse, buffers, pre_sync, None)?;
        storage.sync_dir()?;
        writer.log.settled.store(true, Ordering::Release);
        Ok(writer)
    }

    /// Creates segment `id` as [`WalWriter::create_after`] does, but leaves
    /// its directory entry to `settle`, which the segment's first write to
    /// its file runs and waits for; see [`Log::settle`]. `settle` must make
    /// the directory entry durable, and the segment before this one.
    pub fn create_deferred(
        storage: &dyn Storage,
        id: u64,
        reuse: Option<String>,
        buffers: Buffers,
        pre_sync: Option<PreSync>,
        settle: Settle,
    ) -> Result<Self> {
        Self::open(storage, id, reuse, buffers, pre_sync, Some(settle))
    }

    fn open(
        storage: &dyn Storage,
        id: u64,
        reuse: Option<String>,
        buffers: Buffers,
        pre_sync: Option<PreSync>,
        settle: Option<Settle>,
    ) -> Result<Self> {
        let (file, allocated) = match reuse {
            Some(old) => {
                storage.rename(&old, &segment_name(id))?;
                let file = storage.open_direct(&segment_name(id), false)?;
                let len = file.len()?;
                (file, len)
            }
            None => (storage.open_direct(&segment_name(id), true)?, 0),
        };
        let Buffers { mut pending, spare, mut tail, blocks } = buffers;
        pending.reserve(1 << 20);
        tail.reserve(DIRECT_ALIGN);
        let log = Arc::new(Log {
            file,
            pending: Mutex::new(Pending { buf: pending, offset: 0, spare }),
            io: Arc::new(Mutex::new(Staging { base: 0, allocated, tail, blocks, failed: false })),
            completed: AtomicU64::new(0),
            synced: AtomicU64::new(0),
            syncing: AtomicBool::new(false),
            group: SyncGroup::new(),
            failed: AtomicBool::new(false),
            pre_sync,
            unsettled: Mutex::new(settle),
            settled: AtomicBool::new(false),
        });
        Ok(Self { log })
    }

    /// Takes the segment's buffers for a later segment; see
    /// [`Log::take_buffers`].
    #[cfg(test)]
    pub fn take_buffers(&mut self) -> Buffers {
        self.log.take_buffers()
    }

    #[cfg(test)]
    pub fn append(&mut self, first_seq: u64, ops: &[WriteOp]) {
        encode(&mut self.log.pending.lock().buf, first_seq, ops);
    }

    /// Appends a record encoded ahead of time and returns its end offset.
    pub fn append_body(&mut self, body: &Body, first_seq: u64) -> u64 {
        let mut p = self.log.pending.lock();
        body.append_to(&mut p.buf, first_seq);
        p.offset + p.buf.len() as u64
    }

    /// Total bytes appended, written or not.
    pub fn len(&self) -> u64 {
        self.log.len()
    }

    /// The segment's log, for syncing without the caller's lock.
    pub fn log(&self) -> Arc<Log> {
        self.log.clone()
    }

    #[cfg(test)]
    pub fn flush(&mut self) -> Result<()> {
        self.log.flush()
    }

    /// Makes every appended record durable.
    pub fn sync(&mut self) -> Result<()> {
        self.log.sync_to(self.log.len())
    }
}

/// How replay of a segment ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    /// Every record was valid, to the end of the file.
    Clean,
    /// A truncated, corrupt or zeroed record: the zero fill after the last
    /// record written, or the torn tail of an unsynced write.
    Torn,
    /// A valid record that skips sequence numbers: a record before it was
    /// lost, so it and everything after it come from after a crash point,
    /// which recovery must discard.
    Gap,
}

/// The result of replaying one segment.
pub struct Replay {
    /// Sequence number of the last applied op, or `after_seq` if none.
    pub last_seq: u64,
    pub end: End,
}

/// Replays segment `id`, calling `apply` for every op with a sequence number
/// above `after_seq`. Records must continue the sequence chain from
/// `after_seq`; replay stops at the first record that does not.
///
/// A segment can end torn, or at a gap, and still be followed by valid
/// segments: recovery leaves such a segment in place and logs new writes to
/// the next one, whose sequence numbers continue from the last valid record.
#[cfg(test)]
pub fn replay(storage: &dyn Storage, id: u64, after_seq: u64, mut apply: impl FnMut(u64, WriteOp)) -> Result<Replay> {
    replay_blobs(storage, id, after_seq, |_| Ok(None), |seq, op, _| apply(seq, op))
}

/// [`replay`] for a log whose puts may point to blobs. `read` returns the
/// value of a blob, or `None` if the blob is not whole. `apply` gets each
/// such put with its value and its pointer. A record that points to a blob
/// that is not whole ends replay as a torn record does: the record was not
/// synced, since a sync makes blobs durable first. It ends replay the same
/// way every time, as a torn record does, since no later blob takes its
/// blob's id.
pub fn replay_blobs(
    storage: &dyn Storage,
    id: u64,
    after_seq: u64,
    mut read: impl FnMut(&BlobPtr) -> Result<Option<Bytes>>,
    mut apply: impl FnMut(u64, WriteOp, Option<BlobPtr>),
) -> Result<Replay> {
    let file = storage.open(&segment_name(id), false)?;
    let len = file.len()? as usize;
    let mut data = vec![0u8; len];
    file.read_exact_at(&mut data, 0)?;
    let data = Bytes::from(data);

    let mut pos = 0usize;
    let mut last_seq = after_seq;
    while pos < data.len() {
        let Some((first_seq, ops, next)) = decode_record(&data, pos) else {
            return Ok(Replay { last_seq, end: End::Torn });
        };
        let count = ops.len() as u64;
        if first_seq + count <= last_seq + 1 {
            // A record the checkpoint already covers.
            pos = next;
            continue;
        }
        if first_seq != last_seq + 1 {
            return Ok(Replay { last_seq, end: End::Gap });
        }
        // A batch applies whole, so every blob is read before any op applies.
        let mut resolved = Vec::with_capacity(ops.len());
        for op in ops {
            resolved.push(match op {
                LogOp::Op(op) => (op, None),
                LogOp::PutBlob { key, ptr } => match read(&ptr)? {
                    Some(value) => (WriteOp::Put { key, value }, Some(ptr)),
                    None => return Ok(Replay { last_seq, end: End::Torn }),
                },
            });
        }
        for (i, (op, ptr)) in resolved.into_iter().enumerate() {
            apply(first_seq + i as u64, op, ptr);
        }
        last_seq = first_seq + count - 1;
        pos = next;
    }
    Ok(Replay { last_seq, end: End::Clean })
}

/// An op as its record holds it.
enum LogOp {
    Op(WriteOp),
    /// A put whose value is in a blob.
    PutBlob {
        key: Bytes,
        ptr: BlobPtr,
    },
}

fn decode_record(data: &Bytes, pos: usize) -> Option<(u64, Vec<LogOp>, usize)> {
    let header = data.get(pos..pos + HEADER_LEN)?;
    let crc = u32::from_le_bytes(header[0..4].try_into().unwrap());
    let len = u32::from_le_bytes(header[4..8].try_into().unwrap()) as usize;
    let body_start = pos + HEADER_LEN;
    let body = data.get(body_start..body_start + len)?;
    let expected = crc32c::crc32c_append(crc32c::crc32c(&header[4..8]), body);
    if crc != expected || len < 12 {
        return None;
    }
    let count = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
    let first_seq = u64::from_le_bytes(body[len - 8..].try_into().unwrap());
    let mut ops = Vec::with_capacity(count.min(1 << 16));
    let mut p = body_start + 4;
    let end = body_start + len - 8;
    let take = |p: &mut usize, n: usize| -> Option<Bytes> {
        if *p + n > end {
            return None;
        }
        let out = data.slice(*p..*p + n);
        *p += n;
        Some(out)
    };
    let take_u32 = |p: &mut usize| -> Option<usize> {
        let b = take(p, 4)?;
        Some(u32::from_le_bytes(b[..].try_into().unwrap()) as usize)
    };
    for _ in 0..count {
        let kind = take(&mut p, 1)?[0];
        let klen = take_u32(&mut p)?;
        let key = take(&mut p, klen)?;
        ops.push(match kind {
            KIND_PUT => {
                let vlen = take_u32(&mut p)?;
                LogOp::Op(WriteOp::Put { key, value: take(&mut p, vlen)? })
            }
            KIND_PUT_BLOB => LogOp::PutBlob { key, ptr: BlobPtr::decode(&take(&mut p, BlobPtr::ENCODED_LEN)?).ok()? },
            KIND_DELETE => LogOp::Op(WriteOp::Delete { key }),
            KIND_DELETE_RANGE => {
                let end = match take(&mut p, 1)?[0] {
                    0 => None,
                    1 => {
                        let len = take_u32(&mut p)?;
                        Some(take(&mut p, len)?)
                    }
                    _ => return None,
                };
                LogOp::Op(WriteOp::DeleteRange { start: key, end })
            }
            _ => return None,
        });
    }
    if p != end || first_seq == 0 {
        return None;
    }
    Some((first_seq, ops, end + 8))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::{FaultConfig, SimStorage};

    #[test]
    fn sync_waiters_cannot_receive_a_mutex_handoff() {
        let disk = SimStorage::new(3, FaultConfig::default());
        let log = WalWriter::create(&disk, 1, None, Buffers::default()).unwrap().log();
        assert_ne!(log.sync_key(), std::ptr::from_ref(&log.pending) as usize);
        assert_ne!(log.sync_key(), std::ptr::from_ref(&log.unsettled) as usize);
    }

    #[test]
    fn only_a_slow_sync_with_early_waiters_opens_a_window() {
        let group = SyncGroup::new();
        assert_eq!(SyncGroup::deadline(100, 125), 0);
        assert_eq!(SyncGroup::deadline(1_980, 2_000), 0);
        let until = SyncGroup::deadline(100, 2_000);
        assert_eq!(until, 2_000 + SyncGroup::WINDOW_US);
        // A solo sync closes the previous window.
        group.until.store(until, Ordering::Relaxed);
        group.finish();
        assert_eq!(group.until.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn durable_growth_preserves_record_offsets_and_replay() {
        let disk = SimStorage::new(7, FaultConfig { crash_keep_sector: 0.0, ..Default::default() });
        let mut w = WalWriter::create(&disk, 1, None, Buffers::default()).unwrap();
        let file = disk.open(&segment_name(1), false).unwrap();
        let mut end = 0;
        // Cross the first block and the end of the zero fill, leaving
        // a partial block that the following write must continue.
        for seq in 1..=40 {
            let ops = [WriteOp::put("k", vec![seq as u8; 3_900])];
            end += encoded_len(&ops) as u64;
            w.append(seq, &ops);
            w.sync().unwrap();
            assert_eq!(w.len(), end);
            assert_eq!(w.log.synced.load(Ordering::Acquire), end);
            match seq {
                1 => assert_eq!(file.len().unwrap(), DIRECT_ALIGN as u64),
                2 | 3 => assert_eq!(file.len().unwrap(), Staging::SYNC_GROWTH as u64),
                _ => {}
            }
        }
        w.append(41, &[WriteOp::put("k", "unsynced")]);
        w.flush().unwrap();
        disk.crash();
        let mut seen = 0;
        let result = replay(&disk, 1, 0, |seq, op| {
            seen += 1;
            assert_eq!(seq, seen);
            assert_eq!(op, WriteOp::put("k", vec![seq as u8; 3_900]));
        })
        .unwrap();
        assert_eq!((seen, result.last_seq, result.end), (40, 40, End::Torn));
    }

    #[test]
    fn flushes_reuse_their_buffers() {
        let disk = SimStorage::new(4, FaultConfig::default());
        let mut w = WalWriter::create(&disk, 1, None, Buffers::default()).unwrap();
        let big = [WriteOp::put("k", "v".repeat(100 << 10))];
        let first = w.log.pending.lock().buf.as_ptr();
        w.append(1, &big);
        w.flush().unwrap();
        w.append(2, &big);
        w.flush().unwrap();
        // Each flush returns its buffer, so appends alternate between two
        // buffers and are back on the first.
        assert_eq!(w.log.pending.lock().buf.as_ptr(), first);
        w.append(3, &big);
        w.sync().unwrap();
        // The next segment takes both buffers with it.
        let second = w.log.pending.lock().buf.as_ptr();
        let mut next = WalWriter::create(&disk, 2, None, w.take_buffers()).unwrap();
        assert_eq!(next.log.pending.lock().buf.as_ptr(), second);
        next.append(4, &[WriteOp::put("k", "v")]);
        next.sync().unwrap();
        assert_eq!(next.log.pending.lock().buf.as_ptr(), first);
        let mut seen = Vec::new();
        replay(&disk, 2, 3, |seq, _| seen.push(seq)).unwrap();
        assert_eq!(seen, [4]);
        let mut seen = Vec::new();
        replay(&disk, 1, 0, |seq, _| seen.push(seq)).unwrap();
        assert_eq!(seen, [1, 2, 3]);
    }

    #[test]
    fn append_reports_the_record_end_across_flushes() {
        let disk = SimStorage::new(5, FaultConfig::default());
        let mut w = WalWriter::create(&disk, 1, None, Buffers::default()).unwrap();
        let mut body = Body::default();
        let mut end = 0;
        for seq in 1..=4 {
            let ops = [WriteOp::put("k", vec![1; seq as usize * 1000])];
            body.encode(&ops, &[]);
            end += encoded_len(&ops) as u64;
            assert_eq!(w.append_body(&body, seq), end);
            if seq == 2 {
                w.flush().unwrap();
            }
        }
        assert_eq!(w.len(), end);
    }

    #[test]
    fn roundtrip_and_torn_tail() {
        let disk = SimStorage::new(3, FaultConfig::default());
        let mut w = WalWriter::create(&disk, 1, None, Buffers::default()).unwrap();
        w.append(1, &[WriteOp::put("a", "1"), WriteOp::delete("b")]);
        w.append(3, &[WriteOp::put("c", "3")]);
        w.sync().unwrap();
        w.append(4, &[WriteOp::put("d", "4")]);
        w.flush().unwrap();
        let mut seen = Vec::new();
        let r = replay(&disk, 1, 0, |seq, op| seen.push((seq, op))).unwrap();
        assert_eq!(r.last_seq, 4);
        assert_eq!(seen.len(), 4);
        assert_eq!(seen[1], (2, WriteOp::delete("b")));

        disk.crash();
        let mut seen = Vec::new();
        let r = replay(&disk, 1, 0, |seq, op| seen.push((seq, op))).unwrap();
        assert!(r.last_seq == 3 || r.last_seq == 4);
        let r = replay(&disk, 1, 2, |_, _| {}).unwrap();
        assert!(r.last_seq >= 3);
        let r = replay(&disk, 1, 7, |_, _| {}).unwrap();
        assert_eq!((r.last_seq, r.end), (7, End::Torn), "covered records are skipped up to the zero fill");

        let mut w = WalWriter::create(&disk, 2, None, Buffers::default()).unwrap();
        w.append(10, &[WriteOp::put("e", "5")]);
        w.sync().unwrap();
        let r = replay(&disk, 2, 5, |_, _| {}).unwrap();
        assert_eq!((r.last_seq, r.end), (5, End::Gap));
    }

    #[test]
    fn range_deletes_roundtrip() {
        let disk = SimStorage::new(7, FaultConfig::default());
        let mut w = WalWriter::create(&disk, 1, None, Buffers::default()).unwrap();
        let ops = [
            WriteOp::put("a", "1"),
            WriteOp::delete_range("b", "d"),
            WriteOp::delete_from("x"),
            WriteOp::delete_prefix(&b"\xff\xff"[..]),
            WriteOp::delete_range("", ""),
            WriteOp::delete("c"),
        ];
        w.append(1, &ops);
        assert_eq!(w.len() as usize, encoded_len(&ops));
        w.sync().unwrap();
        let mut seen = Vec::new();
        let r = replay(&disk, 1, 0, |seq, op| seen.push((seq, op))).unwrap();
        assert_eq!(r.last_seq, 6);
        assert_eq!(seen.into_iter().map(|(_, op)| op).collect::<Vec<_>>(), ops);
    }

    #[test]
    fn reused_segment_skips_old_records() {
        let disk = SimStorage::new(2, FaultConfig::default());
        let recycler = Recycler::open(&disk, 1).unwrap();
        let mut w = WalWriter::create(&disk, 1, recycler.take(), Buffers::default()).unwrap();
        for seq in 1..=20 {
            w.append(seq, &[WriteOp::put(format!("key{seq}"), "old value")]);
        }
        w.sync().unwrap();
        // Segment 1's checkpoint covers sequence numbers up to 20.
        recycler.retire(&disk, 1).unwrap();
        assert!(!disk.list().unwrap().contains(&segment_name(1)));

        let mut w = WalWriter::create(&disk, 2, recycler.take(), Buffers::default()).unwrap();
        w.append(21, &[WriteOp::put("a", "1")]);
        w.append(22, &[WriteOp::put("b", "2")]);
        w.sync().unwrap();
        let mut seen = Vec::new();
        let r = replay(&disk, 2, 20, |seq, op| seen.push((seq, op))).unwrap();
        assert_eq!(r.last_seq, 22);
        assert_eq!(seen, vec![(21, WriteOp::put("a", "1")), (22, WriteOp::put("b", "2"))]);

        // A segment from before the store opened is deleted, not kept.
        let recycler = Recycler::open(&disk, 3).unwrap();
        recycler.retire(&disk, 2).unwrap();
        assert!(recycler.take().is_none());
        assert!(!disk.list().unwrap().contains(&segment_name(2)));
    }

    /// A prepared segment is zeros for its whole length, joins the pool, and
    /// takes a log's records like any kept segment.
    #[test]
    fn prepared_segment_takes_records() {
        let disk = SimStorage::new(4, FaultConfig::default());
        let recycler = Recycler::open(&disk, 1).unwrap();
        let len = recycler.segment_len(3 * PREPARE_STEP / 2 + 5);
        assert_eq!(len % DIRECT_ALIGN as u64, 0);
        let mut steps = Vec::new();
        assert!(recycler.prepare(&disk, len, |written| {
            steps.push(written);
            true
        }));
        assert_eq!(steps, [PREPARE_STEP, len]);
        let name = recycler.take().expect("a prepared segment");
        let file = disk.open(&name, false).unwrap();
        assert_eq!(file.len().unwrap(), len);
        let mut data = vec![1u8; len as usize];
        file.read_exact_at(&mut data, 0).unwrap();
        assert!(data.iter().all(|&b| b == 0));

        let mut w = WalWriter::create(&disk, 1, Some(name), Buffers::default()).unwrap();
        for seq in 1..=300 {
            w.append(seq, &[WriteOp::put(format!("key{seq}"), vec![b'v'; 100])]);
            w.sync().unwrap();
        }
        assert_eq!(disk.open(&segment_name(1), false).unwrap().len().unwrap(), len, "writes stay within the prepared length");
        let mut seen = 0;
        let r = replay(&disk, 1, 0, |seq, _| {
            seen += 1;
            assert_eq!(seq, seen);
        })
        .unwrap();
        assert_eq!((r.last_seq, seen, r.end), (300, 300, End::Torn));
        // A longer segment kept raises the length of those prepared later.
        assert_eq!(recycler.segment_len(DIRECT_ALIGN as u64), len);
    }

    /// An abandoned preparation leaves nothing behind, and one cut short by
    /// a crash is removed when the store next opens.
    #[test]
    fn half_prepared_segments_are_removed() {
        let disk = SimStorage::new(5, FaultConfig::default());
        let recycler = Recycler::open(&disk, 1).unwrap();
        assert!(!recycler.prepare(&disk, 4 * PREPARE_STEP, |written| written < 2 * PREPARE_STEP));
        assert!(recycler.take().is_none());
        assert!(disk.list().unwrap().is_empty());

        disk.open(&preparing_name(7), true).unwrap().write_all_at(&[0; DIRECT_ALIGN], 0).unwrap();
        disk.sync_dir().unwrap();
        let recycler = Recycler::open(&disk, 1).unwrap();
        assert!(recycler.take().is_none());
        assert!(disk.list().unwrap().is_empty());
    }

    /// The pool holds what checkpoints retire first: a segment prepared
    /// once it is full is dropped.
    #[test]
    fn a_full_pool_drops_a_prepared_segment() {
        let disk = SimStorage::new(6, FaultConfig::default());
        let recycler = Recycler::open(&disk, 1).unwrap();
        for id in 1..=MAX_RECYCLED as u64 {
            let mut w = WalWriter::create(&disk, id, None, Buffers::default()).unwrap();
            w.append(id, &[WriteOp::put("k", "v")]);
            w.sync().unwrap();
            recycler.retire(&disk, id).unwrap();
        }
        assert!(recycler.prepare(&disk, PREPARE_STEP, |_| true));
        assert_eq!(disk.list().unwrap().len(), MAX_RECYCLED);
    }

    /// A sync must not mark records durable when they were appended and
    /// flushed after `pre_sync` ran, otherwise their blobs are never synced
    /// before a later `sync_to` returns.
    #[test]
    fn write_and_sync_does_not_cover_post_presync_flush() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::mpsc;

        let disk = SimStorage::new(9, FaultConfig::default());
        let pre_sync_calls = Arc::new(AtomicUsize::new(0));
        let (tx_in_presync, rx_in_presync) = mpsc::channel();
        let (tx_queued_flush, rx_queued_flush) = mpsc::channel();
        let rx_queued_flush = Arc::new(Mutex::new(rx_queued_flush));

        let pre_sync: PreSync = {
            let calls = pre_sync_calls.clone();
            let tx = tx_in_presync.clone();
            let rx = rx_queued_flush.clone();
            Arc::new(move || {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    tx.send(()).unwrap();
                    rx.lock().recv().unwrap();
                }
                Ok(())
            })
        };

        let mut w = WalWriter::create_after(&disk, 1, None, Buffers::default(), Some(pre_sync)).unwrap();
        // Flush record 1 non-durably so `synced < completed` forces
        // `write_and_sync` onto the plain-write + `sync_data` path.
        w.append(1, &[WriteOp::put("k1", "v1")]);
        w.flush().unwrap();

        w.append(2, &[WriteOp::put("k2", "v2")]);
        let end2 = w.len();
        let log = w.log();

        let flusher = {
            let log = log.clone();
            std::thread::spawn(move || {
                rx_in_presync.recv().unwrap();
                let end3 = {
                    let mut p = log.pending.lock();
                    encode(&mut p.buf, 3, &[WriteOp::put("k3", "v3")]);
                    p.offset + p.buf.len() as u64
                };
                // Enter `start_flush`, holding `pending` and blocking on `io`
                // until `sync_to` finishes writing record 2.
                let flush_log = log.clone();
                let handle = std::thread::spawn(move || flush_log.flush().unwrap());
                while !log.pending.is_locked() {
                    std::thread::yield_now();
                }
                tx_queued_flush.send(()).unwrap();
                handle.join().unwrap();
                end3
            })
        };

        log.sync_to(end2).unwrap();
        let end3 = flusher.join().unwrap();
        assert_eq!(log.synced.load(Ordering::Acquire), end2, "synced must stop at pre_sync boundary");
        assert_eq!(pre_sync_calls.load(Ordering::SeqCst), 1);

        // Syncing record 3 must run `pre_sync` again for record 3's blobs.
        log.sync_to(end3).unwrap();
        assert_eq!(log.synced.load(Ordering::Acquire), end3);
        assert_eq!(pre_sync_calls.load(Ordering::SeqCst), 2);
    }

    /// The syncing leader returns its underlying error instead of wrapping it
    /// as a generic "earlier log write or fsync failed".
    #[test]
    fn sync_to_returns_leader_error() {
        let disk = SimStorage::new(10, FaultConfig::default());
        let pre_sync: PreSync = Arc::new(|| Err(std::io::Error::new(std::io::ErrorKind::StorageFull, "disk full").into()));
        let mut w = WalWriter::create_after(&disk, 1, None, Buffers::default(), Some(pre_sync)).unwrap();
        w.append(1, &[WriteOp::put("k", "v")]);
        let err = w.sync().unwrap_err();
        match err {
            crate::Error::Io(e) => assert_eq!(e.kind(), std::io::ErrorKind::StorageFull),
            other => panic!("expected StorageFull Io error, got {other:?}"),
        }
    }
}
