//! Forward and reverse range scans, iterators, and blob read-ahead.

use super::{Mem, Snapshot};
use crate::blob::BlobPtr;
use crate::error::Result;
use crate::rangedel::Overlay;
use crate::tree::io::PageIo;
use crate::tree::{self, Found, TreeScan};
use crate::types::{Value, cmp_keys};
use bytes::Bytes;
use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::Ordering::*;

/// Up to `limit` entries from `it`.
///
/// Small entries are copied into one buffer per call. Sharing them would
/// make every result touch the reference count of a cached block, and
/// threads scanning the same hot blocks contend on those counts.
///
/// Values that live in blobs are read once the scan has found its entries,
/// each read started a few blobs ahead of the one being returned, so their
/// device reads overlap.
pub(super) fn collect_scan(mut it: Forward, limit: usize) -> Result<Vec<(Bytes, Bytes)>> {
    it.tree.expect(limit);
    enum Part {
        Copied(usize, usize, usize),
        Shared(Bytes, Bytes),
        Blob(Bytes, BlobPtr),
    }
    const COPY_LIMIT: usize = 512;
    let mut buf = Vec::with_capacity(4096);
    let mut parts = Vec::with_capacity(limit.min(1024));
    while parts.len() < limit {
        let part = it.step(|e| {
            let (k, v) = (e.key(), e.value());
            if e.is_blob() || k.len() + v.len() > COPY_LIMIT {
                return e.to_found().map(|(k, found)| match found {
                    Found::Blob(ptr) => Part::Blob(k, ptr),
                    Found::Value(v) => Part::Shared(k, v),
                    Found::Delete => unreachable!("a scan steps over tombstones"),
                });
            }
            let at = buf.len();
            buf.extend_from_slice(k);
            buf.extend_from_slice(v);
            Ok(Part::Copied(at, k.len(), v.len()))
        })?;
        match part {
            Some(p) => parts.push(p?),
            None => break,
        }
    }
    let io = &it.snap.inner.io;
    let blobs: Vec<BlobPtr> = parts.iter().filter_map(|p| if let Part::Blob(_, ptr) = p { Some(*ptr) } else { None }).collect();
    let mut ahead = BlobReadAhead::new(io, &blobs);
    let buf = Bytes::from(buf);
    parts
        .into_iter()
        .map(|p| match p {
            Part::Copied(at, kl, vl) => Ok((buf.slice(at..at + kl), buf.slice(at + kl..at + kl + vl))),
            Part::Shared(k, v) => Ok((k, v)),
            Part::Blob(k, _) => Ok((k, ahead.next()?)),
        })
        .collect()
}

/// Reads a run of blobs in order, keeping the reads of the next few started
/// ahead of the one being returned.
struct BlobReadAhead<'a> {
    io: &'a PageIo,
    blobs: &'a [BlobPtr],
    /// The next blob to return, and the first not yet started.
    at: usize,
    started: usize,
    /// Stored bytes of the blobs started and not yet returned.
    in_flight: u64,
}

/// Stored bytes of blobs a scan keeps reading ahead of the one it returns.
const BLOB_READ_AHEAD: u64 = 4 << 20;

impl<'a> BlobReadAhead<'a> {
    fn new(io: &'a PageIo, blobs: &'a [BlobPtr]) -> Self {
        Self { io, blobs, at: 0, started: 0, in_flight: 0 }
    }

    /// The value of the next blob.
    fn next(&mut self) -> Result<Bytes> {
        // The blob being returned is read by this thread; the ones after it
        // start now.
        self.started = self.started.max(self.at + 1);
        while self.started < self.blobs.len() && self.in_flight < BLOB_READ_AHEAD {
            self.io.prefetch_blob(&self.blobs[self.started]);
            self.in_flight += self.blobs[self.started].len as u64;
            self.started += 1;
        }
        let ptr = &self.blobs[self.at];
        self.at += 1;
        if self.at < self.started {
            self.in_flight = self.in_flight.saturating_sub(self.blobs[self.at].len as u64);
        }
        self.io.read_blob(ptr)
    }
}

/// An iterator over one snapshot's live entries, in either key order.
pub struct DbIter(pub(super) Walk);

// `Forward` keeps `Merger`'s inline tournament arrays on the stack to avoid a
// per-scan heap allocation.
#[allow(clippy::large_enum_variant)]
pub(super) enum Walk {
    Forward(Forward),
    Reverse(Reverse),
}

impl DbIter {
    /// The next entry, or `None` past the end. A read can fail, so this
    /// returns a `Result` and `DbIter` has no `Iterator` impl.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<(Bytes, Bytes)>> {
        match &mut self.0 {
            Walk::Forward(f) => f.next(),
            Walk::Reverse(r) => r.next(),
        }
    }
}

/// Reads `[start, hi)` backward one window at a time. Each window goes
/// through the forward merge and comes back reversed, so both directions
/// share one merge. Windows start at one leaf block and double, so short
/// reverse scans read little and long ones amortize each window's seeks.
pub(super) struct Reverse {
    snap: Snapshot,
    /// The range deletes the snapshot sees, if any.
    overlay: Option<Overlay>,
    start: Bytes,
    /// Exclusive upper bound of what remains; `None` for the end of the key
    /// space.
    hi: Option<Bytes>,
    /// The current window's entries in key order, taken from the back. A
    /// value that lives in a blob is read as its entry is returned.
    window: Vec<(Bytes, Found)>,
    /// Leaf blocks the next window spans.
    blocks: usize,
    done: bool,
}

/// Entries of each memtable a reverse window holds at most, per leaf block
/// it spans.
const MEM_WINDOW: usize = 64;
const MAX_WINDOW_BLOCKS: usize = 32;

impl Reverse {
    pub(super) fn new(snap: &Snapshot, start: &[u8], end: Option<&[u8]>) -> Self {
        Self {
            snap: snap.clone(),
            overlay: snap.overlay(),
            start: Bytes::copy_from_slice(start),
            hi: end.map(Bytes::copy_from_slice),
            window: Vec::new(),
            blocks: 1,
            done: false,
        }
    }

    fn next(&mut self) -> Result<Option<(Bytes, Bytes)>> {
        loop {
            if let Some((key, found)) = self.window.pop() {
                return Ok(Some((key, live_value(found, &self.snap.inner.io)?)));
            }
            if self.done || self.hi.as_deref().is_some_and(|h| h <= &self.start[..]) {
                self.done = true;
                return Ok(None);
            }
            let lo = self.window_start();
            let mut forward = Forward::new(&self.snap, &lo, self.hi.as_deref());
            while let Some(e) = forward.next_found()? {
                self.window.push(e);
            }
            self.done = lo == self.start;
            self.hi = Some(lo);
            self.blocks = (self.blocks * 2).min(MAX_WINDOW_BLOCKS);
        }
    }

    /// Where the next window begins: at or after `start`, below `hi`, and
    /// late enough that the window spans about `blocks` leaf blocks of the
    /// tree and at most `blocks` × [`MEM_WINDOW`] entries of each memtable.
    fn window_start(&self) -> Bytes {
        let hi = self.hi.as_deref();
        let mut lo = self.start.clone();
        if let Some(t) = &self.snap.version.tree {
            // The tree holds nothing the snapshot sees in keys a range
            // delete covers, so its share of the window starts below them.
            let covered = self.overlay.as_ref().and_then(|o| o.covered_below(hi));
            lo = lo.max(tree::window_start(t, covered.as_deref().or(hi), self.blocks));
        }
        // Each memtable is read only within the window so far, which narrows
        // as it goes.
        let seq = self.snap.seq;
        let limit = MEM_WINDOW * self.blocks;
        let mut out = Vec::new();
        for m in std::iter::once(&self.snap.version.active).chain(&self.snap.version.frozen) {
            out.clear();
            m.table.range_rev(&lo, hi, &|s, _| s <= seq, limit, &mut out);
            if let Some((k, _)) = out.get(limit - 1) {
                lo = k.clone();
            }
        }
        lo
    }
}

/// A merged iterator over the memtables and the tree of one snapshot.
///
/// With range deletes in the snapshot's memtables, the merge walks the key
/// space in spans over which the newest delete the snapshot sees is the
/// same. In a span under a delete, each source shows only versions newer
/// than it: the tree skips to the span's end, as does each memtable older
/// than the delete, and newer memtables hide the versions it covers.
pub(super) struct Forward {
    snap: Snapshot,
    /// Newest first; the tree comes last.
    mems: Vec<MemSource>,
    tree: TreeScan,
    end: Option<Bytes>,
    overlay: Option<Overlay>,
    /// The newest delete covering the current span (0 for none), and the
    /// span's exclusive end (`None` for the end of the key space).
    span_seq: u64,
    span_end: Option<Bytes>,
    /// Whether the tree has yet to skip past the current span.
    skip_tree: bool,
}

struct MemSource {
    mem: Arc<Mem>,
    snapshot: u64,
    /// Versions at or below this are hidden by a range delete.
    hidden_below: u64,
    buf: Vec<(Bytes, Value)>,
    pos: usize,
    start: Bound<Bytes>,
    /// The end of what the next refills read: the scan's end, or the
    /// current span's.
    end: Option<Bytes>,
    /// Entries the next refill copies. It starts small and doubles, since
    /// memtables hold a small share of the data and most scans are short.
    chunk: usize,
    /// Whether the memtable holds nothing more to read before `end`.
    exhausted: bool,
}

const MEM_CHUNK_MIN: usize = 8;
const MEM_CHUNK_MAX: usize = 512;

impl MemSource {
    #[inline]
    fn is_empty(&self) -> bool {
        self.pos >= self.buf.len()
    }

    #[inline]
    fn front(&self) -> Option<&(Bytes, Value)> {
        self.buf.get(self.pos)
    }

    #[inline]
    fn pop_front(&mut self) {
        self.pos += 1;
    }

    /// Refills the buffer if it is empty and the memtable may hold more.
    fn fill(&mut self) {
        if !self.is_empty() || self.exhausted {
            return;
        }
        self.buf.clear();
        self.pos = 0;
        let start = match &self.start {
            Bound::Included(k) => Bound::Included(&k[..]),
            Bound::Excluded(k) => Bound::Excluded(&k[..]),
            Bound::Unbounded => Bound::Unbounded,
        };
        let (snapshot, hidden) = (self.snapshot, self.hidden_below);
        self.mem.table.range(start, self.end.as_deref(), &|seq, _| seq <= snapshot && seq > hidden, self.chunk, &mut self.buf);
        self.exhausted = self.buf.len() < self.chunk;
        self.chunk = (self.chunk * 2).min(MEM_CHUNK_MAX);
        if let Some((k, _)) = self.buf.last() {
            self.start = Bound::Excluded(k.clone());
        }
    }

    #[inline]
    fn key(&self) -> Option<&[u8]> {
        self.front().map(|(k, _)| &k[..])
    }
}

/// The value of a live entry, read from its blob if it lives in one.
fn live_value(found: Found, io: &PageIo) -> Result<Bytes> {
    Ok(found.resolve(io)?.expect("a live entry holds a value"))
}

/// A live entry borrowed from the source that holds it.
enum EntryView<'a> {
    Mem(&'a Bytes, &'a Bytes),
    Tree(&'a TreeScan),
}

impl EntryView<'_> {
    fn key(&self) -> &[u8] {
        match self {
            EntryView::Mem(k, _) => k,
            EntryView::Tree(t) => t.peek().expect("settled").0,
        }
    }

    /// The value, or the encoded pointer of a value that lives in a blob.
    fn value(&self) -> &[u8] {
        match self {
            EntryView::Mem(_, v) => v,
            EntryView::Tree(t) => t.peek().expect("settled").1,
        }
    }

    /// Whether the value lives in a blob.
    fn is_blob(&self) -> bool {
        matches!(self, EntryView::Tree(t) if t.is_blob())
    }

    /// The key and what its source holds for it, as handles sharing the
    /// source's buffers.
    fn to_found(&self) -> Result<(Bytes, Found)> {
        match self {
            EntryView::Mem(k, v) => Ok(((*k).clone(), Found::Value((*v).clone()))),
            EntryView::Tree(t) => Ok(t.peek_found()?.expect("settled")),
        }
    }
}

impl Forward {
    pub(super) fn new(snap: &Snapshot, start: &[u8], end: Option<&[u8]>) -> Self {
        let (version, snapshot) = (&snap.version, snap.seq);
        let end_b = end.map(Bytes::copy_from_slice);
        let start_b = Bytes::copy_from_slice(start);
        let mems = std::iter::once(&version.active)
            .chain(&version.frozen)
            .map(|m| MemSource {
                mem: m.clone(),
                snapshot,
                hidden_below: 0,
                buf: Vec::new(),
                pos: 0,
                start: Bound::Included(start_b.clone()),
                end: end_b.clone(),
                chunk: MEM_CHUNK_MIN,
                exhausted: false,
            })
            .collect();
        let tree = TreeScan::new(version.tree.clone(), start, end_b.clone());
        let mut f =
            Self { snap: snap.clone(), mems, tree, end: end_b, overlay: snap.overlay(), span_seq: 0, span_end: None, skip_tree: false };
        if let Some(overlay) = &f.overlay {
            (f.span_seq, f.span_end) = enter_span(overlay, &mut f.mems, f.end.as_ref(), start_b);
            f.skip_tree = f.span_seq > 0;
        }
        f
    }

    /// Whether `key` lies before the end of the current span.
    fn in_span(&self, key: &[u8]) -> bool {
        self.span_end.as_ref().is_none_or(|e| key < &e[..])
    }

    fn next(&mut self) -> Result<Option<(Bytes, Bytes)>> {
        match self.next_found()? {
            Some((key, found)) => Ok(Some((key, live_value(found, &self.snap.inner.io)?))),
            None => Ok(None),
        }
    }

    /// The next live entry, with a value that lives in a blob left unread.
    fn next_found(&mut self) -> Result<Option<(Bytes, Found)>> {
        self.step(|e| e.to_found())?.transpose()
    }

    /// Finds the next live entry, passes it to `f`, and moves past it.
    fn step<T>(&mut self, f: impl FnOnce(EntryView<'_>) -> T) -> Result<Option<T>> {
        let io = &self.snap.inner.io;
        loop {
            if self.skip_tree {
                self.skip_tree = false;
                self.tree.skip_to(io, self.span_end.as_deref())?;
            }
            if self.span_seq == 0 {
                self.tree.settle(io)?;
            }
            for m in &mut self.mems {
                m.fill();
            }
            // The smallest key wins; on a tie the newest source holds it:
            // memtables newest first, then the tree.
            let n = self.mems.len();
            let mut best: Option<(usize, &[u8])> = None;
            for (i, m) in self.mems.iter().enumerate() {
                if let Some(k) = m.key()
                    && best.is_none_or(|(_, b)| cmp_keys(k, b).is_lt())
                {
                    best = Some((i, k));
                }
            }
            if let Some((k, _)) = self.tree.peek()
                && best.is_none_or(|(_, b)| cmp_keys(k, b).is_lt())
                && self.span_seq == 0
                && self.in_span(k)
            {
                best = Some((n, k));
            }
            let Some((w, _)) = best else {
                // The span is done; the next one starts at its end.
                match (&self.overlay, self.span_end.clone()) {
                    (Some(overlay), Some(next)) if self.end.as_ref().is_none_or(|e| next < *e) => {
                        (self.span_seq, self.span_end) = enter_span(overlay, &mut self.mems, self.end.as_ref(), next);
                        self.skip_tree = self.span_seq > 0;
                        continue;
                    }
                    _ => return Ok(None),
                }
            };
            if w == n {
                let out = f(EntryView::Tree(&self.tree));
                self.tree.advance(io)?;
                return Ok(Some(out));
            }
            if let Some((k, Value::Put(v))) = self.mems[w].front() {
                let out = f(EntryView::Mem(k, v));
                consume_mem(&mut self.mems, &mut self.tree, io, w, self.span_seq == 0)?;
                return Ok(Some(out));
            }
            consume_mem(&mut self.mems, &mut self.tree, io, w, self.span_seq == 0)?;
        }
    }
}

/// Starts the memtables on the span of `overlay` that begins at `at`, within
/// the scan's `end`. Returns the newest delete covering the span and the
/// span's end.
fn enter_span(overlay: &Overlay, mems: &mut [MemSource], end: Option<&Bytes>, at: Bytes) -> (u64, Option<Bytes>) {
    let (seq, until) = overlay.span(&at);
    let fill_end = match (end, &until) {
        (None, u) => u.clone(),
        (e, None) => e.cloned(),
        (Some(e), Some(u)) => Some(if e <= u { e.clone() } else { u.clone() }),
    };
    for m in mems {
        debug_assert!(m.is_empty());
        m.start = Bound::Included(at.clone());
        m.end = fill_end.clone();
        m.hidden_below = seq;
        // A memtable whose versions all predate the delete shows none.
        m.exhausted = m.mem.counts.last_seq.load(Acquire) <= seq;
    }
    (seq, until)
}

/// Moves past memtable `w`'s front entry and the older entries for the same
/// key that it shadows.
fn consume_mem(mems: &mut [MemSource], tree: &mut TreeScan, io: &PageIo, w: usize, check_tree: bool) -> Result<()> {
    for j in w + 1..mems.len() {
        let (l, r) = mems.split_at_mut(j);
        if r[0].key() == l[w].key() {
            r[0].pop_front();
        }
    }
    if check_tree && tree.peek().is_some_and(|(k, _)| Some(k) == mems[w].key()) {
        tree.advance(io)?;
    }
    mems[w].pop_front();
    Ok(())
}
