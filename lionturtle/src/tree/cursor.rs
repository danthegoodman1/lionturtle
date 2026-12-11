//! Ordered iteration over pages, buffer levels, and merges of them.
//!
//! Merging is the checkpoint's inner loop, so cursors decode each entry once
//! when they reach it, sources dispatch statically, and short keys compare as
//! integers.

use super::Segment;
use super::io::{DataPage, PageIo};
use super::ranges::KeyRanges;
use crate::error::Result;
use crate::page::{Block, EntryRef, EntrySpan, PageMeta};
use bytes::Bytes;
use std::cmp::Ordering;
use std::sync::Arc;

pub use crate::types::cmp_keys;
use crate::types::key_prefix;

#[inline]
fn keys_equal(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && cmp_keys(a, b) == Ordering::Equal
}

/// How a cursor fetches blocks: one at a time through the cache (point and
/// scan reads), or in spans of up to this many bytes straight from disk
/// (merges).
#[derive(Clone, Copy, Debug)]
pub enum ReadMode {
    Cached,
    Span(u64),
}

/// The blocks a merge reads in one span from block `b`: up to `limit`
/// bytes, ending at the last block that may hold keys below `hi`.
pub fn merge_span(meta: &PageMeta, b: usize, hi: Option<&[u8]>, limit: u64) -> std::ops::Range<usize> {
    let end_block = meta.blocks_for_range(meta.block_first_key(b), hi).end.max(b + 1);
    let mut end = b + 1;
    let mut bytes = meta.block(b).len as u64;
    while end < end_block && bytes + meta.block(end).len as u64 <= limit {
        bytes += meta.block(end).len as u64;
        end += 1;
    }
    b..end
}

/// The live entries of one page within `[lo, hi)`, skipping keys in `dead`.
pub struct PageCursor {
    page: Arc<DataPage>,
    hi: Option<Bytes>,
    dead: KeyRanges,
    /// Index of the first dead range that ends after the current key.
    dead_next: usize,
    mode: ReadMode,
    /// Loaded run of blocks: its bytes, the blocks it covers, and whether it
    /// came from disk.
    span: Bytes,
    span_blocks: std::ops::Range<usize>,
    span_from_disk: bool,
    block_idx: usize,
    block: Option<Block>,
    entry: usize,
    /// The current entry's offsets in the block, decoded once.
    cur: Option<EntrySpan>,
}

impl PageCursor {
    pub fn new(io: &PageIo, page: Arc<DataPage>, lo: &[u8], hi: Option<Bytes>, dead: KeyRanges, mode: ReadMode) -> Result<Self> {
        let mut c = Self {
            page,
            hi,
            dead,
            dead_next: 0,
            mode,
            span: Bytes::new(),
            span_blocks: 0..0,
            span_from_disk: false,
            block_idx: 0,
            block: None,
            entry: 0,
            cur: None,
        };
        c.seek(io, lo)?;
        Ok(c)
    }

    fn load_block(&mut self, io: &PageIo, b: usize) -> Result<()> {
        let meta = &self.page.meta;
        let block = match self.mode {
            ReadMode::Cached => io.block(&self.page, b)?,
            ReadMode::Span(limit) => {
                if !self.span_blocks.contains(&b) {
                    let hi = self.hi.as_deref();
                    let span = merge_span(meta, b, hi, limit);
                    (self.span, self.span_from_disk) = io.span(&self.page, span.clone())?;
                    // Start reading the next span while this one merges.
                    if self.span_from_disk && span.end < meta.n_blocks as usize && hi.is_none_or(|h| meta.block_first_key(span.end) < h) {
                        io.prefetch_span(&self.page, merge_span(meta, span.end, hi, limit));
                    }
                    self.span_blocks = span;
                }
                let base = meta.block(self.span_blocks.start).offset;
                let info = meta.block(b);
                let start = (info.offset - base) as usize;
                let bytes = self.span.slice(start..start + info.len as usize);
                if self.span_from_disk { Block::decode(bytes, self.page.id())? } else { Block::decode_trusted(bytes)? }
            }
        };
        self.block = Some(block);
        self.block_idx = b;
        Ok(())
    }

    /// Positions at the first live entry at or after `key`, moving forward only.
    fn seek(&mut self, io: &PageIo, key: &[u8]) -> Result<()> {
        // A key in a dead range moves to its end before any block loads.
        let skipped;
        let key = match self.dead.skip(key) {
            Ok(None) => key,
            Ok(Some(end)) => {
                skipped = end.clone();
                &skipped[..]
            }
            Err(()) => {
                self.cur = None;
                return Ok(());
            }
        };
        let meta = &self.page.meta;
        if meta.n_items == 0 || key > meta.max_key() || self.hi.as_ref().is_some_and(|hi| cmp_keys(key, hi) != Ordering::Less) {
            self.cur = None;
            return Ok(());
        }
        let b = meta.find_block(key).unwrap_or(0);
        if self.block.is_none() || b > self.block_idx {
            self.load_block(io, b)?;
            self.entry = 0;
        }
        let block = self.block.as_ref().unwrap();
        let pos = match block.search(key) {
            Ok(i) | Err(i) => i,
        };
        self.entry = pos.max(self.entry);
        self.settle(io)
    }

    /// Moves forward from the current position to a live entry below `hi`.
    fn settle(&mut self, io: &PageIo) -> Result<()> {
        loop {
            let block = self.block.as_ref().unwrap();
            if self.entry >= block.len() {
                let next = self.block_idx + 1;
                if next >= self.page.meta.n_blocks as usize
                    || self.hi.as_ref().is_some_and(|hi| self.page.meta.block_first_key(next) >= &hi[..])
                {
                    self.cur = None;
                    return Ok(());
                }
                self.load_block(io, next)?;
                self.entry = 0;
                continue;
            }
            let span = block.entry_span(self.entry);
            let key = &block.raw()[span.0..span.0 + span.1];
            if self.hi.as_ref().is_some_and(|hi| cmp_keys(key, hi) != Ordering::Less) {
                self.cur = None;
                return Ok(());
            }
            let dead = self.dead.as_slice();
            while self.dead_next < dead.len() && dead[self.dead_next].1.as_ref().is_some_and(|h| cmp_keys(h, key) != Ordering::Greater) {
                self.dead_next += 1;
            }
            match dead.get(self.dead_next) {
                Some((lo, hi)) if cmp_keys(lo, key) != Ordering::Greater => match hi {
                    // Inside a dead range: skip to its end.
                    Some(hi) => {
                        let hi = hi.clone();
                        self.cur = None;
                        return self.seek(io, &hi);
                    }
                    None => {
                        self.cur = None;
                        return Ok(());
                    }
                },
                _ => {
                    self.cur = Some(span);
                    return Ok(());
                }
            }
        }
    }

    #[inline]
    pub fn peek(&self) -> Option<EntryRef<'_>> {
        let (k, kl, v, blob) = self.cur?;
        let raw = self.block.as_ref()?.raw();
        Some(EntryRef { key: &raw[k..k + kl], value: v.map(|(vs, vl)| &raw[vs..vs + vl]), blob })
    }

    /// The current entry as slices sharing the block's buffer. The value is
    /// an encoded blob pointer where [`PageCursor::peek`] says so.
    pub fn peek_owned(&self) -> Option<(Bytes, Option<Bytes>)> {
        let (k, kl, v, _) = self.cur?;
        let raw = self.block.as_ref()?.raw();
        Some((raw.slice(k..k + kl), v.map(|(vs, vl)| raw.slice(vs..vs + vl))))
    }

    pub fn advance(&mut self, io: &PageIo) -> Result<()> {
        if self.cur.is_none() {
            return Ok(());
        }
        self.entry += 1;
        self.settle(io)
    }
}

/// The live entries of one buffer level within `[lo, hi)`. A level's segments
/// hold disjoint, increasing key ranges, so this chains page cursors.
pub struct LevelCursor {
    segments: Vec<Segment>,
    next: usize,
    lo: Bytes,
    hi: Option<Bytes>,
    mode: ReadMode,
    current: Option<PageCursor>,
}

/// The subslice of sorted, disjoint segments in `level` whose key range may
/// overlap `[lo, hi)`.
pub fn level_overlapping<'a>(level: &'a [Segment], lo: &[u8], hi: Option<&[u8]>) -> &'a [Segment] {
    if level.is_empty() {
        return &[];
    }
    let start = level.partition_point(|s| {
        s.page.meta.n_items == 0 || cmp_keys(s.page.meta.max_key(), lo).is_lt() || s.hi.as_ref().is_some_and(|h| cmp_keys(h, lo).is_le())
    });
    let rest = &level[start..];
    match hi {
        None => rest,
        Some(hi) => {
            let end = rest.partition_point(|s| cmp_keys(s.min_key(), hi).is_lt());
            &rest[..end]
        }
    }
}

impl LevelCursor {
    pub fn open_source(io: &PageIo, level: &[Segment], lo: &[u8], hi: Option<&Bytes>, mode: ReadMode) -> Result<Option<Source>> {
        let hi_slice = hi.map(|h| &h[..]);
        let candidates = level_overlapping(level, lo, hi_slice);
        let mut first: Option<&Segment> = None;
        let mut many: Option<Vec<Segment>> = None;
        for s in candidates {
            if !s.overlaps(lo, hi_slice) || !s.may_hold_live(lo, hi_slice) {
                continue;
            }
            if let Some(v) = many.as_mut() {
                v.push(s.clone());
            } else if let Some(prev) = first {
                many = Some(vec![prev.clone(), s.clone()]);
            } else {
                first = Some(s);
            }
        }
        if let Some(segments) = many {
            let mut c = Self { segments, next: 0, lo: Bytes::copy_from_slice(lo), hi: hi.cloned(), mode, current: None };
            c.open_next(io)?;
            return Ok(c.peek().is_some().then_some(Source::Level(c)));
        }
        let Some(seg) = first else { return Ok(None) };
        let seg_lo = if cmp_keys(&seg.lo, lo).is_gt() { &seg.lo[..] } else { lo };
        let seg_hi = match (seg.hi.as_ref(), hi) {
            (None, h) | (h, None) => h.cloned(),
            (Some(a), Some(b)) => Some(if cmp_keys(a, b).is_lt() { a.clone() } else { b.clone() }),
        };
        let cursor = PageCursor::new(io, seg.page.clone(), seg_lo, seg_hi, seg.dead.clone(), mode)?;
        Ok(cursor.peek().is_some().then_some(Source::Page(cursor)))
    }

    pub fn new(io: &PageIo, level: &[Segment], lo: &[u8], hi: Option<&[u8]>, mode: ReadMode) -> Result<Self> {
        let segments: Vec<Segment> =
            level_overlapping(level, lo, hi).iter().filter(|s| s.overlaps(lo, hi) && s.may_hold_live(lo, hi)).cloned().collect();
        let mut c = Self { segments, next: 0, lo: Bytes::copy_from_slice(lo), hi: hi.map(Bytes::copy_from_slice), mode, current: None };
        c.open_next(io)?;
        Ok(c)
    }

    fn open_next(&mut self, io: &PageIo) -> Result<()> {
        self.current = None;
        while self.next < self.segments.len() {
            let seg = &self.segments[self.next];
            self.next += 1;
            let lo = if seg.lo > self.lo { seg.lo.clone() } else { self.lo.clone() };
            let hi = match (&seg.hi, &self.hi) {
                (None, h) | (h, None) => h.clone(),
                (Some(a), Some(b)) => Some(if a < b { a.clone() } else { b.clone() }),
            };
            let cursor = PageCursor::new(io, seg.page.clone(), &lo, hi, seg.dead.clone(), self.mode)?;
            if cursor.peek().is_some() {
                self.current = Some(cursor);
                return Ok(());
            }
        }
        Ok(())
    }

    #[inline]
    pub fn peek(&self) -> Option<EntryRef<'_>> {
        self.current.as_ref()?.peek()
    }

    pub fn peek_owned(&self) -> Option<(Bytes, Option<Bytes>)> {
        self.current.as_ref()?.peek_owned()
    }

    pub fn advance(&mut self, io: &PageIo) -> Result<()> {
        if let Some(c) = self.current.as_mut() {
            c.advance(io)?;
            if c.peek().is_none() {
                self.open_next(io)?;
            }
        }
        Ok(())
    }
}

/// One input of a merge.
pub enum Source {
    Page(PageCursor),
    Level(LevelCursor),
}

impl Source {
    #[inline]
    pub fn peek(&self) -> Option<EntryRef<'_>> {
        match self {
            Source::Page(c) => c.peek(),
            Source::Level(c) => c.peek(),
        }
    }

    #[inline]
    pub fn advance(&mut self, io: &PageIo) -> Result<()> {
        match self {
            Source::Page(c) => c.advance(io),
            Source::Level(c) => c.advance(io),
        }
    }

    pub fn peek_owned(&self) -> Option<(Bytes, Option<Bytes>)> {
        match self {
            Source::Page(c) => c.peek_owned(),
            Source::Level(c) => c.peek_owned(),
        }
    }
}

/// Inline tournament capacity (handles height-3 trees with 4 levels + leaf =
/// 13 sources without any heap allocation for `prefixes` or `tree`).
const INLINE_SLOTS: usize = 16;

enum Tournament {
    Inline { prefixes: [u64; INLINE_SLOTS], tree: [u16; 2 * INLINE_SLOTS] },
    Heap { prefixes: Vec<u64>, tree: Vec<u16> },
}

impl Tournament {
    #[inline]
    fn slices(&self) -> (&[u64], &[u16]) {
        match self {
            Tournament::Inline { prefixes, tree } => (prefixes, tree),
            Tournament::Heap { prefixes, tree } => (prefixes, tree),
        }
    }

    #[inline]
    fn slices_mut(&mut self) -> (&mut [u64], &mut [u16]) {
        match self {
            Tournament::Inline { prefixes, tree } => (prefixes, tree),
            Tournament::Heap { prefixes, tree } => (prefixes, tree),
        }
    }
}

/// Merges sources ordered newest first: for each key, the newest source's
/// entry wins and older entries for the key are skipped.
pub struct Merger {
    sources: Vec<Source>,
    tournament: Tournament,
    size: usize,
    winner: Option<usize>,
}

const EMPTY_SLOT: u16 = u16::MAX;

#[inline]
fn source_prefix(s: &Source) -> u64 {
    s.peek().map_or(u64::MAX, |e| key_prefix(e.key))
}

#[inline]
fn is_better(sources: &[Source], prefixes: &[u64], a: usize, b: usize) -> bool {
    let (pa, pb) = (prefixes[a], prefixes[b]);
    if pa != pb {
        return pa < pb;
    }
    let sa = sources.get(a).and_then(Source::peek);
    let sb = sources.get(b).and_then(Source::peek);
    match (sa, sb) {
        (Some(ea), Some(eb)) => match cmp_keys(ea.key, eb.key) {
            Ordering::Less => true,
            Ordering::Greater => false,
            Ordering::Equal => a < b,
        },
        (Some(_), None) => true,
        (None, _) => false,
    }
}

impl Merger {
    pub fn new(mut sources: Vec<Source>) -> Self {
        // Sources that start out empty never contribute; dropping them keeps
        // the tournament small. Order, which encodes recency, is preserved.
        sources.retain(|s| s.peek().is_some());
        let n = sources.len();
        if n <= 1 {
            return Self {
                sources,
                tournament: Tournament::Inline { prefixes: [u64::MAX; INLINE_SLOTS], tree: [EMPTY_SLOT; 2 * INLINE_SLOTS] },
                size: 0,
                winner: (n == 1).then_some(0),
            };
        }
        debug_assert!(n < EMPTY_SLOT as usize);
        let size = n.next_power_of_two();
        let mut tournament = if size <= INLINE_SLOTS {
            Tournament::Inline { prefixes: [u64::MAX; INLINE_SLOTS], tree: [EMPTY_SLOT; 2 * INLINE_SLOTS] }
        } else {
            Tournament::Heap { prefixes: vec![u64::MAX; size], tree: vec![EMPTY_SLOT; 2 * size] }
        };
        let (prefixes, tree) = tournament.slices_mut();
        for (i, s) in sources.iter().enumerate() {
            prefixes[i] = source_prefix(s);
        }
        for i in 0..size {
            tree[size + i] = i as u16;
        }
        for p in (1..size).rev() {
            let l = tree[p << 1] as usize;
            let r = tree[(p << 1) | 1] as usize;
            tree[p] = if is_better(&sources, prefixes, l, r) { l as u16 } else { r as u16 };
        }
        let w = tree[1] as usize;
        let winner = (w < n && sources[w].peek().is_some()).then_some(w);
        Self { sources, tournament, size, winner }
    }

    #[inline]
    fn replay(&mut self, i: usize) {
        let (prefixes, tree) = self.tournament.slices_mut();
        let mut p = (self.size + i) >> 1;
        while p > 0 {
            let l = tree[p << 1] as usize;
            let r = tree[(p << 1) | 1] as usize;
            tree[p] = if is_better(&self.sources, prefixes, l, r) { l as u16 } else { r as u16 };
            p >>= 1;
        }
    }

    /// The current entry as slices sharing its block's buffer.
    pub fn peek_owned(&self) -> Option<(Bytes, Option<Bytes>)> {
        self.sources[self.winner?].peek_owned()
    }

    #[inline]
    pub fn peek(&self) -> Option<EntryRef<'_>> {
        self.sources[self.winner?].peek()
    }

    pub fn advance(&mut self, io: &PageIo) -> Result<()> {
        let Some(w) = self.winner else { return Ok(()) };
        if self.sources.len() == 1 {
            self.sources[0].advance(io)?;
            if self.sources[0].peek().is_none() {
                self.winner = None;
            }
            return Ok(());
        }
        let wp = self.tournament.slices().0[w];
        // Only older sources (`j > w`) can tie `w`'s key (tie-breaking favors
        // smaller indices), and only when their 8-byte key prefix matches `wp`.
        for j in w + 1..self.sources.len() {
            if self.tournament.slices().0[j] != wp {
                continue;
            }
            let (l, r) = self.sources.split_at_mut(j);
            let same = match (l[w].peek(), r[0].peek()) {
                (Some(wk), Some(ok)) => keys_equal(wk.key, ok.key),
                _ => false,
            };
            if same {
                r[0].advance(io)?;
                self.tournament.slices_mut().0[j] = source_prefix(&r[0]);
                self.replay(j);
            }
        }
        self.sources[w].advance(io)?;
        self.tournament.slices_mut().0[w] = source_prefix(&self.sources[w]);
        self.replay(w);
        let next = self.tournament.slices().1[1] as usize;
        self.winner = (next < self.sources.len() && self.sources[next].peek().is_some()).then_some(next);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::page::Compression;
    use crate::sim::{FaultConfig, Rng, SimStorage};
    use crate::tree::page_from_entries;
    use std::collections::BTreeMap;

    /// Tournament `Merger` must match a brute-force reference merge across
    /// inline (`<= 16`) and heap (`> 16`) source counts, duplicate keys across
    /// multiple sources, short keys, and `0xff`-prefixed edge keys.
    #[test]
    fn merger_matches_reference_across_source_counts_and_edge_keys() {
        let disk = Arc::new(SimStorage::new(42, FaultConfig::default()));
        let io = PageIo::open(disk, 1 << 20, 1 << 16, Compression::None).unwrap();
        let mut rng = Rng::new(777);
        let mut next_id = 1u64;

        let edge_keys: Vec<Vec<u8>> = vec![
            b"".to_vec(),
            b"a".to_vec(),
            b"a\0".to_vec(),
            b"aaaaaaaa".to_vec(),
            b"aaaaaaaa1".to_vec(),
            vec![0xff; 7],
            vec![0xff; 8],
            vec![0xff; 10],
        ];

        for n_sources in [0usize, 1, 2, 3, 5, 8, 13, 16, 17, 24] {
            let mut pool: Vec<Vec<u8>> = edge_keys.clone();
            for i in 0..80u32 {
                let mut k = format!("k{:06}", i).into_bytes();
                if i % 5 == 0 {
                    k.extend_from_slice(b"-suffix");
                }
                pool.push(k);
            }
            pool.sort();
            pool.dedup();

            // Build `n_sources` sorted runs (newest first); reference keeps
            // first (newest) entry per key, including tombstones.
            let mut expected: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
            let mut sources = Vec::with_capacity(n_sources);
            for s in 0..n_sources {
                let mut entries: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();
                for k in &pool {
                    if rng.chance(0.35) {
                        let val = if rng.chance(0.2) { None } else { Some(format!("s{s}").into_bytes()) };
                        expected.entry(k.clone()).or_insert_with(|| val.clone());
                        entries.push((k.clone(), val));
                    }
                }
                let id = next_id;
                next_id += 1;
                let refs: Vec<EntryRef<'_>> = entries.iter().map(|(k, v)| EntryRef::new(k, v.as_deref())).collect();
                let page = Arc::new(DataPage::unwritten(page_from_entries(id, refs, 8)));
                let cur = PageCursor::new(&io, page, b"", None, KeyRanges::new(), ReadMode::Cached).unwrap();
                sources.push(Source::Page(cur));
            }

            let mut merger = Merger::new(sources);
            let mut got = Vec::new();
            while let Some(e) = merger.peek() {
                got.push((e.key.to_vec(), e.value.map(|v| v.to_vec())));
                merger.advance(&io).unwrap();
            }
            let want: Vec<_> = expected.into_iter().collect();
            assert_eq!(got, want, "mismatch for {n_sources} sources");
        }
    }
}
