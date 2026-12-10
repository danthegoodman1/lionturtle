//! Sets of keys as sorted, disjoint, non-adjacent half-open intervals.
//!
//! A segment records which of its keys are dead (flushed to a child, or owned
//! by a sibling after a node split) as a `KeyRanges`. An interval `[lo, hi)`
//! with `hi = None` extends to +∞; the empty key is the smallest key, so
//! `lo = ""` starts at -∞.

use crate::types::cmp_keys;
use bytes::Bytes;
use std::sync::Arc;

#[derive(Clone, Debug, Default, Eq)]
pub struct KeyRanges {
    ranges: Option<Arc<Vec<(Bytes, Option<Bytes>)>>>,
}

impl PartialEq for KeyRanges {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

/// The smallest key greater than `key`.
pub fn successor(key: &[u8]) -> Bytes {
    let mut v = Vec::with_capacity(key.len() + 1);
    v.extend_from_slice(key);
    v.push(0);
    Bytes::from(v)
}

fn hi_lt(a: &Option<Bytes>, b: &Option<Bytes>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => a < b,
        (Some(_), None) => true,
        (None, _) => false,
    }
}

fn max_hi(a: Option<Bytes>, b: Option<Bytes>) -> Option<Bytes> {
    if hi_lt(&a, &b) { b } else { a }
}

impl KeyRanges {
    pub fn new() -> Self {
        Self::default()
    }

    fn from_vec(ranges: Vec<(Bytes, Option<Bytes>)>) -> Self {
        Self { ranges: (!ranges.is_empty()).then(|| Arc::new(ranges)) }
    }

    pub fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }

    pub fn len(&self) -> usize {
        self.as_slice().len()
    }

    pub fn as_slice(&self) -> &[(Bytes, Option<Bytes>)] {
        self.ranges.as_deref().map_or(&[], Vec::as_slice)
    }

    pub fn iter(&self) -> impl Iterator<Item = &(Bytes, Option<Bytes>)> {
        self.as_slice().iter()
    }

    /// Adds `[lo, hi)`.
    pub fn insert(&mut self, lo: Bytes, hi: Option<Bytes>) {
        if hi.as_ref().is_some_and(|h| *h <= lo) {
            return;
        }
        let ranges = Arc::make_mut(self.ranges.get_or_insert_with(|| Arc::new(Vec::new())));
        // First range that ends at or after `lo` (touching ranges merge).
        let start = ranges.partition_point(|(_, h)| h.as_ref().is_some_and(|h| *h < lo));
        // One past the last range that starts at or before `hi`.
        let end = match &hi {
            None => ranges.len(),
            Some(h) => ranges.partition_point(|(l, _)| l <= h),
        };
        let (mut new_lo, mut new_hi) = (lo, hi);
        if start < end {
            if ranges[start].0 < new_lo {
                new_lo = ranges[start].0.clone();
            }
            new_hi = max_hi(new_hi, ranges[end - 1].1.clone());
        }
        ranges.splice(start..end, [(new_lo, new_hi)]);
    }

    /// The interval containing `key`, if any.
    fn find(&self, key: &[u8]) -> Option<&(Bytes, Option<Bytes>)> {
        let ranges = self.as_slice();
        if ranges.is_empty() {
            return None;
        }
        let i = ranges.partition_point(|(l, _)| cmp_keys(l, key).is_le());
        let r = ranges.get(i.checked_sub(1)?)?;
        r.1.as_ref().is_none_or(|h| cmp_keys(key, h).is_lt()).then_some(r)
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        self.find(key).is_some()
    }

    /// The smallest key at or above `key` outside the set: `Ok(None)` if
    /// `key` is outside already, `Ok(Some(k))` to skip ahead to `k`, and
    /// `Err(())` if everything from `key` on is in the set.
    #[allow(clippy::result_unit_err)]
    pub fn skip(&self, key: &[u8]) -> Result<Option<&Bytes>, ()> {
        match self.find(key) {
            None => Ok(None),
            Some((_, Some(hi))) => Ok(Some(hi)),
            Some((_, None)) => Err(()),
        }
    }

    /// Whether the closed interval `[lo, hi]` lies inside the set.
    pub fn covers(&self, lo: &[u8], hi: &[u8]) -> bool {
        self.find(lo).is_some_and(|(_, h)| h.as_ref().is_none_or(|h| hi < &h[..]))
    }

    /// Whether every key in `[lo, hi)` lies inside the set (`hi = None` for
    /// the end of the key space). An empty range lies inside any set.
    pub fn covers_range(&self, lo: &[u8], hi: Option<&[u8]>) -> bool {
        if hi.is_some_and(|h| h <= lo) {
            return true;
        }
        self.find(lo).is_some_and(|(_, h)| match (h, hi) {
            (None, _) => true,
            (Some(_), None) => false,
            (Some(h), Some(hi)) => hi <= &h[..],
        })
    }

    /// The index of the first range that ends after `lo`.
    fn first_after(&self, lo: &[u8]) -> usize {
        self.as_slice().partition_point(|(_, h)| h.as_ref().is_some_and(|h| &h[..] <= lo))
    }

    /// Whether any key in `[lo, hi)` lies inside the set.
    pub fn overlaps(&self, lo: &[u8], hi: Option<&[u8]>) -> bool {
        if hi.is_some_and(|h| h <= lo) {
            return false;
        }
        let ranges = self.as_slice();
        if ranges.is_empty() {
            return false;
        }
        ranges.get(self.first_after(lo)).is_some_and(|(l, _)| hi.is_none_or(|hi| &l[..] < hi))
    }

    /// The part of the set inside `[lo, hi)`.
    pub fn clip(&self, lo: &[u8], hi: Option<&[u8]>) -> KeyRanges {
        let ranges = self.as_slice();
        if ranges.is_empty() {
            return KeyRanges::new();
        }
        let mut out = Vec::new();
        for (l, h) in &ranges[self.first_after(lo)..] {
            if hi.is_some_and(|hi| hi <= &l[..]) {
                break;
            }
            let nl = if &l[..] < lo { Bytes::copy_from_slice(lo) } else { l.clone() };
            let nh = match (h, hi) {
                (None, None) => None,
                (Some(h), None) => Some(h.clone()),
                (None, Some(b)) => Some(Bytes::copy_from_slice(b)),
                (Some(h), Some(b)) => Some(if &h[..] < b { h.clone() } else { Bytes::copy_from_slice(b) }),
            };
            if nh.as_ref().is_none_or(|nh| nl < *nh) {
                out.push((nl, nh));
            }
        }
        Self::from_vec(out)
    }

    /// The set of intervals given in order of their lower ends, joining
    /// those that overlap or touch.
    pub fn from_sorted(ranges: impl IntoIterator<Item = (Bytes, Option<Bytes>)>) -> Self {
        let mut out: Vec<(Bytes, Option<Bytes>)> = Vec::new();
        for (l, h) in ranges {
            if h.as_ref().is_some_and(|h| *h <= l) {
                continue;
            }
            match out.last_mut() {
                // `last.1` is `Some` or the set already reaches the end.
                Some(last) if last.1.as_ref().is_none_or(|lh| l <= *lh) => {
                    debug_assert!(last.0 <= l, "ranges given out of order");
                    last.1 = max_hi(last.1.take(), h);
                }
                _ => out.push((l, h)),
            }
        }
        Self::from_vec(out)
    }

    /// Adds every interval of `other`, in time linear in both sets.
    pub fn union(&mut self, other: &KeyRanges) {
        if other.is_empty() {
            return;
        }
        if self.is_empty() {
            *self = other.clone();
            return;
        }
        let (a, b) = (self.as_slice(), other.as_slice());
        let mut merged = Vec::with_capacity(a.len() + b.len());
        let (mut i, mut j) = (0, 0);
        while i < a.len() || j < b.len() {
            if j == b.len() || (i < a.len() && a[i].0 <= b[j].0) {
                merged.push(a[i].clone());
                i += 1;
            } else {
                merged.push(b[j].clone());
                j += 1;
            }
        }
        *self = Self::from_sorted(merged);
    }

    pub fn check(&self) {
        let ranges = self.as_slice();
        for w in ranges.windows(2) {
            let (a, b) = (&w[0], &w[1]);
            assert!(a.1.as_ref().is_some_and(|h| *h < b.0), "ranges overlap or touch: {self:?}");
        }
        for (l, h) in ranges {
            assert!(h.as_ref().is_none_or(|h| l < h), "empty range in {self:?}");
        }
    }

    /// Encoded as `count: u32` then per range `lo_len: u32 | lo | has_hi: u8 | (hi_len: u32 | hi)?`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        let ranges = self.as_slice();
        out.extend_from_slice(&(ranges.len() as u32).to_le_bytes());
        for (l, h) in ranges {
            out.extend_from_slice(&(l.len() as u32).to_le_bytes());
            out.extend_from_slice(l);
            match h {
                None => out.push(0),
                Some(h) => {
                    out.push(1);
                    out.extend_from_slice(&(h.len() as u32).to_le_bytes());
                    out.extend_from_slice(h);
                }
            }
        }
    }

    pub fn decode(r: &mut crate::tree::codec::Reader<'_>) -> Option<Self> {
        let n = r.u32()? as usize;
        if n == 0 {
            return Some(Self::new());
        }
        let mut ranges = Vec::with_capacity(n.min(1024));
        for _ in 0..n {
            let l = r.bytes()?;
            let h = match r.u8()? {
                0 => None,
                1 => Some(r.bytes()?),
                _ => return None,
            };
            ranges.push((l, h));
        }
        for w in ranges.windows(2) {
            if !w[0].1.as_ref().is_some_and(|h| *h < w[1].0) {
                return None;
            }
        }
        Some(Self::from_vec(ranges))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::Rng;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    #[test]
    fn matches_bitmap_model() {
        let mut rng = Rng::new(9);
        for _ in 0..500 {
            let mut set = KeyRanges::new();
            let mut model = [false; 26];
            for _ in 0..rng.range(1, 8) {
                let lo = rng.below(26) as u8;
                let hi = rng.range(lo as u64, 26) as u8;
                let hi_key = (hi < 26).then(|| Bytes::from(vec![b'a' + hi]));
                set.insert(Bytes::from(vec![b'a' + lo]), hi_key);
                for m in model.iter_mut().take(hi as usize).skip(lo as usize) {
                    *m = true;
                }
                if hi == 26 {
                    for m in model.iter_mut().skip(lo as usize) {
                        *m = true;
                    }
                }
                set.check();
                for (i, &m) in model.iter().enumerate() {
                    assert_eq!(set.contains(&[b'a' + i as u8]), m, "{set:?} at {i}");
                }
            }
            let clipped = set.clip(b"f", Some(b"p"));
            for (i, &m) in model.iter().enumerate() {
                let k = [b'a' + i as u8];
                let inside = k[..] >= b"f"[..] && k[..] < b"p"[..];
                assert_eq!(clipped.contains(&k), m && inside);
            }
        }
    }

    /// The range queries, clipping and union match a bitmap over a small
    /// key space, including unbounded ends.
    #[test]
    fn range_queries_match_bitmap() {
        let mut rng = Rng::new(17);
        let k = |i: u64| Bytes::from(vec![b'a' + i as u8]);
        let bound = |i: u64| (i < 26).then(|| k(i));
        let random_set = |rng: &mut Rng| {
            let mut set = KeyRanges::new();
            let mut model = [false; 26];
            for _ in 0..rng.range(0, 6) {
                let lo = rng.below(26);
                let hi = rng.range(lo, 27);
                set.insert(k(lo), bound(hi));
                model[lo as usize..hi.min(26) as usize].iter_mut().for_each(|m| *m = true);
            }
            (set, model)
        };
        for _ in 0..2000 {
            let (mut set, model) = random_set(&mut rng);
            let lo = rng.below(26);
            let hi = rng.range(0, 27);
            let span = lo as usize..(hi.max(lo).min(26)) as usize;
            assert_eq!(set.covers_range(&k(lo), bound(hi).as_deref()), model[span.clone()].iter().all(|&m| m));
            assert_eq!(set.overlaps(&k(lo), bound(hi).as_deref()), model[span.clone()].iter().any(|&m| m));
            let clipped = set.clip(&k(lo), bound(hi).as_deref());
            clipped.check();
            for i in 0..26 {
                assert_eq!(clipped.contains(&k(i)), model[i as usize] && span.contains(&(i as usize)));
            }
            let (other, other_model) = random_set(&mut rng);
            set.union(&other);
            set.check();
            for i in 0..26 {
                assert_eq!(set.contains(&k(i)), model[i as usize] || other_model[i as usize]);
            }
            let rebuilt = KeyRanges::from_sorted(set.iter().cloned());
            assert_eq!(rebuilt, set);
        }
    }

    #[test]
    fn skip_and_covers() {
        let mut set = KeyRanges::new();
        set.insert(b("b"), Some(b("d")));
        set.insert(b("x"), None);
        assert_eq!(set.skip(b"a"), Ok(None));
        assert_eq!(set.skip(b"c"), Ok(Some(&b("d"))));
        assert_eq!(set.skip(b"y"), Err(()));
        assert!(set.covers(b"b", b"c"));
        assert!(!set.covers(b"b", b"d"));
        assert!(set.covers(b"x", b"zzz"));
    }

    #[test]
    fn cow_clone_shares_storage_and_isolates_mutations() {
        let mut a = KeyRanges::new();
        assert!(a.ranges.is_none());
        a.insert(b("b"), Some(b("d")));
        let b_copy = a.clone();
        assert!(Arc::ptr_eq(a.ranges.as_ref().unwrap(), b_copy.ranges.as_ref().unwrap()));

        // Mutating `a` detaches via `Arc::make_mut`, leaving `b_copy` unchanged.
        a.insert(b("m"), Some(b("p")));
        assert!(!Arc::ptr_eq(a.ranges.as_ref().unwrap(), b_copy.ranges.as_ref().unwrap()));
        assert!(a.contains(b"n"));
        assert!(!b_copy.contains(b"n"));
        assert!(b_copy.contains(b"c"));
    }
}
