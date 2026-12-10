use super::*;
use crate::sim::{FaultConfig, Rng, SimStorage};
use std::collections::BTreeMap;

struct Harness {
    cfg: TreeConfig,
    io: PageIo,
    ids: AtomicU64,
    root: Option<Subtree>,
    model: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl Harness {
    fn new(cfg: TreeConfig) -> Self {
        let disk = SimStorage::new(1, FaultConfig::default());
        Self {
            io: PageIo::open(Arc::new(disk), 1 << 20, 1 << 16, crate::page::Compression::None).unwrap(),
            cfg,
            ids: AtomicU64::new(1),
            root: None,
            model: BTreeMap::new(),
        }
    }

    fn ctx(&self) -> Ctx<'_> {
        Ctx { cfg: &self.cfg, io: &self.io, next_page_id: &self.ids }
    }

    fn apply(&mut self, ops: &BTreeMap<Vec<u8>, Option<Vec<u8>>>) {
        let entries: Vec<EntryRef> = ops.iter().map(|(k, v)| EntryRef::new(k, v.as_deref())).collect();
        let id = self.ids.fetch_add(1, Ordering::Relaxed);
        let page = Arc::new(DataPage::unwritten(page_from_entries(id, entries, 10)));
        let root = apply_batch(&self.ctx(), self.root.as_ref(), page).unwrap();
        self.root = root;
        for (k, v) in ops {
            match v {
                Some(v) => self.model.insert(k.clone(), v.clone()),
                None => self.model.remove(k),
            };
        }
    }

    fn verify(&self, rng: &mut Rng) {
        let Some(root) = &self.root else {
            assert!(self.model.is_empty());
            return;
        };
        check_invariants(&self.io, &self.cfg, root).unwrap();
        let mut scan = TreeScan::new(Some(root.clone()), b"", None);
        let mut got = BTreeMap::new();
        while let Some((k, v)) = scan.next(&self.io).unwrap() {
            assert!(got.insert(k.to_vec(), v.to_vec()).is_none(), "scan repeated a key");
        }
        assert_eq!(got.len(), self.model.len());
        assert!(got == self.model, "scan differs from model");
        for _ in 0..50 {
            let k = key(rng.below(2000));
            let v =
                get(&self.io, root, &k, crate::bloom::hash_key(&k)).unwrap().and_then(|f| f.resolve(&self.io).unwrap()).map(|b| b.to_vec());
            assert_eq!(v.as_ref(), self.model.get(&k), "get {:?}", String::from_utf8_lossy(&k));
        }
        let start = key(rng.below(2000));
        let mut scan = TreeScan::new(Some(root.clone()), &start, None);
        for (mk, mv) in self.model.range(start.clone()..).take(20) {
            let (k, v) = scan.next(&self.io).unwrap().expect("scan ended early");
            assert_eq!((&k[..], &v[..]), (&mk[..], &mv[..]));
        }
    }

    fn checkpoint_and_reload(&mut self) {
        let Some(root) = &self.root else { return };
        write_tree(&self.ctx(), root).unwrap();
        let ptr = root_ptr(root).unwrap();
        self.root = Some(load_tree(&self.io, ptr).unwrap());
    }
}

fn key(i: u64) -> Vec<u8> {
    format!("k{i:06}").into_bytes()
}

fn run(seed: u64, cfg: TreeConfig, batches: usize) {
    let mut rng = Rng::new(seed);
    let mut h = Harness::new(cfg);
    let keyspace = rng.range(50, 2000);
    for b in 0..batches {
        let mut ops = BTreeMap::new();
        let n = rng.range(1, 120);
        let delete_p = [0.0, 0.1, 0.5, 0.9][rng.below(4) as usize];
        for _ in 0..n {
            let k = key(rng.below(keyspace));
            let v = if rng.chance(delete_p) {
                None
            } else {
                let len = rng.range(0, 60) as usize;
                let mut v = vec![0u8; len];
                rng.fill(&mut v);
                Some(v)
            };
            ops.insert(k, v);
        }
        h.apply(&ops);
        if b % 7 == 0 || rng.chance(0.2) {
            h.verify(&mut rng);
        }
        if rng.chance(0.1) {
            h.checkpoint_and_reload();
            h.verify(&mut rng);
        }
    }
    h.verify(&mut rng);
    if let Some(root) = &h.root {
        eprintln!("  final: {:?} keys={}", stats(root), h.model.len());
    }
}

fn small_cfg(rng: &mut Rng) -> TreeConfig {
    let max_pivots = rng.range(4, 12) as usize;
    TreeConfig {
        leaf_size: rng.range(300, 4000),
        max_pivots,
        min_pivots: rng.range(2, (max_pivots / 2) as u64) as usize,
        max_segments: rng.range(3, 16) as usize,
        max_levels: rng.range(1, 5) as usize,
        filter_bits: 8,
        merge_readahead: rng.range(4096, 20000),
        parallel: rng.chance(0.5),
    }
}

#[test]
fn random_batches_match_model() {
    for seed in 0..40 {
        let mut rng = Rng::new(seed * 7919);
        let cfg = small_cfg(&mut rng);
        eprintln!("seed {seed}: {cfg:?}");
        run(seed, cfg, 400);
    }
}

/// Emptying the sole leaf of two nodes must give each empty leaf a distinct
/// page id so `write_tree` and `load_tree` do not collide on `PageId(0)`.
#[test]
fn emptied_only_children_get_unique_page_ids() {
    let cfg = TreeConfig {
        leaf_size: 512,
        max_pivots: 4,
        min_pivots: 2,
        max_segments: 4,
        max_levels: 1,
        filter_bits: 8,
        merge_readahead: 4096,
        parallel: false,
    };
    let mut h = Harness::new(cfg);

    // Build two height-1 internal nodes under a height-2 root, each with a
    // single leaf child holding one key, plus a buffer segment so they stay
    // non-empty nodes.
    let make_single_child_node = |ctx: &Ctx, lo: &[u8], hi: Option<&[u8]>, k: &[u8]| -> Subtree {
        let leaf = Arc::new(DataPage::unwritten(page_from_entries(ctx.new_page_id(), [EntryRef::new(k, Some(b"val"))], 8)));
        let node = Node {
            height: 1,
            pivots: vec![Bytes::copy_from_slice(lo)],
            hi: hi.map(Bytes::copy_from_slice),
            children: vec![Subtree::Leaf(leaf)],
            pending: vec![0],
            levels: vec![Vec::new(); ctx.cfg.max_levels],
            ptr: OnceLock::new(),
        };
        Subtree::Node(Arc::new(node))
    };

    let left = make_single_child_node(&h.ctx(), b"", Some(b"m"), b"a");
    let right = make_single_child_node(&h.ctx(), b"m", None, b"z");
    let root = Node {
        height: 2,
        pivots: vec![Bytes::new(), Bytes::from_static(b"m")],
        hi: None,
        children: vec![left, right],
        pending: vec![0, 0],
        levels: vec![Vec::new(); h.cfg.max_levels],
        ptr: OnceLock::new(),
    };
    h.root = Some(Subtree::Node(Arc::new(root)));
    h.model.insert(b"a".to_vec(), b"val".to_vec());
    h.model.insert(b"z".to_vec(), b"val".to_vec());

    // Delete both keys and flush both subtrees down to their sole leaves,
    // exercising `replace_child` on `node.children.len() == 1` twice.
    let mut ops = BTreeMap::new();
    ops.insert(b"a".to_vec(), None);
    ops.insert(b"z".to_vec(), None);
    h.apply(&ops);
    // Keep pushing tombstones so both height-1 children flush their buffers
    // into their sole leaves and empty them.
    for i in 0..8 {
        let mut del = BTreeMap::new();
        del.insert(format!("a{i}").into_bytes(), None);
        del.insert(format!("z{i}").into_bytes(), None);
        h.apply(&del);
    }

    // Even before calling `write_tree`, directly exercise `replace_child` on
    // two 1-child nodes to verify unique non-zero IDs.
    let mut n1 = Node {
        height: 1,
        pivots: vec![Bytes::new()],
        hi: Some(Bytes::from_static(b"m")),
        children: vec![Subtree::Leaf(Arc::new(DataPage::unwritten(PageBuilder::new(h.ctx().new_page_id()).finish(0))))],
        pending: vec![0],
        levels: vec![Vec::new(); h.cfg.max_levels],
        ptr: OnceLock::new(),
    };
    let mut n2 = Node {
        height: 1,
        pivots: vec![Bytes::from_static(b"m")],
        hi: None,
        children: vec![Subtree::Leaf(Arc::new(DataPage::unwritten(PageBuilder::new(h.ctx().new_page_id()).finish(0))))],
        pending: vec![0],
        levels: vec![Vec::new(); h.cfg.max_levels],
        ptr: OnceLock::new(),
    };
    replace_child(&h.ctx(), &mut n1, 0, Vec::new());
    replace_child(&h.ctx(), &mut n2, 0, Vec::new());
    let id1 = match &n1.children[0] {
        Subtree::Leaf(p) => p.id(),
        Subtree::Node(_) => unreachable!(),
    };
    let id2 = match &n2.children[0] {
        Subtree::Leaf(p) => p.id(),
        Subtree::Node(_) => unreachable!(),
    };
    assert_ne!(id1, 0);
    assert_ne!(id2, 0);
    assert_ne!(id1, id2);
    let combined = Subtree::Node(Arc::new(Node {
        height: 2,
        pivots: vec![Bytes::new(), Bytes::from_static(b"m")],
        hi: None,
        children: vec![Subtree::Node(Arc::new(n1)), Subtree::Node(Arc::new(n2))],
        pending: vec![0, 0],
        levels: vec![Vec::new(); h.cfg.max_levels],
        ptr: OnceLock::new(),
    }));
    h.root = Some(combined);
    h.checkpoint_and_reload();
    check_invariants(&h.io, &h.cfg, h.root.as_ref().unwrap()).unwrap();
}

/// A leaf holding a single value larger than `2 * leaf_size` (e.g. when
/// `blob_threshold` is raised or disabled) is structurally valid and must
/// pass `check_invariants`.
#[test]
fn single_oversized_inline_value_passes_invariants() {
    let cfg = TreeConfig {
        leaf_size: 4 << 10,
        max_pivots: 4,
        min_pivots: 2,
        max_segments: 4,
        max_levels: 2,
        filter_bits: 8,
        merge_readahead: 4096,
        parallel: false,
    };
    let mut h = Harness::new(cfg);
    let mut ops = BTreeMap::new();
    // Larger than `2 * leaf_size + 2 * BLOCK_SIZE` (16 KiB).
    ops.insert(b"big".to_vec(), Some(vec![b'x'; 24 << 10]));
    h.apply(&ops);
    h.checkpoint_and_reload();
    check_invariants(&h.io, &h.cfg, h.root.as_ref().unwrap()).unwrap();
}
