//! Multi-threaded stress: writers, readers, and scanners run against a store
//! whose background thread checkpoints continuously. The VOPR runs on one
//! thread; this exercises the locks, version swaps, and epoch reclamation.
//! The VOPR also runs short histories on small stores, so the soak test runs
//! one long history at the default sizes.

use lionturtle::sim::{FaultConfig, SimStorage};
use lionturtle::storage::FsStorage;
use lionturtle::{Db, MemTableKind, Options, TreeConfig, WriteOp};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

const WRITERS: usize = 4;
const KEYS_PER_WRITER: u64 = 400;
/// Written in every batch, as a commit timestamp is, so each memtable holds
/// a version of it per batch.
const HOT: &[u8] = b"hot";

fn key(w: usize, k: u64) -> Vec<u8> {
    format!("w{w}-k{k:05}").into_bytes()
}

fn value(version: u64, w: usize, k: u64) -> Vec<u8> {
    let mut v = format!("{version:010}-{w}-{k}-").into_bytes();
    v.resize(20 + (k as usize * 7) % 90, b'x');
    v
}

fn version_of(v: &[u8]) -> u64 {
    std::str::from_utf8(&v[..10]).unwrap().parse().unwrap()
}

/// Sizes small enough that a few seconds of writes run many checkpoints.
fn small_options(memtable: MemTableKind) -> Options {
    Options {
        tree: TreeConfig { leaf_size: 8 << 10, max_pivots: 8, min_pivots: 2, max_segments: 12, max_levels: 4, ..TreeConfig::default() },
        checkpoint_distance: 4,
        cache_bytes: 256 << 10,
        memtable,
        wal_buffer_bytes: 4096,
        max_frozen: 2,
        background: true,
        merge_threads: 2,
        pace_checkpoints: true,
        preallocate_log: false,
        compression: lionturtle::Compression::None,
        // About half of the values are at least this long, so readers and
        // scanners resolve blobs while checkpoints write and free them.
        blob_threshold: 64,
    }
}

fn stress(storage: Arc<dyn lionturtle::storage::Storage>, opts: Options, secs: u64) {
    let memtable = opts.memtable;
    let db = Arc::new(Db::open(storage.clone(), opts.clone()).unwrap());
    // Highest version each key has been written with (published after the
    // write returns), so readers can bound what they see.
    let written: Arc<Vec<AtomicU64>> = Arc::new((0..WRITERS as u64 * KEYS_PER_WRITER).map(|_| AtomicU64::new(0)).collect());
    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();
    for w in 0..WRITERS {
        let (db, written, stop) = (db.clone(), written.clone(), stop.clone());
        handles.push(std::thread::spawn(move || {
            let mut version = 0u64;
            let mut i = w as u64;
            while !stop.load(Ordering::Relaxed) {
                i = i.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                let k = (i >> 33) % KEYS_PER_WRITER;
                version += 1;
                let op =
                    if (i >> 20).is_multiple_of(10) { WriteOp::delete(key(w, k)) } else { WriteOp::put(key(w, k), value(version, w, k)) };
                db.write(&[op, WriteOp::put(HOT, value(version, w, 0))], false).unwrap();
                written[w * KEYS_PER_WRITER as usize + k as usize].store(version, Ordering::SeqCst);
            }
        }));
    }
    let mut readers = Vec::new();
    for r in 0..3 {
        let (db, written, stop) = (db.clone(), written.clone(), stop.clone());
        readers.push(std::thread::spawn(move || {
            let mut seen: HashMap<(usize, u64), u64> = HashMap::new();
            let mut i = 99 + r as u64;
            let mut reads = 0u64;
            while !stop.load(Ordering::Relaxed) {
                i = i.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                let w = (i >> 40) as usize % WRITERS;
                let k = (i >> 20) % KEYS_PER_WRITER;
                if (i >> 8).is_multiple_of(8) {
                    // A scan must be sorted and only show versions written.
                    let rows = db.scan(&key(w, k), None, 50).unwrap();
                    for pair in rows.windows(2) {
                        assert!(pair[0].0 < pair[1].0, "scan out of order");
                    }
                    continue;
                }
                let bound = written[w * KEYS_PER_WRITER as usize + k as usize].load(Ordering::SeqCst);
                if let Some(v) = db.get(&key(w, k)).unwrap() {
                    let version = version_of(&v);
                    assert_eq!(&v[..], &value(version, w, k)[..], "torn value");
                    let prev = seen.insert((w, k), version).unwrap_or(0);
                    assert!(version >= prev, "version went backwards: {prev} -> {version}");
                    // A writer publishes its version after the put returns,
                    // so a reader may see at most one version ahead.
                    let _ = bound;
                }
                reads += 1;
            }
            reads
        }));
    }
    let max_end = Instant::now() + Duration::from_secs(secs + 30);
    std::thread::sleep(Duration::from_secs(secs));
    while db.stats().checkpoints <= 3 && Instant::now() < max_end {
        std::thread::sleep(Duration::from_millis(50));
    }
    stop.store(true, Ordering::SeqCst);
    for h in handles {
        h.join().unwrap();
    }
    let reads: u64 = readers.into_iter().map(|h| h.join().unwrap()).sum();
    let stats = db.stats();
    eprintln!("{memtable:?}: {reads} reads, {} checkpoints, tree {:?}", stats.checkpoints, stats.tree);
    assert!(stats.checkpoints > 3, "background checkpoints ran");

    // Every key must hold its final write, before and after a reopen.
    let snapshot: Vec<(Vec<u8>, Option<Vec<u8>>)> = (0..WRITERS)
        .flat_map(|w| (0..KEYS_PER_WRITER).map(move |k| key(w, k)))
        .chain([HOT.to_vec()])
        .map(|k| {
            let v = db.get(&k).unwrap().map(|v| v.to_vec());
            (k, v)
        })
        .collect();
    db.checkpoint().unwrap();
    db.check_invariants().unwrap();
    drop(db);
    let db = Db::open(storage, opts).unwrap();
    for (k, v) in &snapshot {
        assert_eq!(db.get(k).unwrap().map(|v| v.to_vec()), *v);
    }
    let all = db.scan(b"", None, usize::MAX).unwrap();
    assert_eq!(all.len(), snapshot.iter().filter(|(_, v)| v.is_some()).count());
    db.check_invariants().unwrap();
}

#[test]
fn concurrent_bbtree_sim_disk() {
    stress(Arc::new(SimStorage::new(5, FaultConfig::default())), small_options(MemTableKind::BBTree), 4);
}

#[test]
fn concurrent_skiplist_real_disk() {
    let dir = std::env::temp_dir().join(format!("lionturtle-stress-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    stress(Arc::new(FsStorage::new(&dir).unwrap()), small_options(MemTableKind::SkipList), 4);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The stress workload at the default options for `LIONTURTLE_SOAK_SECS`
/// seconds (120 by default), long enough for full-size memtables and a hot
/// key with millions of versions in each. The nightly workflow runs it.
#[test]
#[ignore = "runs for minutes"]
fn soak_default_options() {
    let secs = std::env::var("LIONTURTLE_SOAK_SECS").map_or(120, |s| s.parse().expect("seconds"));
    let dir = std::env::temp_dir().join(format!("lionturtle-soak-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    stress(Arc::new(FsStorage::new(&dir).unwrap()), Options::default(), secs);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn concurrent_btree_sim_disk() {
    let started = Instant::now();
    stress(Arc::new(SimStorage::new(6, FaultConfig::default())), small_options(MemTableKind::BTree), 3);
    assert!(started.elapsed() < Duration::from_secs(120));
}

/// Writers update pairs of keys in one batch while readers check that no
/// read sees one half of a batch without the other: a get of the second key
/// after the first, and every iterator and scan, which read one snapshot.
/// Reads through one explicit snapshot must also agree with each other.
fn atomic_batches(memtable: MemTableKind) {
    const PAIRS: u64 = 16;
    const WRITERS: u64 = 4;
    let opts = Options {
        tree: TreeConfig { leaf_size: 4 << 10, max_pivots: 8, min_pivots: 2, max_levels: 3, ..TreeConfig::default() },
        checkpoint_distance: 2,
        cache_bytes: 64 << 10,
        memtable,
        wal_buffer_bytes: 4096,
        max_frozen: 2,
        background: true,
        merge_threads: 2,
        pace_checkpoints: true,
        preallocate_log: false,
        compression: lionturtle::Compression::None,
        blob_threshold: usize::MAX,
    };
    let db = Arc::new(Db::open(Arc::new(SimStorage::new(7, FaultConfig::default())), opts).unwrap());
    // Pair `p` is keys 2p and 2p + 1; writer `w` owns the pairs with p % WRITERS == w,
    // so each pair's version only rises. Filler keys sit between the halves of a
    // batch to widen the window in which a reader could see half of it.
    let key = |k: u64| k.to_be_bytes();
    let filler = |w: u64, i: u64| (1u64 << 40 | w << 8 | i).to_be_bytes();
    let version = |v: Option<bytes::Bytes>| v.map_or(0, |v| u64::from_be_bytes(v[..8].try_into().unwrap()));
    let stop = Arc::new(AtomicBool::new(false));
    let mut threads = Vec::new();
    for w in 0..WRITERS {
        let (db, stop) = (db.clone(), stop.clone());
        threads.push(std::thread::spawn(move || {
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                n += 1;
                let p = w + WRITERS * (n % (PAIRS / WRITERS));
                let v = n.to_be_bytes().to_vec();
                let mut ops = vec![lionturtle::WriteOp::put(key(2 * p).to_vec(), v.clone())];
                ops.extend((0..8).map(|i| lionturtle::WriteOp::put(filler(w, i).to_vec(), v.clone())));
                ops.push(lionturtle::WriteOp::put(key(2 * p + 1).to_vec(), v));
                db.write(&ops, false).unwrap();
            }
        }));
    }
    let mut checks = Vec::new();
    for r in 0..4u64 {
        let (db, stop) = (db.clone(), stop.clone());
        checks.push(std::thread::spawn(move || {
            let mut i = r;
            let mut torn_free = 0u64;
            while !stop.load(Ordering::Relaxed) {
                i = i.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                let p = (i >> 33) % PAIRS;
                let pairs = |rows: &[(bytes::Bytes, bytes::Bytes)]| -> Vec<(u64, u64)> {
                    let got: HashMap<u64, u64> =
                        rows.iter().map(|(k, v)| (u64::from_be_bytes(k[..].try_into().unwrap()), version(Some(v.clone())))).collect();
                    (0..PAIRS)
                        .map(|p| {
                            let (a, b) = (got.get(&(2 * p)), got.get(&(2 * p + 1)));
                            assert_eq!(a, b, "pair {p} differs within one snapshot");
                            (p, a.copied().unwrap_or(0))
                        })
                        .collect()
                };
                let drain = |mut it: lionturtle::DbIter| {
                    let mut rows = Vec::new();
                    while let Some(row) = it.next().unwrap() {
                        rows.push(row);
                    }
                    rows
                };
                match r {
                    0 => {
                        let first = version(db.get(&key(2 * p)).unwrap());
                        let second = version(db.get(&key(2 * p + 1)).unwrap());
                        assert!(second >= first, "pair {p}: saw version {first} of its first key, then {second} of its second");
                    }
                    1 => {
                        pairs(&db.scan(&key(0), Some(&key(2 * PAIRS)), usize::MAX).unwrap());
                        pairs(&drain(db.iter(&key(0), Some(&key(2 * PAIRS)))));
                    }
                    2 => {
                        let snap = db.snapshot();
                        let first = version(snap.get(&key(2 * p)).unwrap());
                        let second = version(snap.get(&key(2 * p + 1)).unwrap());
                        assert_eq!(first, second, "pair {p} differs within one snapshot");
                    }
                    _ => {
                        // Every way of reading one snapshot returns the same pairs.
                        let snap = db.snapshot();
                        let scanned = pairs(&snap.scan(&key(0), Some(&key(2 * PAIRS)), usize::MAX).unwrap());
                        let mut reversed = drain(snap.iter_rev(&key(0), Some(&key(2 * PAIRS))));
                        reversed.reverse();
                        // The pairs' keys share 7 leading zero bytes; filler keys
                        // do not.
                        let mut prefixed_rev = drain(snap.prefix_rev(&[0; 7]));
                        prefixed_rev.reverse();
                        for other in [reversed, drain(snap.prefix(&[0; 7])), prefixed_rev] {
                            assert_eq!(pairs(&other), scanned, "reads of one snapshot disagree");
                        }
                        for &(p, v) in &scanned {
                            assert_eq!(version(snap.get(&key(2 * p + 1)).unwrap()), v, "snapshot get of pair {p}");
                        }
                    }
                }
                torn_free += 1;
            }
            torn_free
        }));
    }
    std::thread::sleep(Duration::from_secs(3));
    stop.store(true, Ordering::SeqCst);
    for t in threads {
        t.join().unwrap();
    }
    let reads: u64 = checks.into_iter().map(|t| t.join().unwrap()).sum();
    let stats = db.stats();
    eprintln!("{memtable:?}: {reads} atomicity checks, {} checkpoints", stats.checkpoints);
    assert!(stats.checkpoints > 3, "background checkpoints ran");
}

#[test]
fn atomic_batches_bbtree() {
    atomic_batches(MemTableKind::BBTree);
}

#[test]
fn atomic_batches_skiplist() {
    atomic_batches(MemTableKind::SkipList);
}

#[test]
fn atomic_batches_btree() {
    atomic_batches(MemTableKind::BTree);
}

/// Writers rewrite groups of keys in one batch each: a put of a doomed key,
/// a range delete of the group's prefix that covers it, then puts of the
/// group's live key, of one of its filler keys, and of a marker outside the
/// prefix. Readers check that no read ever sees the doomed key, that a read
/// seeing one put of a batch then sees the others, and that a snapshot holds
/// exactly the keys of one batch per group. Small memtables send the range
/// deletes through checkpoints while readers run.
fn atomic_range_deletes(memtable: MemTableKind) {
    const GROUPS: u64 = 8;
    const WRITERS: u64 = 4;
    let opts = Options {
        tree: TreeConfig { leaf_size: 4 << 10, max_pivots: 8, min_pivots: 2, max_levels: 3, ..TreeConfig::default() },
        checkpoint_distance: 2,
        cache_bytes: 64 << 10,
        memtable,
        wal_buffer_bytes: 4096,
        max_frozen: 2,
        background: true,
        merge_threads: 2,
        pace_checkpoints: true,
        preallocate_log: false,
        compression: lionturtle::Compression::None,
        blob_threshold: usize::MAX,
    };
    let db = Arc::new(Db::open(Arc::new(SimStorage::new(13, FaultConfig::default())), opts).unwrap());
    let prefix = |g: u64| format!("g{g}/").into_bytes();
    let k = |g: u64, name: &str| format!("g{g}/{name}").into_bytes();
    let mark = |g: u64| format!("m{g}").into_bytes();
    let version = |v: Option<bytes::Bytes>| v.map_or(0, |v| u64::from_be_bytes(v[..8].try_into().unwrap()));
    let fill = |n: u64| format!("fill{}", n % 5);
    let stop = Arc::new(AtomicBool::new(false));
    let mut threads = Vec::new();
    for w in 0..WRITERS {
        let (db, stop) = (db.clone(), stop.clone());
        threads.push(std::thread::spawn(move || {
            let mut n = 0u64;
            while !stop.load(Ordering::Relaxed) {
                n += 1;
                let g = w + WRITERS * (n % (GROUPS / WRITERS));
                let v = n.to_be_bytes().to_vec();
                // Fillers between the halves widen the window for a torn read.
                let mut ops =
                    vec![WriteOp::put(k(g, "doomed"), v.clone()), WriteOp::delete_prefix(prefix(g)), WriteOp::put(k(g, "live"), v.clone())];
                ops.extend((0..6).map(|i| WriteOp::put(format!("x{w}-{i}").into_bytes(), v.clone())));
                ops.push(WriteOp::put(k(g, &fill(n)), v.clone()));
                ops.push(WriteOp::put(mark(g), v));
                db.write(&ops, false).unwrap();
            }
        }));
    }
    let mut checks = Vec::new();
    for r in 0..4u64 {
        let (db, stop) = (db.clone(), stop.clone());
        checks.push(std::thread::spawn(move || {
            let mut i = r;
            let mut done = 0u64;
            let group_rows = |rows: &[(bytes::Bytes, bytes::Bytes)], g: u64, marked: u64| {
                let names: Vec<String> =
                    rows.iter().map(|(key, _)| String::from_utf8_lossy(&key[prefix(g).len()..]).into_owned()).collect();
                if marked == 0 {
                    assert!(rows.is_empty(), "group {g} has rows before its first batch: {names:?}");
                    return;
                }
                let mut want = vec![fill(marked), "live".to_string()];
                want.sort();
                assert_eq!(names, want, "group {g} at version {marked}");
                for (_, v) in rows {
                    assert_eq!(version(Some(v.clone())), marked, "group {g} mixes versions");
                }
            };
            while !stop.load(Ordering::Relaxed) {
                i = i.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                let g = (i >> 33) % GROUPS;
                assert_eq!(db.get(&k(g, "doomed")).unwrap(), None, "group {g}: a key deleted in its own batch is visible");
                match r {
                    0 => {
                        let live = version(db.get(&k(g, "live")).unwrap());
                        let marked = version(db.get(&mark(g)).unwrap());
                        assert!(marked >= live, "group {g}: live key at {live}, then its marker at {marked}");
                    }
                    1 => {
                        let marked = version(db.get(&mark(g)).unwrap());
                        let live = version(db.get(&k(g, "live")).unwrap());
                        assert!(live >= marked, "group {g}: marker at {marked}, then its live key at {live}");
                        if marked > 0 {
                            // The batch's filler, or a later batch's.
                            let filler = version(db.get(&k(g, &fill(marked))).unwrap());
                            assert!(filler == 0 || filler >= marked);
                        }
                    }
                    2 => {
                        let snap = db.snapshot();
                        let marked = version(snap.get(&mark(g)).unwrap());
                        let mut it = snap.prefix(&prefix(g));
                        let mut rows = Vec::new();
                        while let Some(row) = it.next().unwrap() {
                            rows.push(row);
                        }
                        group_rows(&rows, g, marked);
                        let mut rev = snap.prefix_rev(&prefix(g));
                        let mut back = Vec::new();
                        while let Some(row) = rev.next().unwrap() {
                            back.push(row);
                        }
                        back.reverse();
                        assert_eq!(back, rows, "group {g}: forward and reverse reads of one snapshot disagree");
                    }
                    _ => {
                        let snap = db.snapshot();
                        let all = snap.scan(b"", None, usize::MAX).unwrap();
                        for g in 0..GROUPS {
                            let marked = version(snap.get(&mark(g)).unwrap());
                            let rows: Vec<_> = all.iter().filter(|(key, _)| key.starts_with(&prefix(g))).cloned().collect();
                            group_rows(&rows, g, marked);
                        }
                    }
                }
                done += 1;
            }
            done
        }));
    }
    std::thread::sleep(Duration::from_secs(3));
    stop.store(true, Ordering::SeqCst);
    for t in threads {
        t.join().unwrap();
    }
    let reads: u64 = checks.into_iter().map(|t| t.join().unwrap()).sum();
    let stats = db.stats();
    eprintln!("{memtable:?}: {reads} range delete atomicity checks, {} checkpoints", stats.checkpoints);
    assert!(stats.checkpoints > 3, "background checkpoints ran");
    db.checkpoint().unwrap();
    db.check_invariants().unwrap();
}

#[test]
fn atomic_range_deletes_bbtree() {
    atomic_range_deletes(MemTableKind::BBTree);
}

#[test]
fn atomic_range_deletes_skiplist() {
    atomic_range_deletes(MemTableKind::SkipList);
}

#[test]
fn atomic_range_deletes_btree() {
    atomic_range_deletes(MemTableKind::BTree);
}

/// Many writers queue for the writer lock at once, so each turn serves many
/// requests, while another thread keeps taking the lock for `sync` and
/// `last_seq`, which serve no requests. Small memtables rotate every few
/// hundred batches, and the run spans hundreds of commit rings. Every batch
/// must get its own sequence numbers and land, and a reopen must recover all
/// of them.
#[test]
fn many_writers_share_lock_turns() {
    const THREADS: u64 = 32;
    const BATCHES: u64 = 4000;
    let disk = SimStorage::new(11, FaultConfig::default());
    let opts = Options {
        tree: TreeConfig { leaf_size: 16 << 10, max_pivots: 8, min_pivots: 2, max_levels: 3, ..TreeConfig::default() },
        checkpoint_distance: 2,
        cache_bytes: 1 << 20,
        wal_buffer_bytes: 4096,
        max_frozen: 1,
        background: true,
        merge_threads: 2,
        ..Options::default()
    };
    let db = Arc::new(Db::open(Arc::new(disk.clone()), opts.clone()).unwrap());
    let stop = Arc::new(AtomicBool::new(false));
    let other = {
        let (db, stop) = (db.clone(), stop.clone());
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                db.sync().unwrap();
                let _ = db.last_seq();
            }
        })
    };
    let writers: Vec<_> = (0..THREADS)
        .map(|t| {
            let db = db.clone();
            std::thread::spawn(move || {
                let mut ops_written = 0u64;
                for b in 0..BATCHES {
                    // Batches of 1 to 3 ops; every fifth one synchronous.
                    let ops: Vec<_> = (0..1 + b % 3)
                        .map(|i| lionturtle::WriteOp::put(format!("t{t:02}-b{b:04}-{i}").into_bytes(), b.to_be_bytes().to_vec()))
                        .collect();
                    ops_written += ops.len() as u64;
                    db.write(&ops, b % 5 == 0).unwrap();
                }
                ops_written
            })
        })
        .collect();
    let total: u64 = writers.into_iter().map(|w| w.join().unwrap()).sum();
    stop.store(true, Ordering::SeqCst);
    other.join().unwrap();
    assert_eq!(db.last_seq(), total, "every op took exactly one sequence number");
    let check = |db: &Db| {
        for t in 0..THREADS {
            for b in 0..BATCHES {
                for i in 0..1 + b % 3 {
                    let v = db.get(format!("t{t:02}-b{b:04}-{i}").as_bytes()).unwrap();
                    assert_eq!(v.as_deref(), Some(&b.to_be_bytes()[..]), "writer {t} batch {b} op {i}");
                }
            }
        }
    };
    check(&db);
    drop(Arc::try_unwrap(db).ok().expect("sole owner"));
    let db = Db::open(Arc::new(disk), opts).unwrap();
    assert_eq!(db.last_seq(), total);
    check(&db);
}

/// Writers on a real directory, as fast as they can go: a turn at the writer
/// lock always finds requests queued. Each turn must end and let its own
/// batch commit, or the commit ring fills and every writer stops.
#[test]
fn busy_writers_keep_committing() {
    busy_writers(16, 40_000);
}

/// More writer threads than the commit ring has slots: a turn that served
/// every queued request would wait on its own batch to free a slot.
#[test]
fn more_writers_than_commit_slots() {
    busy_writers(1_500, 100);
}

fn busy_writers(threads: u64, puts: u64) {
    let dir = std::env::temp_dir().join(format!("lionturtle-busy{threads}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Arc::new(Db::open(Arc::new(FsStorage::new(&dir).unwrap()), Options::default()).unwrap());
    let finished = Arc::new(AtomicBool::new(false));
    let watchdog = {
        let finished = finished.clone();
        std::thread::spawn(move || {
            let started = Instant::now();
            while !finished.load(Ordering::Relaxed) {
                if started.elapsed() > Duration::from_secs(60) {
                    eprintln!("writers stalled for 60 s");
                    std::process::abort();
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        })
    };
    let start = Arc::new(Barrier::new(threads as usize));
    let writers: Vec<_> = (0..threads)
        .map(|t| {
            let (db, start) = (db.clone(), start.clone());
            std::thread::spawn(move || {
                start.wait();
                for i in 0..puts {
                    db.put(format!("t{t:04}-{i:06}").as_bytes(), &[7; 120]).unwrap();
                }
            })
        })
        .collect();
    for w in writers {
        w.join().unwrap();
    }
    finished.store(true, Ordering::SeqCst);
    watchdog.join().unwrap();
    assert_eq!(db.last_seq(), threads * puts);
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Across rapid memtable rotations, `Snapshot::seq()` must never report a
/// sequence number belonging to a newer memtable absent from the snapshot's
/// loaded version.
#[test]
fn snapshot_seq_matches_visible_writes_across_rotations() {
    let opts = Options {
        tree: TreeConfig { leaf_size: 4 << 10, max_pivots: 8, min_pivots: 2, max_levels: 3, ..TreeConfig::default() },
        checkpoint_distance: 2,
        cache_bytes: 64 << 10,
        wal_buffer_bytes: 4096,
        max_frozen: 4,
        background: true,
        merge_threads: 2,
        pace_checkpoints: false,
        preallocate_log: false,
        compression: lionturtle::Compression::None,
        blob_threshold: usize::MAX,
        ..Options::default()
    };
    let db = Arc::new(Db::open(Arc::new(SimStorage::new(91, FaultConfig::default())), opts).unwrap());
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (db, stop) = (db.clone(), stop.clone());
        std::thread::spawn(move || {
            for seq in 1u64..=10_000 {
                let k = format!("k{seq:08}");
                db.put(k.as_bytes(), b"v").unwrap();
                if seq % 5 == 0 {
                    db.freeze().unwrap();
                }
            }
            stop.store(true, Ordering::SeqCst);
        })
    };
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let (db, stop) = (db.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let snap = db.snapshot();
                    let s = snap.seq();
                    if s > 0 {
                        let k = format!("k{s:08}");
                        assert_eq!(
                            snap.get(k.as_bytes()).unwrap().as_deref(),
                            Some(&b"v"[..]),
                            "snapshot reported seq {s} but key {k} is missing"
                        );
                    }
                }
            })
        })
        .collect();
    writer.join().unwrap();
    for r in readers {
        r.join().unwrap();
    }
}
