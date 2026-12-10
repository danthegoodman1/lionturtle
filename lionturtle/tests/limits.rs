//! The largest key and value the store accepts, and what a write past them
//! does to its batch.

use lionturtle::sim::{FaultConfig, SimStorage};
use lionturtle::{Db, Error, Options, WriteOp};
use std::sync::Arc;

const MAX_KEY: usize = 65_535;
const MAX_VALUE: usize = 16 << 20;

/// A key of 65,535 bytes and a value of 16 MiB go in, survive a checkpoint
/// into the tree and a reopen; one byte more is an invalid argument.
#[test]
fn largest_key_and_value_round_trip() {
    let disk = SimStorage::new(1, FaultConfig::default());
    let db = Db::open(Arc::new(disk.clone()), Options::default()).unwrap();
    let key = vec![b'k'; MAX_KEY];
    let value = vec![b'v'; MAX_VALUE];
    db.put(&key, b"small").unwrap();
    db.put(b"big", &value).unwrap();
    assert!(matches!(db.put(&vec![b'k'; MAX_KEY + 1], b"x"), Err(Error::InvalidArgument(_))));
    assert!(matches!(db.put(b"big", &vec![b'v'; MAX_VALUE + 1]), Err(Error::InvalidArgument(_))));
    db.checkpoint().unwrap();
    drop(db);
    let db = Db::open(Arc::new(disk), Options::default()).unwrap();
    assert_eq!(db.get(&key).unwrap().as_deref(), Some(&b"small"[..]));
    assert_eq!(db.get(b"big").unwrap().map(|v| v.len()), Some(MAX_VALUE));
}

/// A batch with one op past a limit fails whole: none of its ops land, and
/// the store keeps taking writes.
#[test]
fn oversized_op_rejects_its_whole_batch() {
    let db = Db::open(Arc::new(SimStorage::new(2, FaultConfig::default())), Options::default()).unwrap();
    db.put(b"a", b"1").unwrap();
    let seq = db.last_seq();
    let batch = [WriteOp::put(&b"a"[..], &b"2"[..]), WriteOp::put(vec![b'k'; MAX_KEY + 1], &b"x"[..]), WriteOp::delete(&b"b"[..])];
    assert!(matches!(db.write(&batch, true), Err(Error::InvalidArgument(_))));
    assert_eq!(db.last_seq(), seq);
    assert_eq!(db.get(b"a").unwrap().as_deref(), Some(&b"1"[..]));
    assert!(!db.is_poisoned());
    db.put(b"a", b"3").unwrap();
    assert_eq!(db.get(b"a").unwrap().as_deref(), Some(&b"3"[..]));
}

/// Invalid `Options` and `TreeConfig` values fail closed with
/// `Error::InvalidArgument` before touching storage.
#[test]
fn invalid_options_rejected() {
    use lionturtle::TreeConfig;

    let cases = [
        Options { max_frozen: 0, ..Options::default() },
        Options { tree: TreeConfig { leaf_size: 0, ..TreeConfig::default() }, ..Options::default() },
        Options { tree: TreeConfig { leaf_size: 1 << 30, ..TreeConfig::default() }, ..Options::default() },
        Options { checkpoint_distance: u64::MAX, ..Options::default() },
        Options { tree: TreeConfig { max_levels: 0, ..TreeConfig::default() }, ..Options::default() },
        Options { tree: TreeConfig { min_pivots: 0, ..TreeConfig::default() }, ..Options::default() },
        Options { tree: TreeConfig { min_pivots: 4, max_pivots: 7, ..TreeConfig::default() }, ..Options::default() },
        Options { tree: TreeConfig { min_pivots: 1, max_pivots: 1, ..TreeConfig::default() }, ..Options::default() },
        Options { tree: TreeConfig { max_segments: 0, ..TreeConfig::default() }, ..Options::default() },
    ];
    for (i, opts) in cases.into_iter().enumerate() {
        let disk = Arc::new(SimStorage::new(10 + i as u64, FaultConfig::default()));
        let res = Db::open(disk.clone(), opts);
        assert!(matches!(res, Err(Error::InvalidArgument(_))), "case {i} should fail with InvalidArgument");
    }
}

/// A batch whose total encoded WAL record would overflow `u32` is rejected
/// with `Error::InvalidArgument` without touching the log or poisoning the store.
#[test]
fn oversized_wal_batch_rejected() {
    let opts = Options { blob_threshold: usize::MAX, background: false, ..Options::default() };
    let db = Db::open(Arc::new(SimStorage::new(3, FaultConfig::default())), opts).unwrap();
    // Share one 16 MiB `Bytes` allocation across 260 ops: > 4 GiB encoded WAL record.
    let val = bytes::Bytes::from(vec![b'v'; MAX_VALUE]);
    let batch: Vec<WriteOp> = (0..260).map(|i| WriteOp::put(format!("k{i:04}"), val.clone())).collect();
    assert!(matches!(db.write(&batch, true), Err(Error::InvalidArgument(_))));
    assert_eq!(db.last_seq(), 0);
    assert!(!db.is_poisoned());
    db.put(b"ok", b"1").unwrap();
    assert_eq!(db.get(b"ok").unwrap().as_deref(), Some(&b"1"[..]));
}
