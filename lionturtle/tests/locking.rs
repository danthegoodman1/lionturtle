//! Exclusive store directory locking: prevents double-open and reopening
//! while a snapshot, iterator, or backup still holds the store's arenas.

use lionturtle::sim::{FaultConfig, SimStorage};
use lionturtle::storage::{FsStorage, Storage};
use lionturtle::{BackupOptions, Db, Error, Options};
use std::io::ErrorKind;
use std::sync::Arc;

fn assert_locked(res: lionturtle::Result<Db>) {
    match res {
        Err(Error::Io(e)) => assert_eq!(e.kind(), ErrorKind::WouldBlock, "unexpected Io error: {e}"),
        Err(other) => panic!("expected WouldBlock Io error, got {other:?}"),
        Ok(_) => panic!("expected Db::open to fail while store is locked"),
    }
}

fn check_locking(storage: Arc<dyn Storage>) {
    let opts = Options { background: false, ..Options::default() };
    let db = Db::open(storage.clone(), opts.clone()).unwrap();
    db.put(b"a", b"1").unwrap();
    db.checkpoint().unwrap();

    // Opening a second handle on the same storage must fail closed.
    assert_locked(Db::open(storage.clone(), opts.clone()));

    // A live Snapshot holds the lock even after Db drops.
    let snap = db.snapshot();
    drop(db);
    assert_locked(Db::open(storage.clone(), opts.clone()));
    assert_eq!(snap.get(b"a").unwrap().as_deref(), Some(&b"1"[..]));
    drop(snap);

    // Reopen succeeds once the Snapshot drops.
    let db = Db::open(storage.clone(), opts.clone()).unwrap();

    // A live DbIter holds the lock even after Db drops.
    let mut iter = db.iter(b"", None);
    drop(db);
    assert_locked(Db::open(storage.clone(), opts.clone()));
    assert_eq!(iter.next().unwrap().unwrap().0, &b"a"[..]);
    drop(iter);

    // Reopen succeeds once the DbIter drops.
    let db = Db::open(storage.clone(), opts.clone()).unwrap();

    // A live Backup holds the lock even after Db drops.
    let backup = db.backup(BackupOptions { rate_limit: None }).unwrap();
    drop(db);
    assert_locked(Db::open(storage.clone(), opts.clone()));
    assert_eq!(backup.info().seq, 1);
    drop(backup);

    // Reopen succeeds once the Backup drops.
    let db = Db::open(storage, opts).unwrap();
    assert_eq!(db.get(b"a").unwrap().as_deref(), Some(&b"1"[..]));
}

#[test]
fn sim_storage_enforces_exclusive_lock() {
    let sim = Arc::new(SimStorage::new(1, FaultConfig::default()));
    check_locking(sim.clone());

    // After a simulated crash, the lock is released and dropping the stale Db
    // afterwards must not unlock the newly opened Db.
    let opts = Options { background: false, ..Options::default() };
    let stale = Db::open(sim.clone(), opts.clone()).unwrap();
    sim.crash();
    let fresh = Db::open(sim.clone(), opts.clone()).unwrap();
    drop(stale);
    assert_locked(Db::open(sim.clone(), opts.clone()));
    drop(fresh);
    assert!(Db::open(sim, opts).is_ok());
}

#[test]
fn fs_storage_enforces_exclusive_lock() {
    let dir = std::env::temp_dir().join(format!("lionturtle-lock-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let storage = Arc::new(FsStorage::new(&dir).unwrap());
    check_locking(storage);

    // Opening via a second independent FsStorage pointing at the same directory
    // must also see the lock.
    let opts = Options { background: false, ..Options::default() };
    let db = Db::open(Arc::new(FsStorage::new(&dir).unwrap()), opts.clone()).unwrap();
    assert_locked(Db::open(Arc::new(FsStorage::new(&dir).unwrap()), opts.clone()));
    drop(db);
    assert!(Db::open(Arc::new(FsStorage::new(&dir).unwrap()), opts).is_ok());
    std::fs::remove_dir_all(&dir).unwrap();
}
