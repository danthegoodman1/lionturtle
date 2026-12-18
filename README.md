# lionturtle

[![crates.io](https://img.shields.io/crates/v/lionturtle.svg)](https://crates.io/crates/lionturtle)
[![docs.rs](https://img.shields.io/docsrs/lionturtle)](https://docs.rs/lionturtle)
[![CI](https://github.com/danthegoodman1/lionturtle/actions/workflows/ci.yml/badge.svg)](https://github.com/danthegoodman1/lionturtle/actions/workflows/ci.yml)

lionturtle is an embedded key-value store in Rust for Linux and for macOS on Apple silicon. It is a modified version of [TurtleKV](https://github.com/mathworks/turtle_kv) ([paper](https://arxiv.org/abs/2509.10714)): it keeps TurtleKV's TurtleTree, paces its background I/O after [SILK](https://www.usenix.org/conference/atc19/presentation/balmau), and borrows group commit and log recycling from LSM stores such as RocksDB, to keep tail latency low and throughput high.

The TurtleTree is a Bε-tree that merges each full memtable into the tree as one checkpoint. Its nodes buffer several checkpoints before data reaches the leaves. [DESIGN.md](DESIGN.md#differences-from-the-c-turtlekv) describes how it differs from the C++ TurtleKV.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/latency-dark.png">
  <img src="docs/images/latency-light.png" alt="YCSB with 50 million records, 16 clients and synchronous writes. The chart shows p99 to p99.9 latency for lionturtle, RocksDB and fjall. The benchmark guide lists each percentile and its paired buffered result.">
</picture>

## Features

**Shared syncs.** Synchronous writers share log writes and fsyncs. Each waits until its own record is durable. The store overwrites retired log segments and can [preallocate](#configuration) new ones.

**Paced checkpoints.** Each checkpoint spreads its I/O over the time available before writers would have to wait. Keys overwritten within the same checkpoint need only one entry in the tree.

**Atomic batches.** Recovery keeps all or none of a batch. Readers see the same guarantee. Writers can commit independently while earlier batches are still in flight.

**Snapshots.** `Db::snapshot` returns a handle that any number of reads and iterators can share, and every read through it sees the same batches. Each iterator is a snapshot too.

**Range deletes.** `delete_range` and `delete_prefix` remove a range of keys in one operation. Reads honor the deletion immediately. The next checkpoint drops the subtrees inside the range and leaves no range tombstone behind.

**Large values written once.** By default, a writer stores values of 32 KiB or more in separate slots. The tree and log hold a 21-byte pointer to each value. The store frees the slot when no reader or checkpoint needs it.

**Live backups.** [Back up](BACKUPS.md) a consistent checkpoint to an archive or a directory that opens as a store. Writes continue during the copy. The backup verifies checksums and reads at a configurable rate of 256 MiB/s by default.

**One knob trades memory for write cost.** Checkpoint distance χ sets the memtable size. A larger memtable absorbs more overwrites per checkpoint and writes fewer pages.

**Compression.** By default, lionturtle sizes data blocks to fit in one 4 KiB page after LZ4 compression. It stores data uncompressed when compression would save no pages.

**Checked by deterministic simulation.** Each VOPR seed runs a random store configuration through crashes, torn writes, read errors and bit flips on a simulated disk, and checks every answer and every recovery against a model. A failing seed replays exactly.

## Performance

**Fsync** means that each write waits for durability before returning. **Buffered** writes can return before they are durable. The paired runs use the same mode for the load and the updates. These measurements used an EC2 i7ie.6xlarge with 24 vCPUs and one NVMe instance-store drive. [BENCHMARKS.md](BENCHMARKS.md) gives the full results, machine settings and commands.

### Durable writes under load

With 128 clients and synchronous writes, lionturtle sustained **255.4k ops/s** and wrote **8.12 bytes per user byte**. RocksDB sustained 202.4k ops/s and wrote 11.99 bytes per user byte. Each engine served a 50/50 mix of reads and updates on 20M records of about 1 KB under a 3 GiB memory cap. Each closed-loop run issued 140M operations. The lionturtle rows below average two closed-loop runs per mode and give the first five-minute run at 150k ops/s. RocksDB ran once in closed loop.

| Schedule | Mode | Thousand ops/s | Read p99 | Read p99.9 | Update p99 | Update p99.9 | Bytes written per user byte |
|---|---|--:|--:|--:|--:|--:|--:|
| Closed loop | fsync | 255.4 | 487 µs | 831 µs | 878 µs | 2.34 ms | 8.12 |
|  | Buffered | 248.0 | 696 µs | 1.07 ms | 19 µs | 971 µs | 8.06 |
| 150k/s offered | fsync | 150.0 | 304 µs | 3.31 ms | 369 µs | 3.31 ms | 8.85 |
|  | Buffered | 150.0 | 303 µs | 3.02 ms | 33 µs | 2.87 ms | 8.23 |

At fixed arrival rates, latency includes time queued behind earlier requests. The chart shows the first five-minute run per rate with synchronous writes. The [full results](BENCHMARKS.md#durable-writes-under-load) include a second pass at 118k and 150k ops/s. ScyllaDB's measurements come from an earlier single-node run with a batch-mode commitlog on the same instance type.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/durable-dark.png">
  <img src="docs/images/durable-light.png" alt="Read and update p99 and p99.9 at four offered rates with 128 clients and durable updates. The table below shows 70k and 150k ops/s.">
</picture>

| Offered ops/s | Engine | Read p99 | Read p99.9 | Update p99 | Update p99.9 | Write amplification |
|---|---|--:|--:|--:|--:|--:|
| 70k | lionturtle | 0.22 ms | 0.88 ms | 0.23 ms | 0.80 ms | 10.71 |
|  | RocksDB | 2.7 ms | 9.1 ms | 4.9 ms | 11.6 ms | 11.00 |
|  | ScyllaDB | 9.3 ms | 31 ms | 9.3 ms | 30 ms | — |
| 150k | lionturtle | 0.30 ms | 3.3 ms | 0.37 ms | 3.3 ms | 8.85 |
|  | RocksDB | 1,314 ms | 1,602 ms | 1,316 ms | 1,603 ms | 11.39 |

At 11k ops/s, lionturtle wrote 12.66 bytes per user byte and RocksDB wrote 7.90. In the closed-loop fsync runs, the slowest update took 791 ms for lionturtle and 87 ms for RocksDB. Peak RSS was 2.85 GB and 1.69 GB respectively.

### YCSB at 50M records

The charts show synchronous writes. The tables pair them with buffered runs. Workload C is read-only and inherits the store built by the preceding phases. All three engines use LZ4, 16 clients and a 4 GiB memory cap including page cache. Each 128-byte record has an 8-byte key and a value made of 60 random bytes repeated twice. Throughput is the mean of two complete runs per mode.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/ycsb-dark.png">
  <img src="docs/images/ycsb-light.png" alt="Throughput with synchronous writes, in thousands of operations per second. The table below gives all six workloads for lionturtle, RocksDB and fjall.">
</picture>

| Workload (thousand ops/s) | Mode | lionturtle | RocksDB | fjall |
|---|---|--:|--:|--:|
| Load (inserts) | fsync | 187.5 | 63.7 | 13.6 |
|  | Buffered | 1,665.1 | 1,028.1 | 384.7 |
| A (50% reads, 50% updates) | fsync | 330.5 | 130.1 | 26.3 |
|  | Buffered | 1,481.9 | 1,258.1 | 535.9 |
| B (95% reads, 5% updates) | fsync | 1,175.2 | 648.1 | 235.1 |
|  | Buffered | 1,424.4 | 1,308.5 | 1,087.9 |
| C (100% reads) | fsync | 1,605.6 | 1,335.4 | 1,150.7 |
|  | Buffered | 1,538.7 | 1,362.1 | 1,106.8 |
| E (95% scans, 5% inserts) | fsync | 205.7 | 172.9 | 45.2 |
|  | Buffered | 246.7 | 232.0 | 44.1 |
| F (50% reads, 50% read-modify-writes) | fsync | 299.0 | 109.7 | 26.2 |
|  | Buffered | 965.7 | 883.2 | 580.2 |

Write amplification counts the storage bytes written per byte of keys and values. The whole-run figures include all six phases. [The benchmark guide](BENCHMARKS.md#ycsb-at-50m-records) gives latency percentiles and write amplification by workload, plus runs with no compression.

| Bytes written per user byte | Mode | lionturtle | RocksDB | fjall |
|---|---|--:|--:|--:|
| Load | fsync | 8.03 | 7.40 | 37.09 |
|  | Buffered | 3.95 | 4.48 | 5.05 |
| Whole run | fsync | 8.10 | 6.94 | 35.16 |
|  | Buffered | 3.36 | 3.87 | 4.36 |

### Log growth and reuse

With 64 writers, throughput depends on whether the log is growing or reusing space. The short run inserts 131,072 records and updates as many in the first segment. The longer run inserts 3M records, completes a checkpoint and then runs 3M updates. These are medians of three runs per mode with 128-byte records and LZ4.

| Updates, 64 writers | Mode | Updates/s | p50 | p99 | p99.9 | Bytes written per user byte |
|---|---|--:|--:|--:|--:|--:|
| Fresh log | fsync | 168,100 | 371 µs | 478 µs | 574 µs | 2.23 |
|  | Buffered | 1,539,000 | 12 µs | 201 µs | 439 µs | 1.25 |
| Preallocated log | fsync | 378,800 | 159 µs | 288 µs | 459 µs | 4.81 |
|  | Buffered | 1,527,400 | 15 µs | 199 µs | 552 µs | 3.63 |
| After checkpoint | fsync | 400,900 | 157 µs | 277 µs | 380 µs | 2.70 |
|  | Buffered | 1,720,100 | 21 µs | 207 µs | 563 µs | 1.50 |

The [synchronous write tests](BENCHMARKS.md#synchronous-writes) also cover fixed arrival rates and the cost of rewriting partially filled blocks. These measurements are from Linux. On macOS, lionturtle buffers file I/O and uses `F_FULLFSYNC` for durable writes.

## Quick start

`db.write(&ops, true)` waits for durability before returning, including when `ops` holds a single put. `db.put`, the delete helpers and `db.write(&ops, false)` buffer their writes. Use `db.sync()` to make all completed writes durable together.

```rust
use std::sync::Arc;
use lionturtle::storage::FsStorage;
use lionturtle::{BackupOptions, Db, Options, WriteOp};

let db = Db::open(Arc::new(FsStorage::new("data")?), Options::default())?;
db.put(b"apple", b"red")?;
// One log record: recovery keeps both ops or neither, and readers never see one without the other.
db.write(&[WriteOp::put(&b"banana"[..], &b"yellow"[..]), WriteOp::delete(&b"apple"[..])], true)?;
let value = db.get(b"banana")?;
let rows = db.scan(b"a", Some(b"c"), 100)?;
let mut it = db.iter(b"", None); // a snapshot as of this call
while let Some((key, value)) = it.next()? { /* ... */ }

// Reads through one snapshot agree with each other, whatever is written meanwhile.
let snap = db.snapshot();
let fruit = snap.prefix(b"b"); // keys starting with "b", ascending
let newest = snap.iter_rev(b"a", Some(b"c")); // [a, c), descending

// Every key in [a, c), at a cost that does not depend on how many there are.
db.delete_range(b"a", Some(b"c"))?;
db.delete_prefix(b"ch")?;
db.sync()?;

// A backup of every write so far, as an archive file; writes go on while it is copied.
let backup = db.backup(BackupOptions::default())?;
backup.archive_to(&FsStorage::new("backups")?, "data.backup")?;
// The archive restores into an empty directory, which then opens as a store.
let archive = std::fs::File::open("backups/data.backup")?;
lionturtle::backup::restore(archive, Arc::new(FsStorage::new("restored")?))?;
```

```console
cargo run --release -p lionturtle --example quickstart
```

The API is `put`, `delete`, `delete_range`, `delete_prefix`, `write` for batches, `get`, `scan`, `iter`, `iter_rev`, `prefix`, `prefix_rev`, `snapshot`, `sync`, `checkpoint`, `backup` and `stats`. A `Snapshot` offers the same reads. A `Backup` is a `std::io::Read` that yields an archive, `Backup::archive_to` writes the archive to a file, `Backup::copy_to` writes a store instead, and `backup::restore` and `backup::verify` read an archive back. A batch can hold range deletes among its puts and deletes, and its ops apply in order. Keys and range bounds run to 65,535 bytes and values to 16 MiB. A store that has taken a range delete, or written a value of `blob_threshold` bytes or more, opens only with lionturtle 0.7.0 or later.

## C and C++

The `lionturtle-c` crate builds lionturtle as a static and a shared library, `liblionturtle_c`, with a C header, [`lionturtle.h`](lionturtle-c/include/lionturtle.h), and a C++17 wrapper, [`lionturtle.hpp`](lionturtle-c/include/lionturtle.hpp). Each [GitHub release](https://github.com/danthegoodman1/lionturtle/releases) attaches both libraries and headers for Linux x86_64, Linux arm64 and macOS arm64, or you can build them:

```console
cargo build --release -p lionturtle-c   # target/release/liblionturtle_c.{a,so,dylib}
```

```cpp
#include "lionturtle.hpp"

lionturtle::Db db("data");
db.put("apple", "red");
lionturtle::Batch batch;
batch.put("banana", "yellow").erase("apple");
db.write(batch, /*sync=*/true);  // one atomic, durable write
if (auto v = db.get("banana")) std::cout << v->view() << "\n";
for (auto it = db.prefix("b"); it.next();) std::cout << it.key() << " " << it.value() << "\n";
```

```console
c++ -std=c++17 -Iinclude app.cpp lib/liblionturtle_c.a -lutil -lrt -lpthread -lm -ldl   # Linux
c++ -std=c++17 -Iinclude app.cpp lib/liblionturtle_c.a                                  # macOS
```

C functions return an `lt_status`, and the C++ wrapper throws `lionturtle::Error`. A `Db` and its snapshots serve any number of threads at once; use each iterator and batch from one thread at a time. Values come back without a copy: `lt_get` returns a handle to the store's bytes. Backups go to a directory or an archive file (`lt_backup_to_dir`, `lt_backup_to_file`, `lt_restore_from_file`, `lt_verify_backup_file`). `scan`, `stats` and backups to a stream are Rust-only.

## Configuration

`Options` and `TreeConfig` fields, with defaults:

| Field | Default | Effect |
|---|---|---|
| `checkpoint_distance` | 32 | Memtable size in leaf-sized batches (χ). Larger cuts write amplification and costs memory. |
| `cache_bytes` | 1 GiB | Block and page-image cache. A checkpoint keeps its newest quarter of this in unwritten pages, and applying waits once its unwritten pages pass half. |
| `memtable` | `BBTree` | Memtable implementation: `BBTree`, `SkipList`, or `BTree` |
| `max_frozen` | 2 | Frozen memtables allowed to await checkpointing before writers wait |
| `wal_buffer_bytes` | 1 MiB | Log bytes buffered before a write to the file |
| `merge_threads` | 8 | Threads for parallel merges and page writes; 0 uses the caller's rayon pool. Each adds reads in flight and holds memory. |
| `background` | true | Checkpoint on background threads; with false, callers drive `checkpoint_step` |
| `pace_checkpoints` | true | Spread each background checkpoint's I/O over three quarters of the time its memtable took to fill |
| `preallocate_log` | false | Write whole log segments of zeros ahead of the memtables that use them, so durable writes overwrite allocated space. Reused segments already do; this covers a new store's first three segments and writes them twice. Opening a new store writes the first before it returns. |
| `compression` | `Lz4` | `Lz4` sizes each data block to compress into one 4 KiB page and compresses it as its page is written, so a point read still reads one page. Cached blocks stay uncompressed, so only reads from disk decompress. While blocks would hold under an eighth more entries per page, pages are stored as with `None`, and one block in eight is compressed to tell when that changes. A store may switch either way between opens. lionturtle 0.4.0 and later read compressed pages; earlier versions report them as corrupt. |
| `blob_threshold` | 32 KiB | Values of at least this many bytes are stored apart from the tree, each in a blob of its own that its writer writes before logging, and the tree and the log hold a 21-byte pointer. Such a value reaches the drive once and its writers do not share the log, and a read of it reads its tree entry, then its blob. Each blob takes about 60 bytes of memory while the tree references it, and its slot is padded to 4 KiB. With `Lz4`, a blob is compressed whole when that saves an eighth. `usize::MAX` keeps every value in the tree. A store may change the threshold between opens. |
| `tree.leaf_size` | 4 MiB | Leaf and flush batch size |
| `tree.max_levels` | 4 | Buffer levels per node. More levels cut write amplification and slow reads. |
| `tree.filter_bits` | 12 | Bloom filter bits per key |
| `tree.max_pivots` | 64 | Pivots per node before it splits |

An allocator can stall a writer when it returns freed memory to the system. With mimalloc, `MIMALLOC_PURGE_DELAY=-1` keeps freed memory mapped. This trades resident memory for fewer stalls. The [single-writer benchmark](BENCHMARKS.md#one-writer-committing-batches) measures durable commit latency under both settings.

Under a memory cap that includes page cache, transparent huge pages in the heap can leave less room for file data. To disable them, set `MIMALLOC_ALLOW_THP=0` or call `prctl(PR_SET_THP_DISABLE, 1, 0, 0, 0)` at startup as kvbench does.

## Compared with RocksDB and fjall

| | lionturtle | RocksDB | fjall 3 |
|---|---|---|---|
| Structure | Bε-tree, checkpointed once per memtable | Leveled LSM tree | Leveled LSM tree |
| Atomic batches | To recovery and to readers | `WriteBatch` | Batches across keyspaces |
| Snapshots | Explicit handles; each iterator reads one | Explicit snapshots | Explicit snapshots |
| Transactions | None | Pessimistic and optimistic | Serializable single-writer; optimistic with conflict checks |
| Namespaces | One keyspace | Column families | Keyspaces |
| Iteration | Forward, reverse, prefix | Forward, reverse, prefix | Forward, reverse, prefix |
| Compression | LZ4 per block, on by default | Several codecs | LZ4 |
| Large values | Up to 16 MiB; from 32 KiB, one blob each, written once and freed without garbage collection | Inline or BlobDB | Inline or key-value separation |
| Backpressure | Writers wait while two frozen memtables await checkpoints | Slows and stops writes on L0 files and pending compaction | Delays writes as L0 runs pile up |

## Documentation

- [BACKUPS.md](BACKUPS.md): how to back up a live store, restore it and verify a backup, and what a backup costs the store while it runs.
- [BENCHMARKS.md](BENCHMARKS.md) covers throughput, latency and write amplification with synchronous and buffered writes.
- [DESIGN.md](DESIGN.md): the write path, the TurtleTree, reads and visibility; durability guarantees; how lionturtle differs from the C++ TurtleKV; and what the tests check.
- [RELEASING.md](RELEASING.md): how merges to `main` become crates.io releases.

## Development

```console
cargo test --release                                   # unit, model and threaded tests
cargo run --release --bin vopr -- --seeds 1000         # 1,000 simulation seeds from a random start
cargo run --release --bin vopr -- --seed 42 --verbose  # replay one seed
cargo run --release -p kvbench --features rocksdb -- --engine lionturtle --records 10000000 --sync-load 1 --sync 1
cargo run --release -p kvbench --bin indexbench        # bbtree vs skip list vs BTreeMap
cargo run --release --bin simperf                      # deterministic write amplification across χ
lionturtle-c/tests/run.sh                              # C and C++ API tests
cbindgen --config lionturtle-c/cbindgen.toml --crate lionturtle-c --output lionturtle-c/include/lionturtle.h
```

The last command regenerates the C header after a change to `lionturtle-c/src/lib.rs`. The README's charts come from the data in `docs/images/charts.html`; after editing it, `docs/images/render.sh` renders them again with headless Firefox and ImageMagick.

CI runs rustfmt, clippy with warnings as errors, the Rust, C and C++ tests on x86_64 and arm64 Linux and on Apple silicon macOS, a check that the C header matches the bindings, and 300 simulation seeds on every pull request, plus 10,000 seeds nightly. Each merge to `main` publishes a new version to crates.io and attaches the C libraries to its GitHub release.
