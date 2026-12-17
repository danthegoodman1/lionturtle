# lionturtle

[![crates.io](https://img.shields.io/crates/v/lionturtle.svg)](https://crates.io/crates/lionturtle)
[![docs.rs](https://img.shields.io/docsrs/lionturtle)](https://docs.rs/lionturtle)
[![CI](https://github.com/danthegoodman1/lionturtle/actions/workflows/ci.yml/badge.svg)](https://github.com/danthegoodman1/lionturtle/actions/workflows/ci.yml)

lionturtle is an embedded key-value store in Rust for Linux and for macOS on Apple silicon. It is a modified version of [TurtleKV](https://github.com/mathworks/turtle_kv) ([paper](https://arxiv.org/abs/2509.10714)): it keeps TurtleKV's TurtleTree, paces its background I/O after [SILK](https://www.usenix.org/conference/atc19/presentation/balmau), and borrows group commit and log recycling from LSM stores such as RocksDB, to keep tail latency low and throughput high.

The TurtleTree is a Bε-tree that merges each full memtable into the tree as one checkpoint, and its nodes buffer several checkpoints before data reaches the leaves. On YCSB, lionturtle's update and insert p99.9 runs 6–37× below RocksDB's, and its read tails stay short while every write is durable. It also writes fewer bytes than RocksDB and fjall, and outpaces both on every workload measured (by 1.08–1.73× against RocksDB at 50M records with LZ4). [DESIGN.md](DESIGN.md#differences-from-the-c-turtlekv) lists where it departs from the C++ TurtleKV.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/latency-dark.png">
  <img src="docs/images/latency-light.png" alt="p99 to p99.9 latency for lionturtle, RocksDB and fjall on YCSB with 50M records of 128 bytes that compress by half, LZ4 on every engine and 16 client threads, on a log scale. Write p99.9: load 58 µs, 327 µs and 473 µs; A updates 15 µs, 435 µs and 345 µs; B updates 12 µs, 440 µs and 100 µs; E inserts 15 µs, 129 µs and 29 µs; F read-modify-writes 246 µs, 534 µs and 277 µs. Read p99.9: A 255 µs, 290 µs and 234 µs; B 162 µs, 156 µs and 221 µs; C 145 µs, 143 µs and 216 µs; E scans 402 µs, 415 µs and 7.6 ms; F 225 µs, 218 µs and 239 µs. lionturtle's update and insert p99.9 stays within 58 µs, 6 to 37 times below RocksDB's.">
</picture>

## Features

**Fewer bytes written.** A key overwritten within one checkpoint reaches disk once. Loading 50M records without compression wrote 5.8 bytes per user byte, against 7.7 for RocksDB and 8.6 for fjall.

**Short tails with durable writes.** Checkpoints pace their I/O after the [SILK](https://www.usenix.org/conference/atc19/presentation/balmau) paper: each gets only the bandwidth it needs to finish before writers would wait on it. With every update durable at 150k ops/s, read p99 was 0.32 ms against 22 ms for RocksDB.

**Short tails for buffered writes.** A write appends to a log buffer that stays resident between flushes. At 400M records with LZ4, update p99.9 on YCSB B was 45 µs against RocksDB's 526, and insert p99.9 on E 20 µs against 352 ([results](BENCHMARKS.md#ycsb-at-400m-records)).

**Shared syncs.** Synchronous writers share each log write and fsync, and the log writes over retired segments. On a drive with power-loss protection, a durable write costs one 4 KiB write: 25 µs on EC2 instance store.

**Atomic batches.** A batch survives a crash whole or not at all, and no reader sees half of one. Writers commit independently, so one slow insert delays no other writer.

**Snapshots.** `Db::snapshot` returns a handle that any number of reads and iterators can share, and every read through it sees the same batches. Each iterator is a snapshot too.

**Range deletes.** `delete_range` and `delete_prefix` remove every key in a range, at a cost that does not depend on how many keys it holds. Reads honor the range at once. The next checkpoint drops the subtrees inside it without reading them and leaves no range tombstone behind, so reads then pay nothing for it. On 4M records, dropping 100 of 1,000 tenants by prefix took that checkpoint 21 ms, wrote 0.8 MB and removed 22 of 230 leaves; deleting as many keys one by one took 44 ms, wrote 8.3 MB and removed none (`cargo run --release -p lionturtle --example range_deletes`).

**Large values written once.** A value of 32 KiB or more goes to a blob: a slot of its own that its writer compresses and writes before it logs a 21-byte pointer. Writers write their blobs side by side, the tree moves pointers, and an overwritten blob frees its slot at the next checkpoint while live values stay in place. On 16 GB of 1 MiB values with LZ4, lionturtle loaded 3.9 times as fast as RocksDB with BlobDB and wrote 0.51 bytes per user byte against 1.77 ([results](BENCHMARKS.md#large-values)).

**Live backups.** `Db::backup` copies one checkpoint's pages and blobs as they are stored, while writes go on: into an archive stream for a file, a pipe or an upload, or into a directory that opens as a store. A backup holds every write completed before it began, verifies each checksum as it copies, and reads at a set rate (256 MiB/s by default). On a store of 100M small rows serving 500,000 operations a second, a backup at that rate read 10.5 GB in 44 s and moved the read p99 of a typical second from 5 to 5.5 ms. Its archive restored in under 5 s, where streaming the same rows from a snapshot took 90 s to back up and 30 s to restore ([guide](BACKUPS.md), [results](BENCHMARKS.md#backups)).

**One knob trades memory for write cost.** Checkpoint distance χ sets the memtable size. A larger memtable absorbs more overwrites per checkpoint and writes fewer pages.

**Compression that reads one page per miss.** By default, each block holds about as many entries as compress into one 4 KiB page with LZ4, so a read that misses the cache still reads one aligned page, and data that compresses too little to save pages is stored as it is. On values that compress by half, LZ4 cut a 50M-record load's page writes by 41% and raised throughput on every YCSB workload after the load by 14–37% ([results](BENCHMARKS.md#ycsb-at-50m-records)).

**Checked by deterministic simulation.** Each VOPR seed runs a random store configuration through crashes, torn writes, read errors and bit flips on a simulated disk, and checks every answer and every recovery against a model. A failing seed replays exactly.

## Performance

These runs used an EC2 i7ie.6xlarge (24 vCPUs, one instance-store NVMe drive). [BENCHMARKS.md](BENCHMARKS.md) has every result, the setup, and the commands to reproduce them. Every benchmark ran on Linux. macOS has no O_DIRECT or RWF_DSYNC, so there lionturtle buffers its files and ends each durable write with `F_FULLFSYNC`, which flushes the drive's cache.

YCSB on 50M records of 128 bytes that compress by half, with LZ4 on every engine and 16 client threads under a 4 GB memory cap. Latency in µs, as p99 / p99.9:

| Operation | lionturtle | RocksDB | fjall |
|---|--:|--:|--:|
| Load: inserts | 22 / 58 | 27 / 327 | 288 / 473 |
| A: updates | 5 / 15 | 20 / 435 | 221 / 345 |
| B: updates | 4 / 12 | 13 / 440 | 21 / 100 |
| E: inserts | 7 / 15 | 18 / 129 | 18 / 29 |
| F: read-modify-writes | 114 / 246 | 122 / 534 | 168 / 277 |
| A: reads | 125 / 255 | 113 / 290 | 121 / 234 |
| B: reads | 103 / 162 | 111 / 156 | 128 / 221 |
| C: reads | 102 / 145 | 110 / 143 | 127 / 216 |
| E: scans | 287 / 402 | 331 / 415 | 6,533 / 7,617 |
| F: reads | 112 / 225 | 113 / 218 | 130 / 239 |

Throughput in the same runs: lionturtle led RocksDB by 1.08–1.73× on every workload, including scans. Without compression it led on every workload by 1.18–1.63×:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/ycsb-dark.png">
  <img src="docs/images/ycsb-light.png" alt="YCSB on 50M records of 128 bytes that compress by half, with LZ4 on every engine and 16 client threads, in thousand operations per second for lionturtle, RocksDB and fjall: load 1,758, 1,016 and 401; workload A 1,485, 1,225 and 561; B 1,515, 1,288 and 1,077; C 1,545, 1,330 and 1,120; E 240, 223 and 48; F 961, 858 and 590. lionturtle runs 1.08 to 1.73 times RocksDB's rate.">
</picture>

Durable writes: workload A on 20M records of 1 KB, with 128 client threads under a 3 GB memory cap, and every update durable before it returns. Each engine ran five minutes at each fixed rate. As the rate rises, RocksDB's deferred compaction pushes its p99 to 22 ms and its p99.9 to 46 ms, while lionturtle's p99 stays under 0.4 ms and its p99.9 under 3.5 ms:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/durable-dark.png">
  <img src="docs/images/durable-light.png" alt="p99 and p99.9 latency at 11k, 70k, 118k and 150k durable operations per second, on a log scale. Read p99: lionturtle 0.18, 0.22, 0.28 and 0.32 ms; RocksDB 0.20, 2.8, 12 and 22 ms; ScyllaDB 1.4 and 9.3 ms at 11k and 70k. Read p99.9: lionturtle 0.27, 0.73, 2.5 and 3.3 ms; RocksDB 0.43, 12, 24 and 46 ms; ScyllaDB 2.8 and 31 ms. Update p99: lionturtle 0.12, 0.23, 0.34 and 0.38 ms; RocksDB 0.41, 5.1, 13 and 23 ms; ScyllaDB 1.3 and 9.3 ms. Update p99.9: lionturtle 0.15, 0.68, 2.5 and 3.4 ms; RocksDB 3.4, 14, 26 and 47 ms; ScyllaDB 2.3 and 30 ms.">
</picture>

| Durable ops/s | Engine | Read p99 | Read p99.9 | Update p99 | Update p99.9 |
|---|---|--:|--:|--:|--:|
| 70k | lionturtle | 0.22 ms | 0.73 ms | 0.23 ms | 0.68 ms |
| | RocksDB | 2.8 ms | 12 ms | 5.1 ms | 14 ms |
| | ScyllaDB | 9.3 ms | 31 ms | 9.3 ms | 30 ms |
| 150k | lionturtle | 0.32 ms | 3.3 ms | 0.38 ms | 3.4 ms |
| | RocksDB | 22 ms | 46 ms | 23 ms | 47 ms |

ScyllaDB peaked at 130k–152k ops/s, so it has no 150k row. In closed loop over 9 minutes or more, sustained throughput was 257k ops/s for lionturtle, 207k for RocksDB and 88k for ScyllaDB.

Large values: 16 GB of values that LZ4 halves, stored as blobs by lionturtle and by RocksDB's BlobDB, with LZ4 on both and 16 client threads under a 4 GB memory cap. These ran twice each on a workstation with a consumer NVMe drive:

| | 1 MiB values: lionturtle | RocksDB BlobDB | 64 KiB values: lionturtle | RocksDB BlobDB |
|---|--:|--:|--:|--:|
| Load (inserts/s) | 3,849 | 993 | 26,520 | 11,079 |
| A: 50% read, 50% update (ops/s) | 6,421 | 2,060 | 56,172 | 19,014 |
| C: 100% read (ops/s) | 66,039 | 39,653 | 1,205,362 | 514,337 |
| E: 95% scan, 5% insert (ops/s) | 342 | 276 | 6,305 | 4,847 |
| Load: insert p99.9 (ms) | 30 | 127 | 17 | 4.2 |
| Load: bytes written per user byte | 0.51 | 1.77 | 0.58 | 1.89 |
| Disk after A (GB) | 8.8 | 17.9 | 11.0 | 15.4 |

lionturtle ran 1.2–3.9× RocksDB's rate on every workload. With A at a fixed rate, about half of what RocksDB reached in closed loop, update p99 was 3–5 ms against 63 ms–1 s at 1 MiB, and 9–10 ms against 15–325 ms at 64 KiB ([results](BENCHMARKS.md#large-values)).

### Trade-offs

- **Memory.** RSS runs about twice RocksDB's: 2.5 GB against 1.3 GB under 128 durable writers.
- **Writes at full load.** When merging falls behind, writers wait. In closed loop, the slowest durable update took 0.78 s against RocksDB's 116 ms, though update p99.9 was 4.7 ms against 15 ms.
- **Scans on larger trees.** A scan merges every buffer level on its path. At 50M records with LZ4, lionturtle now leads RocksDB by 8% with a median of 32 µs against 34; at 400M records (measured on v0.5.3 before the tournament-tree merger), its median was 58 µs against 49 while running E 11% faster with a p99.9 of 514 µs against 755.
- **Many narrow range deletes.** Until its checkpoint, each range delete adds to the reads that cross it. With 100,000 one-key range deletes waiting in memtables, a 50-entry scan took 13 µs on average against 4 µs, with p99 at 83 µs against 5, and a get 1.6 µs against 0.8. Point deletes of as many keys cost reads nothing extra and went 25 times faster, so a range delete pays off when it covers many keys.
- **Blob write tails in closed loop.** A writer writes its blob to the drive, and waits when a checkpoint's syncs have the drive flush its cache. Loading 64 KiB values flat out, insert p99.9 was 17 ms against 4 ms for RocksDB with BlobDB, whose writers copy into memory, though lionturtle loaded 2.4 times as fast with a lower median and maximum. At equal load its tails were the lower ones. On 1 MiB values under the memory cap, one run of A in two paused for 0.7 s, which put its update p99.9 at 246 ms against 112.
- **Read p99 under writes.** At 50M records with LZ4, read p99 on workload A was 125 µs against RocksDB's 113, though p99.9 was 255 µs against 290.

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

An allocator that returns freed memory to the system can stall the thread it does that on, and mimalloc does it on whichever thread allocates next. lionturtle keeps its memtables and log buffers out of the allocator, and its checkpoints still take their page buffers from it. With mimalloc's defaults, one thread committing 2,500 durable batches a second saw four to six commits a minute take 8 to 9 ms, spent returning memory its checkpoints had freed. With `MIMALLOC_PURGE_DELAY=-1`, which keeps freed memory mapped, the slowest commit of a minute took 1.4 ms. `cargo run --release --example lone_writer` reproduces both.

Under a memory cap that counts page cache, such as a container's, transparent huge pages in the application's heap leave less of the cap for the page cache that lionturtle reads through. mimalloc asks for them on its arenas. Set `MIMALLOC_ALLOW_THP=0`, or call `prctl(PR_SET_THP_DISABLE, 1, 0, 0, 0)` at startup, as kvbench does: on YCSB C at 50M records with LZ4 under a 4 GB cap, huge pages halved lionturtle's page cache and cost it 27% of its throughput.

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
- [BENCHMARKS.md](BENCHMARKS.md): every benchmark result, how each ran, and the commands to reproduce it.
- [DESIGN.md](DESIGN.md): the write path, the TurtleTree, reads and visibility; durability guarantees; how lionturtle differs from the C++ TurtleKV; and what the tests check.
- [RELEASING.md](RELEASING.md): how merges to `main` become crates.io releases.

## Development

```console
cargo test --release                                   # unit, model and threaded tests
cargo run --release --bin vopr -- --seeds 1000         # 1,000 simulation seeds from a random start
cargo run --release --bin vopr -- --seed 42 --verbose  # replay one seed
cargo run --release -p kvbench --features rocksdb -- --engine lionturtle --records 10000000
cargo run --release -p kvbench --bin indexbench        # bbtree vs skip list vs BTreeMap
cargo run --release --bin simperf                      # deterministic write amplification across χ
lionturtle-c/tests/run.sh                              # C and C++ API tests
cbindgen --config lionturtle-c/cbindgen.toml --crate lionturtle-c --output lionturtle-c/include/lionturtle.h
```

The last command regenerates the C header after a change to `lionturtle-c/src/lib.rs`. The README's charts come from the data in `docs/images/charts.html`; after editing it, `docs/images/render.sh` renders them again with headless Firefox and ImageMagick.

CI runs rustfmt, clippy with warnings as errors, the Rust, C and C++ tests on x86_64 and arm64 Linux and on Apple silicon macOS, a check that the C header matches the bindings, and 300 simulation seeds on every pull request, plus 10,000 seeds nightly. Each merge to `main` publishes a new version to crates.io and attaches the C libraries to its GitHub release.
