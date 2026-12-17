# Benchmarks

Every reported write waits for durability. `kvbench` takes two independent flags. `--sync-load 1` makes the initial inserts synchronous and `--sync 1` does the same for writes in later phases. Use both flags to reproduce the embedded-engine results. Each JSON line includes the requested `sync` mode for that phase. Read-only phases issue no writes.

- [Synchronous writes](#synchronous-writes)
- [How the benchmarks run](#how-the-benchmarks-run)

The EC2 runs use an i7ie.6xlarge with 24 vCPUs, the C6 idle state disabled and one instance-store NVMe drive formatted with ext4. All results are from Linux.

## Synchronous writes

`write(.., true)` returns once its batch is durable. One writer takes the pending records and syncs them as a group. On Linux, when every earlier write is already durable, this takes a single direct `pwritev2` with `RWF_DSYNC`. Otherwise a write and an fsync cover the earlier data too. Each waiting writer checks that the durable offset covers its own record.

A sync writes whole 4 KiB blocks. The next sync continues any partially filled block. At low arrival rates a writer may have to sync an entire block for one small record. Under heavier load, more records can share the same write. The store reuses retired log segments. Preparing a new segment with `preallocate_log` moves the cost of allocating space to store open or to a background thread.

### Durable inserts and updates

Each row gives the median of three runs on the i7ie.6xlarge with 128-byte records and LZ4. Both the load and the updates use synchronous writes (`--sync-load 1 --sync 1`). The short runs insert 131,072 records and update as many, all in the first segment. Preallocation prepares the file before the timed inserts. The 3M-record runs cross multiple segments and finish outstanding checkpoints before the updates. The fixed-rate test schedules 262,144 updates at 100,000/s after 131,072 inserts. All of these EC2 runs have a 4 GiB memory cap. The 3M and fixed-rate runs use a 1 GiB cache. The other runs use a 256 MiB cache.

| Phase | Writers | Thousand ops/s | p50 (µs) | p99 (µs) | p99.9 (µs) | Bytes written per user byte |
|---|--:|--:|--:|--:|--:|--:|
| Insert, fresh log | 16 | 102.5 | 199.7 | 260.5 | 351.7 | 5.18 |
| Update, fresh log | 16 | 102.4 | 198.8 | 264.4 | 406.0 | 5.19 |
| Insert, fresh log | 64 | 169.2 | 372.5 | 486.4 | 632.3 | 2.22 |
| Update, fresh log | 64 | 167.2 | 373.2 | 479.7 | 592.9 | 2.23 |
| Insert, preallocated log | 64 | 391.0 | 157.8 | 303.9 | 643.6 | 4.79 |
| Update, preallocated log | 64 | 385.4 | 155.9 | 292.6 | 451.8 | 4.81 |
| Insert, 3M records | 64 | 211.5 | 354.3 | 475.4 | 594.9 | 3.45 |
| Update, after checkpoint | 64 | 403.9 | 155.9 | 273.9 | 373.5 | 2.69 |
| Update, 100k/s, fresh log | 64 | 99.8 | 135.4 | 493.8 | 7,970.8 | 5.75 |

The fresh-log runs fit in one memtable. At a fixed rate, syncs cover fewer records, so rewriting a partial block costs more per record. The 3M runs also exercise checkpoints and log reuse. With preallocation enabled, background writes that prepare the next segment count toward the measured disk traffic.

On a workstation with a write-back NVMe drive under ext4, 64 writers sustained 7.9k durable inserts/s and 7.9k durable updates/s. Update p50 was 8.03 ms and p99 was 11.43 ms. These are medians of six fresh-log runs with 49,152 inserts, 49,152 updates and a 256 MiB cache.

```console
cargo build --locked --release -p kvbench --bin kvbench
k=./target/release/kvbench
opts="--phases load,w --sync-load 1 --sync 1 --compression lz4 --compression-ratio 0.5"
run="systemd-run --user --scope -p MemoryMax=4G -p MemorySwapMax=0"
for threads in 16 64; do
  $run "$k" --dir /mnt/data/bench-short --threads "$threads" --cache-mb 256 --records 131072 --ops 131072 $opts
done
$run "$k" --dir /mnt/data/bench-pre --threads 64 --cache-mb 256 --records 131072 --ops 131072 --preallocate-log 1 $opts
$run "$k" --dir /mnt/data/bench-long --threads 64 --records 3000000 --ops 3000000 --settle 1 $opts
$run "$k" --dir /mnt/data/bench-paced --threads 64 --records 131072 --ops 262144 --rate 100000 $opts
```

### One writer committing batches

The `lone_writer` example models a metadata store. One client reads a key, then commits a durable batch of 257 operations, about 13 KB. The example measures each get and commit together and counts page faults. Each run lasts a minute with log preallocation enabled. A rate of zero runs the next batch as soon as the previous one returns.

```console
cargo build --locked --release -p lionturtle --example lone_writer
writer=./target/release/examples/lone_writer
MIMALLOC_PURGE_DELAY=-1 "$writer" /mnt/data/lone --preallocate 1 --rate 0
MIMALLOC_PURGE_DELAY=-1 "$writer" /mnt/data/lone --preallocate 1 --rate 2500
"$writer" /mnt/data/lone --preallocate 1 --rate 2500
```

## How the benchmarks run

- **Durability.** lionturtle calls `Db::write` with `sync = true`. RocksDB sets `WriteOptions::set_sync(true)`. fjall calls `persist(SyncData)` after each insert or update. lionturtle reuses retired log segments. The RocksDB runs use its default log policy unless marked as recycled.
- **Storage.** The EC2 NVMe drive reports a write-through cache. The workstation drive under ext4 has a volatile write cache, so Linux must also flush the cache on sync. Run on a quiet drive and trim it before each full run.
- **Memory.** Where a memory cap is listed, it covers the benchmark process and page cache. All three embedded engines use 128 MiB memtables. RocksDB runs with jemalloc. lionturtle and fjall run with mimalloc. kvbench disables transparent huge pages for its process.
- **Workload.** Each client normally starts its next operation when the last one returns. At a fixed `--rate`, kvbench counts latency from the scheduled start of each operation, including any time spent waiting in line. Keys use a scrambled Zipfian distribution unless the test specifies uniform access.
- **Measurements.** Each phase emits a JSON line with operations per second in thousands, latency percentiles by operation, process I/O, memory use and disk space. Write amplification divides disk bytes written by the bytes of keys and values written by clients. It includes the cost of partial blocks, log growth and background writes during the phase.
