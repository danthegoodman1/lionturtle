# Benchmarks

Every reported write waits for durability. `kvbench` takes two independent flags. `--sync-load 1` makes the initial inserts synchronous and `--sync 1` does the same for writes in later phases. Use both flags to reproduce the embedded-engine results. Each JSON line includes the requested `sync` mode for that phase. Read-only phases issue no writes.

- [Synchronous writes](#synchronous-writes)
- [How the benchmarks run](#how-the-benchmarks-run)

The EC2 runs use an i7ie.6xlarge with 24 vCPUs, the C6 idle state disabled and one instance-store NVMe drive formatted with ext4. All results are from Linux.

## Synchronous writes

`write(.., true)` returns once its batch is durable. One writer takes the pending records and syncs them as a group. On Linux, when every earlier write is already durable, this takes a single direct `pwritev2` with `RWF_DSYNC`. Otherwise a write and an fsync cover the earlier data too. Each waiting writer checks that the durable offset covers its own record.

When writers arrive together and at least 1 ms passes between the last waiter and sync completion, the next group can collect writes for 150 µs from that completion. A lone writer or a fast sync leaves no such window.

Extending a log can cost a filesystem journal flush. When a durable write of up to 64 KiB including the partial block extends a nonempty file, it also zero-fills ahead to make that write 128 KiB. Only record bytes advance the log. This trades extra disk traffic for fewer extensions. The store overwrites existing space first in recycled or preallocated segments.

### Durable inserts and updates

Both the load and the updates use synchronous writes (`--sync-load 1 --sync 1`). These are medians of three runs on the i7ie.6xlarge with 128-byte records and LZ4. The short runs insert 131,072 records and update as many, all in the first segment. Preallocation prepares the file before the timed inserts. The 3M-record runs cross multiple segments and finish outstanding checkpoints before the updates. The fixed-rate test schedules 262,144 updates at 100,000/s after 131,072 inserts. The 3M and fixed-rate runs use a 1 GiB cache under a 4 GiB memory cap. The other runs use a 256 MiB cache.

| Phase | Writers | Thousand ops/s | p50 (µs) | p99 (µs) | p99.9 (µs) | Bytes written per user byte |
|---|--:|--:|--:|--:|--:|--:|
| Insert, fresh log | 16 | 235.1 | 61.8 | 268.0 | 334.6 | 6.40 |
| Update, fresh log | 16 | 236.0 | 61.3 | 267.3 | 335.1 | 6.39 |
| Insert, fresh log | 64 | 672.4 | 81.5 | 289.3 | 548.9 | 3.64 |
| Update, fresh log | 64 | 643.3 | 81.2 | 280.6 | 419.8 | 3.65 |
| Insert, preallocated | 64 | 395.8 | 155.9 | 294.1 | 462.6 | 4.80 |
| Update, preallocated | 64 | 391.2 | 153.7 | 290.6 | 441.1 | 4.80 |
| Insert, 3M records | 64 | 557.5 | 95.9 | 317.4 | 417.5 | 4.40 |
| Update, 3M records | 64 | 413.2 | 151.9 | 275.7 | 422.6 | 2.69 |
| Update at 100k/s, fresh log | 64 | 99.8 | 52.8 | 290.8 | 5,013.5 | 12.30 |

At 64 writers the fresh log takes 3.65 bytes of disk writes per user byte during updates. At a fixed rate the syncs cover fewer records, so padding and rewriting partial blocks cost more per record. The 100k/s run wrote 12.30 bytes per user byte. The short runs measure log growth, while the 3M runs also exercise checkpoints and reuse.

On a workstation with a write-back NVMe drive under ext4, 64 writers sustained 25.2k durable inserts/s and 26.0k durable updates/s. Update p50 was 2.15 ms and p99 was 4.31 ms. These are medians of three fresh-log runs with 16,384 inserts, 16,384 updates and a 256 MiB cache.

```console
cargo build --locked --release -p kvbench --bin kvbench
k=./target/release/kvbench
opts="--phases load,w --sync-load 1 --sync 1 --compression lz4 --compression-ratio 0.5"
for threads in 16 64; do
  "$k" --dir /mnt/data/bench-short --threads "$threads" --cache-mb 256 --records 131072 --ops 131072 $opts
done
"$k" --dir /mnt/data/bench-pre --threads 64 --cache-mb 256 --records 131072 --ops 131072 --preallocate-log 1 $opts
systemd-run --user --scope -p MemoryMax=4G -p MemorySwapMax=0 \
  "$k" --dir /mnt/data/bench-long --threads 64 --records 3000000 --ops 3000000 --settle 1 $opts
systemd-run --user --scope -p MemoryMax=4G -p MemorySwapMax=0 \
  "$k" --dir /mnt/data/bench-paced --threads 64 --records 131072 --ops 262144 --rate 100000 $opts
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
