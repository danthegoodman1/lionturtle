# Benchmarks

The **fsync** rows measure writes that wait for durability. Concurrent writers can share a sync. The **buffered** rows use the same workload with per-write sync disabled. These writes can return while log records are still in memory.

Set both `--sync-load 1` and `--sync 1` in `kvbench` to make the initial inserts and later writes synchronous, respectively. The paired buffered runs set both flags to 0. The JSON phase summaries report the requested `sync` mode. A read-only phase issues no user writes.

- [Synchronous writes](#synchronous-writes)
- [How the benchmarks run](#how-the-benchmarks-run)

The EC2 runs use an i7ie.6xlarge with 24 vCPUs, the C6 idle state disabled and one instance-store NVMe drive formatted with ext4. All results are from Linux.

## Synchronous writes

`write(.., true)` returns once its batch is durable. One writer takes the pending records and syncs them as a group. On Linux, when every earlier write is already durable, this takes a single direct `pwritev2` with `RWF_DSYNC`. Otherwise a write and an fsync cover the earlier data too. Each waiting writer checks that the durable offset covers its own record.

A sync writes whole 4 KiB blocks. The next sync continues any partially filled block. At low arrival rates a writer may have to sync an entire block for one small record. Under heavier load, more records can share the same write. The store reuses retired log segments. Preparing a new segment with `preallocate_log` moves the cost of allocating space to store open or to a background thread.

### Inserts and updates by durability

The table gives the median of three runs per mode on the i7ie.6xlarge with LZ4 and a 4 GiB memory cap. Unless noted, each record has an 8-byte key and a 120-byte value. Each value repeats its first half. The short runs insert 131,072 records and update as many in the first log segment. Preallocation prepares that segment before the timed inserts. The 128-writer test uses 32,768 records with 1,000-byte values.

The 3M-record runs cross multiple segments, complete outstanding checkpoints before the updates and issue 3M updates. The fixed-rate runs schedule 262,144 updates at 100,000/s after 131,072 inserts. These two tests use a 1 GiB cache. The rest use 256 MiB.

| Operation | Writers | Mode | Thousand ops/s | p50 (µs) | p99 (µs) | p99.9 (µs) | Bytes written per user byte |
|---|--:|---|--:|--:|--:|--:|--:|
| Insert, fresh log | 16 | fsync | 102.4 | 139.8 | 321.0 | 469.0 | 5.18 |
|  |  | Buffered | 1,705.7 | 7.5 | 24.2 | 178.2 | 1.19 |
| Update, fresh log | 16 | fsync | 102.6 | 138.1 | 321.0 | 454.4 | 5.19 |
|  |  | Buffered | 1,788.8 | 7.4 | 18.4 | 34.4 | 1.25 |
| Insert, fresh log | 64 | fsync | 169.4 | 371.4 | 484.1 | 634.4 | 2.22 |
|  |  | Buffered | 1,549.5 | 11.4 | 279.6 | 618.5 | 1.19 |
| Update, fresh log | 64 | fsync | 168.1 | 370.9 | 477.7 | 574.0 | 2.23 |
|  |  | Buffered | 1,539.0 | 11.6 | 200.6 | 439.3 | 1.25 |
| Insert, preallocated log | 64 | fsync | 385.2 | 159.9 | 304.4 | 577.5 | 4.80 |
|  |  | Buffered | 1,559.3 | 11.2 | 290.8 | 611.8 | 3.57 |
| Update, preallocated log | 64 | fsync | 378.8 | 159.1 | 288.2 | 459.0 | 4.81 |
|  |  | Buffered | 1,527.4 | 14.5 | 199.3 | 551.9 | 3.63 |
| Insert, 3M records | 64 | fsync | 210.3 | 355.3 | 478.5 | 594.4 | 3.46 |
|  |  | Buffered | 1,673.1 | 12.1 | 268.8 | 732.2 | 2.41 |
| Update, after checkpoint | 64 | fsync | 400.9 | 157.3 | 277.2 | 380.4 | 2.70 |
|  |  | Buffered | 1,720.1 | 20.9 | 207.4 | 562.7 | 1.50 |
| Update, 100k/s offered | 64 | fsync | 99.8 | 137.8 | 509.9 | 8,683.5 | 5.70 |
|  |  | Buffered | 99.8 | 6.8 | 18.6 | 4,595.7 | 1.22 |
| Update, 1,000-byte values | 128 | fsync | 218.5 | 461.3 | 1,217.5 | 4,218.9 | 1.10 |
|  |  | Buffered | 609.0 | 32.5 | 856.1 | 5,521.4 | 1.02 |

At low arrival rates, fewer writers share each sync, so rewriting a partial block costs more per record. With preallocation enabled, background writes that prepare the next segment count toward the measured disk traffic. A buffered phase can leave work for the next phase or for close.

On a workstation with a write-back NVMe drive under ext4, 64 writers sustained 8.0k durable inserts/s and 8.0k durable updates/s. Update p50 was 8.03 ms and p99 was 10.12 ms. These are medians of six fresh-log runs with 49,152 inserts, 49,152 updates and a 256 MiB cache.

The commands below run the fsync rows. Set `mode=0` and rerun the commands that follow it for the paired buffered rows.

```console
cargo build --locked --release -p kvbench --bin kvbench
k=./target/release/kvbench
mode=1
opts="--phases load,w --sync-load $mode --sync $mode --compression lz4 --compression-ratio 0.5"
run="systemd-run --user --scope -p MemoryMax=4G -p MemorySwapMax=0"
for threads in 16 64; do
  $run "$k" --dir /mnt/data/bench-short --threads "$threads" --cache-mb 256 --records 131072 --ops 131072 $opts
done
$run "$k" --dir /mnt/data/bench-pre --threads 64 --cache-mb 256 --records 131072 --ops 131072 --preallocate-log 1 $opts
$run "$k" --dir /mnt/data/bench-128 --threads 128 --cache-mb 256 --records 32768 --ops 32768 --value-size 1000 $opts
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

- **Durability.** In fsync mode, lionturtle calls `Db::write` with `sync = true`. RocksDB sets `WriteOptions::set_sync(true)`. fjall calls `persist(SyncData)` after each insert or update. In buffered mode, none of the engines requests a sync per operation. lionturtle reuses retired log segments. The RocksDB runs use its default log policy unless marked as recycled.
- **Storage.** The EC2 NVMe drive reports a write-through cache. The workstation drive under ext4 has a volatile write cache, so Linux must also flush the cache on sync. Run on a quiet drive and trim it before each full run.
- **Memory.** Where a memory cap is listed, it covers the benchmark process and page cache. All three embedded engines use 128 MiB memtables. RocksDB runs with jemalloc. lionturtle and fjall run with mimalloc. kvbench disables transparent huge pages for its process.
- **Workload.** Each client normally starts its next operation when the last one returns. At a fixed `--rate`, kvbench counts latency from the scheduled start of each operation, including any time spent waiting in line. Keys use a scrambled Zipfian distribution unless the test specifies uniform access.
- **Measurements.** Each phase emits a JSON line with operations per second in thousands, latency percentiles by operation, process I/O, memory use and disk space. Write amplification divides the change in `write_bytes` in `/proc/self/io` by the bytes of keys and values written by clients. It includes partial blocks, log growth and background writes. It excludes work internal to the SSD. With `--settle 1`, load I/O includes the final checkpoint or compaction, while load throughput excludes the wait for it.
