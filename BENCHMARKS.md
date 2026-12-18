# Benchmarks

The **fsync** rows measure writes that wait for durability. Concurrent writers can share a sync. The **buffered** rows use the same workload with per-write sync disabled. These writes can return while log records are still in memory.

Set both `--sync-load 1` and `--sync 1` in `kvbench` to make the initial inserts and later writes synchronous, respectively. The paired buffered runs set both flags to 0. The JSON phase summaries report the requested `sync` mode. A read-only phase issues no user writes.

- [Durable writes under load](#durable-writes-under-load)
- [YCSB at 50M records](#ycsb-at-50m-records)
- [Synchronous writes](#synchronous-writes)
- [How the benchmarks run](#how-the-benchmarks-run)

The EC2 runs use an i7ie.6xlarge with 24 vCPUs, the C6 idle state disabled and one instance-store NVMe drive formatted with ext4. All results are from Linux. Use empty, dedicated data directories. The benchmark removes its data when it finishes unless `--keep 1` is set.

## Durable writes under load

128 clients run workload A with uniform keys, half reads and half updates. Each store holds 20M records with 8-byte keys and 1,000-byte values. The 3 GiB memory cap includes page cache, so most reads go to disk. The embedded engines use LZ4 with random values and a 256 MiB block cache. Each timed run starts from a copy of a settled store with the files evicted from page cache.

### Effect of fsync on lionturtle

In the closed-loop test, each client starts a new operation as soon as the last one returns. Each pass issues 140M operations. The table shows the mean throughput and mean of each percentile across two passes per mode. For the fixed rate, the table shows the first five-minute run in each mode. Latency includes time waiting behind earlier operations on the same client.

| Schedule | Mode | Thousand ops/s | Read p99 | Read p99.9 | Update p99 | Update p99.9 | Bytes written per user byte |
|---|---|--:|--:|--:|--:|--:|--:|
| Closed loop | fsync | 255.4 | 487 µs | 831 µs | 878 µs | 2.34 ms | 8.12 |
|  | Buffered | 248.0 | 696 µs | 1.07 ms | 19 µs | 971 µs | 8.06 |
| 150k/s offered | fsync | 150.0 | 304 µs | 3.31 ms | 369 µs | 3.31 ms | 8.85 |
|  | Buffered | 150.0 | 303 µs | 3.02 ms | 33 µs | 2.87 ms | 8.23 |

### Fixed arrival rates with durable writes

Every update waits for durability. Each rate runs for five minutes. The table shows the first run at each rate. The count of slow seconds covers the first 300 one-second intervals.

| Offered ops/s | Engine | Read p50 | Read p99 | Read p99.9 | Update p50 | Update p99 | Update p99.9 | Seconds with read p99 over 10 ms | Write amplification |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|
| 11k | lionturtle | 93 µs | 0.18 ms | 0.27 ms | 36 µs | 0.11 ms | 0.14 ms | 0 | 12.66 |
|  | RocksDB | 110 µs | 0.21 ms | 0.44 ms | 186 µs | 0.41 ms | 3.4 ms | 0 | 7.90 |
|  | ScyllaDB | 193 µs | 1.4 ms | 2.8 ms | 107 µs | 1.3 ms | 2.3 ms | 0 | — |
| 70k | lionturtle | 98 µs | 0.22 ms | 0.88 ms | 82 µs | 0.23 ms | 0.80 ms | 0 | 10.71 |
|  | RocksDB | 114 µs | 2.7 ms | 9.1 ms | 407 µs | 4.9 ms | 11.6 ms | 7 | 11.00 |
|  | ScyllaDB | 540 µs | 9.3 ms | 31 ms | 529 µs | 9.3 ms | 30 ms | 62 | — |
| 118k | lionturtle | 103 µs | 0.27 ms | 2.7 ms | 137 µs | 0.33 ms | 2.7 ms | 1 | 9.24 |
|  | RocksDB | 122 µs | 685 ms | 1,327 ms | 509 µs | 685 ms | 1,330 ms | 126 | 11.34 |
| 150k | lionturtle | 107 µs | 0.30 ms | 3.3 ms | 153 µs | 0.37 ms | 3.3 ms | 0 | 8.85 |
|  | RocksDB | 136 µs | 1,314 ms | 1,602 ms | 665 µs | 1,316 ms | 1,603 ms | 190 | 11.39 |

We repeated the two highest rates on the same machine. RocksDB's median read stayed below 140 µs at 150k ops/s, but requests queued up often enough for its read p99 to exceed a second in both runs. These tails depend on the offered rate and scheduling method.

| Offered ops/s | Engine | Read p99 | Read p99.9 | Update p99 | Update p99.9 | Seconds with read p99 over 10 ms | Write amplification |
|---|---|--:|--:|--:|--:|--:|--:|
| 118k | lionturtle | 0.27 ms | 2.7 ms | 0.33 ms | 2.7 ms | 0 | 9.08 |
|  | RocksDB | 422 ms | 1,397 ms | 421 ms | 1,400 ms | 126 | 11.44 |
| 150k | lionturtle | 0.32 ms | 3.5 ms | 0.38 ms | 3.5 ms | 0 | 8.88 |
|  | RocksDB | 1,150 ms | 1,571 ms | 1,152 ms | 1,573 ms | 220 | 11.47 |

### Sustained throughput with durable writes

In closed loop, a slow operation delays its client's next request. The embedded engines each ran 140M operations per pass. The lionturtle column averages two runs, including each run's percentiles, and gives the larger maximum latency and peak RSS. RocksDB ran once. ScyllaDB ran 90M operations.

| Closed loop, 128 clients | lionturtle | RocksDB | ScyllaDB |
|---|--:|--:|--:|
| Sustained throughput | 255.4k ops/s | 202.4k ops/s | 88k ops/s |
| First 40 seconds | 258.0k ops/s | 237.2k ops/s | 130k–152k ops/s |
| Update p50 | 285 µs | 952 µs | 1.25 ms |
| Update p99 | 878 µs | 4.09 ms | 4.4 ms |
| Update p99.9 | 2.34 ms | 15.4 ms | 12 ms |
| Update max | 791.2 ms | 87.4 ms | 53 ms |
| Read p99 | 487 µs | 540 µs | 7.9 ms |
| Read p99.9 | 831 µs | 895 µs | 24 ms |
| Write amplification | 8.12 | 11.99 | — |
| Peak RSS | 2.85 GB | 1.69 GB | — |

lionturtle sustained 253.1k and 257.7k ops/s and wrote 8.12 bytes per user byte in both runs. At 11k ops/s, lionturtle wrote 12.66 bytes per user byte and RocksDB wrote 7.90. In the closed-loop fsync runs, the slowest update took 791 ms for lionturtle and 87 ms for RocksDB. Peak RSS was 2.85 GB and 1.69 GB respectively.

The ScyllaDB figures are from an earlier run on another i7ie.6xlarge. Timed updates used a batch-mode commitlog. This single-node test used CQL over loopback and eight shards sharing the 3 GiB cap with the client. The embedded engines run in process and can use all 24 vCPUs. ScyllaDB only ran at 11k and 70k fixed ops/s.

### Reproducing the embedded-engine runs

Use a dedicated benchmark directory on the instance-store drive. `bench/aws/run.sh` trims the drive, copies the loaded store, evicts both copies from page cache, waits a minute and records the timed phase and per-second latency in `~/results`.

```console
cargo build --locked --release -p kvbench --features rocksdb --bin kvbench
k=./target/release/kvbench
load="--records 20000000 --value-size 1000 --cache-mb 256 --phases load --sync-load 1 --sync 1 --settle 1 --keep 1 --compression lz4"
run="systemd-run --user --scope -p MemoryMax=3G -p MemorySwapMax=0"
$run "$k" --engine lionturtle --threads 16 --dir /mnt/data/keep-lionturtle $load
$run env LD_PRELOAD=/usr/lib/x86_64-linux-gnu/libjemalloc.so.2 \
  "$k" --engine rocksdb --threads 8 --dir /mnt/data/keep-rocksdb $load
for engine in lionturtle rocksdb; do
  for rate in 11000 70000 118000 150000; do
    THREADS=128 bench/aws/run.sh "$engine" "$engine-$rate" "$rate" "$((rate * 300))" --sync 1 --compression lz4
  done
  THREADS=128 bench/aws/run.sh "$engine" "$engine-peak" - 140000000 --sync 1 --compression lz4
done
```

kvbench divides the operation count evenly among clients, rounding down to a multiple of 128. The fixed-rate phases therefore run 32 or 64 fewer operations than the rate times 300.

To reproduce the paired buffered rows, load a fresh lionturtle store with `--sync-load 0 --sync 0` and use `--sync 0` in both timed runs. Keep the same cache, LZ4 setting and 3 GiB memory cap.

## YCSB at 50M records

Each run loads 50M records with 8-byte keys and 120-byte values, then runs workloads A, B, C, E and F in order on the same store. Each workload issues 50M operations except E, which issues 5M and scans up to 100 keys per scan. A read-modify-write includes both the read and the update. All three engines use 16 clients, a 1 GiB cache, 128 MiB memtables and a 4 GiB memory cap including page cache.

For each engine and data set, two complete runs use fsync for every insert and update and two use buffered writes throughout. Throughput and latency tables show the arithmetic mean of the two runs in each mode, including the percentiles measured in each run. We trimmed the drive and dropped page cache before each run.

Background work carries across phase boundaries. A phase with few writes can have high amplification if it pays for earlier writes. The whole-run ratio divides total storage bytes written during all six phases by total user bytes written. This includes background writes in the read-only workload C and excludes work after the last phase.

### LZ4 with compressible values

Each value repeats 60 random bytes twice. All three engines use LZ4. The lionturtle fsync runs preceded the RocksDB and fjall fsync runs on the same instance.

With fsync, lionturtle wrote more bytes per user byte than RocksDB on the load and workloads A, B and F. The largest gap was on B, where only 5% of operations are updates. With few concurrent updates, fewer records can share each 4 KiB log write. In buffered mode the engine can accumulate records between log writes.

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

| Bytes written per user byte | Mode | lionturtle | RocksDB | fjall |
|---|---|--:|--:|--:|
| Load | fsync | 8.03 | 7.40 | 37.09 |
|  | Buffered | 3.95 | 4.48 | 5.05 |
| A | fsync | 7.35 | 6.19 | 33.70 |
|  | Buffered | 2.95 | 3.47 | 3.77 |
| B | fsync | 15.72 | 7.14 | 33.51 |
|  | Buffered | 2.33 | 3.39 | 2.27 |
| E | fsync | 31.77 | 35.00 | 33.93 |
|  | Buffered | 1.21 | 1.76 | 12.44 |
| F | fsync | 7.92 | 6.45 | 32.93 |
|  | Buffered | 2.68 | 3.13 | 3.71 |
| Whole run | fsync | 8.10 | 6.94 | 35.16 |
|  | Buffered | 3.36 | 3.87 | 4.36 |

| Operation (p99 / p99.9 in µs) | Mode | lionturtle | RocksDB | fjall |
|---|---|--:|--:|--:|
| Load (inserts) | fsync | 209 / 280 | 482 / 574 | 5,851 / 296,419 |
|  | Buffered | 31 / 67 | 27 / 329 | 318 / 527 |
| A (updates) | fsync | 160 / 242 | 470 / 534 | 14,909 / 27,509 |
|  | Buffered | 6 / 16 | 20 / 438 | 238 / 372 |
| B (updates) | fsync | 147 / 208 | 469 / 535 | 6,089 / 9,511 |
|  | Buffered | 4 / 13 | 12 / 447 | 22 / 112 |
| E (inserts) | fsync | 129 / 161 | 439 / 760 | 332 / 479 |
|  | Buffered | 7 / 16 | 17 / 134 | 19 / 31 |
| F (read-modify-writes) | fsync | 233 / 329 | 489 / 589 | 8,913 / 14,840 |
|  | Buffered | 114 / 239 | 120 / 538 | 170 / 281 |
| A (reads) | fsync | 109 / 190 | 112 / 181 | 126 / 221 |
|  | Buffered | 122 / 246 | 111 / 271 | 121 / 234 |
| B (reads) | fsync | 107 / 190 | 111 / 189 | 123 / 212 |
|  | Buffered | 104 / 176 | 110 / 148 | 127 / 222 |
| C (reads) | fsync | 102 / 128 | 110 / 148 | 125 / 212 |
|  | Buffered | 103 / 137 | 109 / 140 | 127 / 217 |
| E (scans) | fsync | 300 / 414 | 397 / 517 | 6,449 / 7,123 |
|  | Buffered | 282 / 397 | 329 / 421 | 7,655 / 8,659 |
| F (reads) | fsync | 108 / 196 | 113 / 197 | 126 / 226 |
|  | Buffered | 111 / 219 | 112 / 215 | 130 / 241 |

| Space (GB) | Mode | lionturtle | RocksDB | fjall |
|---|---|--:|--:|--:|
| Disk after load | fsync | 5.35 | 4.00 | 4.71 |
|  | Buffered | 5.18 | 6.18 | 4.70 |
| RSS after workload C | fsync | 2.01 | 1.69 | 1.81 |
|  | Buffered | 2.06 | 1.66 | 1.83 |

### No compression with random values

Each value contains 120 random bytes. All three engines store data without compression. During the synchronous load, lionturtle wrote 9.93 bytes per user byte and RocksDB wrote 10.71. Over all six phases the order reversed, with 9.82 for lionturtle and 9.26 for RocksDB.

| Workload (thousand ops/s) | Mode | lionturtle | RocksDB | fjall |
|---|---|--:|--:|--:|
| Load (inserts) | fsync | 188.9 | 63.3 | 13.6 |
|  | Buffered | 1,586.0 | 995.9 | 375.8 |
| A (50% reads, 50% updates) | fsync | 321.4 | 127.9 | 26.4 |
|  | Buffered | 1,300.2 | 1,033.9 | 504.2 |
| B (95% reads, 5% updates) | fsync | 952.0 | 551.3 | 231.1 |
|  | Buffered | 1,113.0 | 947.7 | 743.5 |
| C (100% reads) | fsync | 1,229.3 | 969.9 | 774.8 |
|  | Buffered | 1,173.7 | 947.3 | 765.8 |
| E (95% scans, 5% inserts) | fsync | 160.6 | 123.3 | 42.3 |
|  | Buffered | 175.6 | 144.8 | 44.9 |
| F (50% reads, 50% read-modify-writes) | fsync | 279.7 | 105.9 | 26.1 |
|  | Buffered | 762.5 | 669.6 | 486.7 |

| Bytes written per user byte | Mode | lionturtle | RocksDB | fjall |
|---|---|--:|--:|--:|
| Load | fsync | 9.93 | 10.71 | 40.87 |
|  | Buffered | 5.81 | 7.68 | 8.67 |
| A | fsync | 8.79 | 7.66 | 37.30 |
|  | Buffered | 4.26 | 5.00 | 7.54 |
| B | fsync | 20.53 | 8.29 | 36.77 |
|  | Buffered | 4.05 | 5.02 | 7.08 |
| E | fsync | 32.27 | 33.93 | 38.14 |
|  | Buffered | 1.22 | 2.17 | 2.95 |
| F | fsync | 9.32 | 7.81 | 35.65 |
|  | Buffered | 3.57 | 4.43 | 6.60 |
| Whole run | fsync | 9.82 | 9.26 | 38.62 |
|  | Buffered | 4.84 | 6.16 | 7.84 |

| Operation (p99 / p99.9 in µs) | Mode | lionturtle | RocksDB | fjall |
|---|---|--:|--:|--:|
| Load (inserts) | fsync | 207 / 289 | 482 / 618 | 722 / 296,354 |
|  | Buffered | 27 / 68 | 29 / 347 | 327 / 548 |
| A (updates) | fsync | 159 / 247 | 471 / 560 | 14,819 / 27,353 |
|  | Buffered | 6 / 19 | 21 / 473 | 211 / 334 |
| B (updates) | fsync | 145 / 201 | 476 / 579 | 5,718 / 8,921 |
|  | Buffered | 4 / 14 | 13 / 412 | 20 / 97 |
| E (inserts) | fsync | 125 / 159 | 427 / 526 | 346 / 506 |
|  | Buffered | 11 / 20 | 17 / 110 | 21 / 35 |
| F (read-modify-writes) | fsync | 236 / 345 | 501 / 615 | 8,954 / 14,881 |
|  | Buffered | 121 / 314 | 134 / 559 | 171 / 335 |
| A (reads) | fsync | 112 / 210 | 119 / 226 | 137 / 237 |
|  | Buffered | 132 / 304 | 123 / 383 | 136 / 460 |
| B (reads) | fsync | 110 / 227 | 119 / 231 | 137 / 233 |
|  | Buffered | 106 / 220 | 118 / 231 | 140 / 248 |
| C (reads) | fsync | 103 / 144 | 117 / 228 | 136 / 235 |
|  | Buffered | 104 / 163 | 117 / 226 | 138 / 241 |
| E (scans) | fsync | 435 / 567 | 495 / 628 | 6,445 / 7,148 |
|  | Buffered | 424 / 565 | 466 / 579 | 6,601 / 7,598 |
| F (reads) | fsync | 112 / 227 | 122 / 237 | 138 / 235 |
|  | Buffered | 118 / 289 | 121 / 261 | 145 / 302 |

| Space (GB) | Mode | lionturtle | RocksDB | fjall |
|---|---|--:|--:|--:|
| Disk after load | fsync | 8.18 | 6.95 | 8.51 |
|  | Buffered | 8.19 | 8.97 | 7.63 |
| RSS after workload C | fsync | 2.00 | 1.62 | 1.89 |
|  | Buffered | 1.95 | 1.62 | 1.89 |

### Reproducing the YCSB runs

Run each engine in a fresh directory on the instance-store drive. The example shows synchronous writes with LZ4. Set `mode=0` for buffered writes. For uncompressed data, replace the compression flags with `--compression none --compression-ratio 1`.

```console
cargo build --locked --release -p kvbench --features rocksdb --bin kvbench
k=./target/release/kvbench
mode=1
opts="--records 50000000 --ops 50000000 --threads 16 --sync-load $mode --sync $mode --compression lz4 --compression-ratio 0.5"
run="systemd-run --user --scope -p MemoryMax=4G -p MemorySwapMax=0"
$run "$k" --engine lionturtle --dir /mnt/data/ycsb-lionturtle $opts
$run env LD_PRELOAD=/usr/lib/x86_64-linux-gnu/libjemalloc.so.2 \
  "$k" --engine rocksdb --dir /mnt/data/ycsb-rocksdb $opts
$run "$k" --engine fjall --dir /mnt/data/ycsb-fjall $opts
```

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

### Synchronous updates by writer count

Each run loads 3M records, finishes outstanding checkpoints or compactions, then measures updates to random keys drawn from a scrambled Zipfian distribution. The initial inserts and the updates both wait for durability. The updates fit in a single memtable. The tests use 128-byte records, no compression, a 256 MiB cache and no memory cap. The table gives medians of three runs with 40,000 updates at one writer, 64,000 at 16 and 256,000 at 64.

| Writers | Engine | Thousand updates/s | p50 (µs) | p99 (µs) | p99.9 (µs) | Bytes written per user byte |
|---:|---|--:|--:|--:|--:|--:|
| 1 | lionturtle | 38.6 | 23.4 | 94.9 | 107.7 | 33.22 |
|  | RocksDB | 8.1 | 140.8 | 240.6 | 288.0 | 33.17 |
|  | RocksDB, recycled logs | 36.2 | 25.6 | 96.6 | 112.6 | 33.18 |
|  | fjall | 32.7 | 23.0 | 184.8 | 239.9 | 33.36 |
| 16 | lionturtle | 198.9 | 64.1 | 151.6 | 201.0 | 5.22 |
|  | RocksDB | 61.6 | 221.2 | 479.0 | 523.3 | 4.03 |
|  | RocksDB, recycled logs | 192.2 | 61.8 | 179.7 | 262.1 | 4.57 |
|  | fjall | 30.5 | 25.1 | 514.0 | 127,533.1 | 33.31 |
| 64 | lionturtle | 399.4 | 153.6 | 273.4 | 417.5 | 2.43 |
|  | RocksDB | 144.7 | 438.0 | 636.4 | 715.8 | 2.02 |
|  | RocksDB, recycled logs | 261.6 | 242.9 | 346.1 | 421.1 | 2.04 |
|  | fjall | 17.8 | 25.7 | 264.7 | 541,065.2 | 33.30 |

A single 128-byte update can require a 4 KiB write even before other work is counted. Grouping several updates into a single sync spreads that cost across writers. The second RocksDB configuration sets `recycle_log_file_num` to 4. The script removes its data directory between runs, so use a dedicated directory.

```console
cargo build --locked --release -p kvbench --features rocksdb --bin kvbench
bench/sync.sh /mnt/data/bench-sync
```

### One writer committing batches

The `lone_writer` example models a metadata store. One client reads a key, then commits a durable batch of 257 operations, about 13 KB. The example measures each get and commit together and counts page faults. Each run lasts a minute with log preallocation enabled. A rate of zero runs the next batch as soon as the previous one returns. Setting `MIMALLOC_PURGE_DELAY=-1` keeps freed memory mapped.

| Schedule | mimalloc purge delay | Pass | Commits/s | p50 | p99 | p99.9 | Max | Commits over 4 ms |
|---|---|--:|--:|--:|--:|--:|--:|--:|
| Closed loop | `-1` | 1 | 6,335 | 154 µs | 254 µs | 357 µs | 1.69 ms | 0 |
| Closed loop | `-1` | 2 | 6,321 | 154 µs | 257 µs | 359 µs | 1.58 ms | 0 |
| 2,500/s | `-1` | 1 | 2,500 | 156 µs | 249 µs | 357 µs | 1.73 ms | 0 |
| 2,500/s | `-1` | 2 | 2,500 | 157 µs | 240 µs | 329 µs | 1.63 ms | 0 |
| 2,500/s | Default | 1 | 2,500 | 164 µs | 249 µs | 333 µs | 9.43 ms | 8 |
| 2,500/s | Default | 2 | 2,500 | 159 µs | 240 µs | 335 µs | 9.71 ms | 7 |

```console
cargo build --locked --release -p lionturtle --example lone_writer
writer=./target/release/examples/lone_writer
MIMALLOC_PURGE_DELAY=-1 "$writer" /mnt/data/lone --preallocate 1 --rate 0
MIMALLOC_PURGE_DELAY=-1 "$writer" /mnt/data/lone --preallocate 1 --rate 2500
"$writer" /mnt/data/lone --preallocate 1 --rate 2500
```

## How the benchmarks run

On a fresh EC2 benchmark host with the repository in `$HOME/lionturtle`, `ONE_DRIVE=1 bench/aws/setup.sh` formats the first instance-store drive as ext4 if `/mnt/data` is unmounted. Run `sudo cpupower idle-set -D 10` to disable C6 on this machine. The examples assume `systemd-run --user` can set memory limits and that jemalloc is installed.

- **Durability.** In fsync mode, lionturtle calls `Db::write` with `sync = true`. RocksDB sets `WriteOptions::set_sync(true)`. fjall calls `persist(SyncData)` after each insert or update. In buffered mode, none of the engines requests a sync per operation. lionturtle reuses retired log segments. The RocksDB runs use its default log policy unless marked as recycled.
- **Storage.** The EC2 NVMe drive reports a write-through cache. The workstation drive under ext4 has a volatile write cache, so Linux must also flush the cache on sync. Run on a quiet drive and trim it before each full run.
- **Memory.** Where a memory cap is listed, it covers the benchmark process and page cache. All three embedded engines use 128 MiB memtables. RocksDB runs with jemalloc. lionturtle and fjall run with mimalloc. kvbench disables transparent huge pages for its process.
- **Workload.** Each client normally starts its next operation when the last one returns. At a fixed `--rate`, kvbench counts latency from the scheduled start of each operation, including any time spent waiting in line. Keys use a scrambled Zipfian distribution unless the test specifies uniform access.
- **Measurements.** Each phase emits a JSON line with operations per second in thousands, latency percentiles by operation, process I/O, memory use and disk space. Write amplification divides the change in `write_bytes` in `/proc/self/io` by the bytes of keys and values written by clients. It includes partial blocks, log growth and background writes. It excludes work internal to the SSD. With `--settle 1`, load I/O includes the final checkpoint or compaction, while load throughput excludes the wait for it.
