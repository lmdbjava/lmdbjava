# Performance

This page compares lmdbjava2 with LmdbJava (`org.lmdbjava:lmdbjava`) on application-shaped workloads. Both libraries call the same LMDB, so the comparison measures what each binding adds: how keys reach LMDB, how values are read back, and what is allocated on the way.

**In short:** written as its documentation recommends, lmdbjava2 is within 3% of LmdbJava at its fastest on lookups, bulk loads and secondary indexes, 2–5% faster on small write transactions, and its range and prefix scans take 19–34% less time. Like LmdbJava, it allocates nothing per lookup or per entry scanned. A careless port is up to 3.5 times slower, so read [Migrating from LmdbJava](migrating-from-lmdbjava.md) before porting.

## What was measured

The workloads model a service holding 1,000,000 accounts. Each account is a record of 70 to 112 bytes (93 on average): an id, a count, an amount, a timestamp, a status and a name, encoded big-endian. Workloads read two or three fields of a record, never the whole of it. Each account is stored under three kinds of key: an 8-byte id, a string such as `tenant-042/user-0001234-xkq` (24 to 34 bytes, 100 tenants), and a 16-byte UUID.

| Workload | What it models |
|---|---|
| Lookup | A lookup service: batches of 64 random point lookups (about 90% hits), each batch in a renewed read transaction, on 1, 4 and 8 threads, for each kind of key |
| Ingest | Loading all accounts in one transaction, in key order with `MDB_APPEND` or in random order; and small transactions of 1 or 10 updates |
| Scan | Reports over a closed id range of 1% or 10% of the accounts, and over one tenant's accounts by key prefix, summing a field of the open accounts |
| Index | A secondary index (`MDB_DUPSORT`, `MDB_DUPFIXED`, about 1,000 ids per category): reading every id of a category, and building the index |
| Counters | Read-modify-write: one transaction that finds, increments and writes back 100 random counters |
| Mixed | 4 reader threads serving lookup batches while one writer commits transactions of 10 updates to the same table: throughput, and latency percentiles |

Each workload is written four times, in four styles, which store the same bytes and return the same results:

* **OldBB:** LmdbJava with `ByteBuffer`s (`Env.create()`), written the fast way: direct key buffers reused per thread, values read with absolute gets, written in place with `reserve`, and the index built with `putMultiple`.
* **OldAgrona:** LmdbJava with Agrona `DirectBuffer`s (`Env.create(PROXY_DB)`), written the same way, except that values are encoded into a reused staging buffer and copied by `put`: with Agrona, `reserve` returns a read-only buffer.
* **New:** lmdbjava2, written as its documentation recommends: native key segments reused per thread, reads through the `Entry` that `find` returns and through `CursorIterable.KeyVal`, writes with `reserve`, and `putMultiple`.
* **NewNaive:** lmdbjava2, ported carelessly: an arena per request, `allocateFrom` for each key, values read as segments (with `val()`) and decoded into objects, values built then copied by `put`, `find` then `put` to update, and one `put` per index entry.

## Setup

* LmdbJava at commit `36e5365` of its master branch; lmdbjava2 at commit `4c5be3a`. Both on LMDB 0.9.38 from `org.lmdbjava:native`.
* JDK 25.0.3 (Temurin), JMH 1.37, three forks per benchmark, each of 3 warm-up and 5 measurement iterations of 2 seconds (5 seconds for bulk loads). JMH's GC profiler measured allocation.
* A Linux KVM virtual machine on an AMD Ryzen 9 9950X3D (16 cores, 32 threads), with 47 GB of memory. The benchmark JVMs were pinned to 18 of the 32 hardware threads (9 cores) so the rest of the machine did not disturb them.
* The databases were on the virtual machine's local disk (ext4). Where they are matters: see [Storage](#storage).
* Every environment used `MDB_NOTLS`, `MDB_NOSYNC` and `MDB_WRITEMAP`, with 64 readers. `MDB_NOSYNC` keeps commits from waiting on the disk, so write workloads time the libraries rather than `fsync`. All the data fits in memory, so reads are not waiting on the disk either.
* Both libraries ran with `-Dlmdbjava.disable.checks=true`, and Agrona with bounds checks disabled, as in production.
* Every trial checked each table it loaded against the source data, by count and a CRC32 of the keys and values in order.

## Results

For times, lower is better and a ratio below 1 means lmdbjava2 is faster. For throughput, higher is better and a ratio above 1 means lmdbjava2 is faster. ± is JMH's 99.9% confidence interval.

| Workload | OldBB | OldAgrona | New | New / OldBB |
|---|--:|--:|--:|--:|
| Lookup, 1 thread, id key (lookups/µs) | 2.61 ± 0.05 | 2.63 ± 0.01 | 2.61 ± 0.08 | 1.00 |
| Lookup, 1 thread, string key | 2.00 ± 0.01 | 2.04 ± 0.01 | 2.05 ± 0.02 | 1.03 |
| Lookup, 1 thread, UUID key | 2.34 ± 0.02 | 2.36 ± 0.03 | 2.39 ± 0.03 | 1.02 |
| Lookup, 8 threads, id key | 21.4 ± 0.4 | 21.4 ± 0.2 | 21.6 ± 0.1 | 1.01 |
| Lookup, 8 threads, string key | 16.3 ± 0.1 | 16.5 ± 0.3 | 16.7 ± 0.2 | 1.02 |
| Lookup, 8 threads, UUID key | 19.1 ± 0.1 | 19.1 ± 0.2 | 19.2 ± 0.3 | 1.00 |
| Scan, 1% id range (µs) | 227 ± 1 | 229 ± 2 | 149 ± 2 | **0.66** |
| Scan, 10% id range (µs) | 2,198 ± 31 | 2,250 ± 15 | 1,463 ± 6 | **0.67** |
| Scan, one tenant by prefix (µs) | 289 ± 6 | 255 ± 5 | 235 ± 4 | **0.81** |
| Index query (µs) | 11.3 ± 0.05 | 11.2 ± 0.19 | 11.3 ± 0.07 | 1.00 |
| Index build (ms) | 42.4 ± 0.5 | 42.0 ± 0.4 | 41.7 ± 0.8 | 0.98 |
| Bulk load, key order (ms) | 106 ± 1 | 105 ± 3 | 108 ± 3 | 1.02 |
| Bulk load, random order (ms) | 694 ± 6 | 684 ± 8 | 693 ± 6 | 1.00 |
| Transaction of 1 update (µs) | 1.06 ± 0.01 | 1.09 ± 0.01 | 1.01 ± 0.01 | **0.95** |
| Transaction of 10 updates (µs) | 8.44 ± 0.04 | 8.46 ± 0.09 | 8.30 ± 0.03 | 0.98 |
| Counters, 100 increments (µs) | 42.1 ± 1.4 | 39.3 ± 0.2 | 39.0 ± 0.5 | 0.93 |
| Mixed, reader throughput (batches of 64 lookups/ms) | 141.1 ± 2.4 | 141.8 ± 2.1 | 141.4 ± 1.6 | 1.00 |
| Mixed, writer throughput (transactions/ms) | 95.8 ± 3.6 | 95.3 ± 3.2 | 96.8 ± 1.7 | 1.01 |
| Mixed, reader batch p50 / p99 / p99.9 (µs) | 27.2 / 39.3 / 46.2 | 27.2 / 39.5 / 77.7 | 27.0 / 39.2 / 56.9 | |
| Mixed, writer transaction mean (µs) | 10.2 ± 0.03 | 10.3 ± 0.04 | 9.70 ± 0.02 | **0.95** |
| Mixed, writer transaction p50 / p99 / p99.9 (µs) | 9.79 / 23.1 / 28.6 | 9.84 / 23.9 / 46.1 | 9.31 / 22.8 / 29.3 | |

The 4-thread lookups fall between the 1- and 8-thread results, with the same ratios.

### Allocation

Lookups and index queries allocate nothing per operation in OldBB, OldAgrona and New: JMH reports less than a byte per operation. A scan allocates about 300 bytes in each library, once for its iterator and range, however many entries it reads. Write transactions allocate a few objects each in both libraries, 265 bytes per one-update transaction in LmdbJava and 305 in lmdbjava2, too little to show in the timings.

### The careless port

| Workload | New | NewNaive | NewNaive / New | NewNaive allocation |
|---|--:|--:|--:|--:|
| Lookup, 1 thread, id / string / UUID key (lookups/µs) | 2.61 / 2.05 / 2.39 | 2.34 / 1.75 / 1.99 | 0.90 / 0.85 / 0.83 | 96–168 bytes per lookup |
| Counters, 100 increments (µs) | 39.0 | 56.1 | 1.44 | 25,680 bytes |
| Index build (ms) | 41.7 | 147.5 | 3.54 | 258 MB, against 0.6 MB |
| Bulk load, key order (ms) | 108 | 145 | 1.34 | 314 MB, against 216 MB |
| Transaction of 10 updates (µs) | 8.30 | 8.90 | 1.07 | 4,446 bytes, against 2,185 |
| Mixed, reader throughput (batches/ms) | 141.4 | 127.1 | 0.90 | |
| Scan, 1% id range (µs) | 149 | 151 | 1.01 | 553 bytes, against 297 |

Scans are unaffected: the careless port reads each value as a segment, but the JIT removes those segments, as they do not escape the loop. In the workloads shown, the allocation and the extra searches cost 7–254%. Elsewhere the careless port is 10% slower on one-update transactions, and on random-order bulk loads and index queries it is no slower.

## What the results show

**Lookups are bound by LMDB, not the binding.** A lookup walks three or four B+tree pages inside LMDB, which is the same work for both libraries, and most likely where most of its time goes. Both libraries reach LMDB with one native call per operation and no allocation, so they come out within 1–3% of each other, mostly within the error margins. Bulk loads and index builds are likewise dominated by LMDB's page management.

**Small write transactions are slightly faster in lmdbjava2:** 5% for a transaction of one update, and for the writer in the mixed workload, and 2% for ten updates, beyond the error margins. A transaction of one update takes about a microsecond, so the binding's share of it is large enough to show. The cause has not been profiled. The counters workload comes out 7% faster than OldBB, but only 1% faster than OldAgrona, and OldBB's error margin there is wide, so read that as equal.

**Scans are where the binding shows.** Here the binding's work is done once per entry rather than once per call, so small differences add up. Both libraries end a range the same way: after comparing the first keys with the stop key, they recognise the stop key by its address, and a prefix range checks each key's prefix in place. What differs is moving to the next entry. LmdbJava points its reused key and value buffers at the new entry, through its buffer proxy; lmdbjava2 copies four numbers from LMDB's output into the entry, and reads fields straight from LMDB's memory. That is the likely cause of the difference, though it has not been profiled. On range scans it saves a third of the time; on prefix scans about a fifth (8% against Agrona).

**Agrona and `ByteBuffer` perform alike** in LmdbJava, except on prefix scans, where Agrona is 12% faster.

**Tail latencies are alike.** In the mixed workload the writer's p99.9 is under 30 µs in both libraries' fastest styles. The single highest percentiles move between runs: OldAgrona's reader and writer p99.9 are higher here, which is more likely noise than a property of Agrona.

## Storage

An earlier run of the same benchmarks kept the databases on the virtual machine's shared filesystem (virtiofs), which passes file access through to the host. Lookups were 5–10% slower, and most writes much slower:

| Workload | virtiofs | local ext4 |
|---|--:|--:|
| Transaction of 1 update, New (µs) | 8.43 | 1.01 |
| Transaction of 10 updates, New (µs) | 60.3 | 8.30 |
| Bulk load, random order, New (ms) | 4,292 | 693 |
| Mixed, writer transaction mean / p99.9, New (µs) | 68.7 / 5,349 | 9.70 / 29.3 |
| Mixed, reader throughput, New (batches/ms) | 87.0 | 141.4 |
| Lookup, 1 thread, id key, New (lookups/µs) | 2.45 | 2.61 |

On virtiofs, about 0.1% of the writer's transactions stalled for 5 to 7 ms, in every style, but only while readers were running; a writer on its own did not stall, and garbage collection was ruled out. A likely cause is that, while readers hold older snapshots, LMDB cannot reuse freed pages at once, so the writer touches new pages of the map, and on virtiofs each fault on one may wait on the host. Small transactions took 7 to 8 times as long, random-order bulk loads 6 times and index builds twice as long; only the counters workload, whose one transaction is mostly lookups, was unaffected. The time spent in the filesystem hid the binding's share: every write workload came out within 2% of LmdbJava, and the small-transaction advantage above did not show.

The lesson for benchmarking LMDB, and for running it: keep the data file on a local filesystem, not a shared or network one.

## Caveats

* These are the results of one machine and one run (two, counting the virtiofs run above, whose read results agree with these to within a few percent in ratio). The differences that matter, the scan results and the careless port, are many times the confidence intervals; the 1–3% lookup differences are mostly within them, so read those as equal.
* All data fits in memory, and commits do not wait for the disk. With a cold cache or durable commits, both libraries wait on the same I/O, and the differences shrink further.
* The workloads use LMDB's default key order. With a callback comparator, every comparison is a call from LMDB back into Java in both libraries, and that cost dominates.

## Running the benchmarks

The benchmarks are in the `lmdbjava2-compare` module of the [LmdbJava benchmarks](https://github.com/lmdbjava/benchmarks) project. Its `run.sh` builds LmdbJava from a chosen commit and lmdbjava2 from a local checkout, and runs them side by side:

```
./run.sh smoketest 'org.lmdbjava.bench.realworld'   # 1,000 accounts: checks everything runs
./run.sh benchmark 'org.lmdbjava.bench.realworld'   # the full run reported here, about 1.5 to 2 hours
```

The databases go in `~/.cache/lmdbjava2-compare/db`; set `DB_DIR` to put them elsewhere, on a local disk. `report.py` turns the JMH JSON output into the tables above.
