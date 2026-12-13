# Performance

This page compares lmdbjava2 with LmdbJava (`org.lmdbjava:lmdbjava`) on application-shaped workloads. Both libraries call the same LMDB, so the comparison measures what each binding adds: how keys reach LMDB, how values are read back, and what is allocated on the way.

**In short:** written as its documentation recommends, lmdbjava2 is within 2% of LmdbJava at its fastest on lookups, writes and secondary indexes, and its range and prefix scans take 19–34% less time. Like LmdbJava, it allocates nothing per lookup or per entry scanned. A careless port is up to 2.3 times slower, so read [Migrating from LmdbJava](migrating-from-lmdbjava.md) before porting.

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

* LmdbJava at commit `36e5365` of its master branch; lmdbjava2 at commit `5e6ad61`. Both on LMDB 0.9.38 from `org.lmdbjava:native`.
* JDK 25.0.3 (Temurin), JMH 1.37, three forks per benchmark, each of 3 warm-up and 5 measurement iterations of 2 seconds (5 seconds for bulk loads). JMH's GC profiler measured allocation.
* AMD Ryzen 9 9950X3D (16 cores, 32 threads), 47 GB of memory, Linux. The benchmark JVMs were pinned to 18 of the 32 hardware threads (9 cores) so the rest of the machine did not disturb them.
* Every environment used `MDB_NOTLS`, `MDB_NOSYNC` and `MDB_WRITEMAP`, with 64 readers. `MDB_NOSYNC` keeps commits from waiting on the disk, so write workloads time the libraries rather than `fsync`. All the data fits in memory, so reads are not waiting on the disk either.
* Both libraries ran with `-Dlmdbjava.disable.checks=true`, and Agrona with bounds checks disabled, as in production.
* Every trial checked each table it loaded against the source data, by count and a CRC32 of the keys and values in order.

## Results

For times, lower is better and a ratio below 1 means lmdbjava2 is faster. For throughput, higher is better and a ratio above 1 means lmdbjava2 is faster. ± is JMH's 99.9% confidence interval.

| Workload | OldBB | OldAgrona | New | New / OldBB |
|---|--:|--:|--:|--:|
| Lookup, 1 thread, id key (lookups/µs) | 2.41 ± 0.16 | 2.43 ± 0.05 | 2.45 ± 0.01 | 1.02 |
| Lookup, 1 thread, string key | 1.89 ± 0.01 | 1.91 ± 0.03 | 1.94 ± 0.01 | 1.03 |
| Lookup, 1 thread, UUID key | 2.21 ± 0.01 | 2.21 ± 0.01 | 2.24 ± 0.01 | 1.01 |
| Lookup, 8 threads, id key | 19.4 ± 0.1 | 19.3 ± 0.3 | 19.5 ± 0.1 | 1.01 |
| Lookup, 8 threads, string key | 14.9 ± 0.1 | 15.0 ± 0.1 | 15.1 ± 0.1 | 1.02 |
| Lookup, 8 threads, UUID key | 17.5 ± 0.2 | 17.6 ± 0.1 | 17.7 ± 0.1 | 1.01 |
| Scan, 1% id range (µs) | 229 ± 2 | 232 ± 6 | 151 ± 1 | **0.66** |
| Scan, 10% id range (µs) | 2,219 ± 24 | 2,276 ± 9 | 1,483 ± 9 | **0.67** |
| Scan, one tenant by prefix (µs) | 291 ± 3 | 256 ± 1 | 234 ± 3 | **0.81** |
| Index query (µs) | 11.3 ± 0.03 | 11.1 ± 0.10 | 11.3 ± 0.07 | 1.00 |
| Index build (ms) | 81.9 ± 0.6 | 81.8 ± 1.1 | 81.5 ± 0.9 | 1.00 |
| Bulk load, key order (ms) | 438 ± 13 | 437 ± 12 | 428 ± 18 | 0.98 |
| Bulk load, random order (ms) | 4,351 ± 57 | 4,288 ± 40 | 4,292 ± 25 | 0.99 |
| Transaction of 1 update (µs) | 8.60 ± 0.08 | 8.63 ± 0.06 | 8.43 ± 0.06 | 0.98 |
| Transaction of 10 updates (µs) | 61.6 ± 0.9 | 61.1 ± 0.7 | 60.3 ± 0.6 | 0.98 |
| Counters, 100 increments (µs) | 40.1 ± 0.4 | 39.7 ± 0.4 | 39.9 ± 0.7 | 1.00 |
| Mixed, reader throughput (batches of 64 lookups/ms) | 85.3 ± 0.8 | 85.4 ± 0.7 | 87.0 ± 0.9 | 1.02 |
| Mixed, writer throughput (transactions/ms) | 14.4 ± 0.2 | 14.5 ± 0.2 | 14.2 ± 0.2 | 0.99 |
| Mixed, reader batch p50 / p99 / p99.9 (µs) | 46.3 / 65.7 / 93.7 | 45.6 / 64.9 / 92.0 | 45.6 / 64.8 / 96.1 | |
| Mixed, writer transaction p50 / p99 / p99.9 (µs) | 59.5 / 112 / 5,300 | 60.0 / 116 / 5,341 | 58.6 / 117 / 5,349 | |

The 4-thread lookups fall between the 1- and 8-thread results, with the same ratios.

### Allocation

Lookups and index queries allocate nothing per operation in OldBB, OldAgrona and New: JMH reports less than a byte per operation. A scan allocates about 300 bytes in each library, once for its iterator and range, however many entries it reads. Write transactions allocate a few objects each in both libraries, 265 bytes per one-update transaction in LmdbJava and 305 in lmdbjava2, too little to show in the timings.

### The careless port

| Workload | New | NewNaive | NewNaive / New | NewNaive allocation |
|---|--:|--:|--:|--:|
| Lookup, 1 thread, id / string / UUID key (lookups/µs) | 2.45 / 1.94 / 2.24 | 2.18 / 1.64 / 1.84 | 0.89 / 0.85 / 0.82 | 144–168 bytes per lookup |
| Counters, 100 increments (µs) | 39.9 | 56.8 | 1.42 | 25,680 bytes |
| Index build (ms) | 81.5 | 189.0 | 2.32 | 258 MB, against 1.1 MB |
| Transaction of 10 updates (µs) | 60.3 | 69.0 | 1.15 | 4,446 bytes, against 2,185 |
| Mixed, reader throughput (batches/ms) | 87.0 | 73.9 | 0.85 | |
| Scan, 1% id range (µs) | 151 | 153 | 1.01 | 553 bytes, against 297 |

Scans are unaffected: the careless port reads each value as a segment, but the JIT removes those segments, as they do not escape the loop. In the workloads shown, the allocation and the extra searches cost 10–130%. Elsewhere the careless port is 5–10% slower on bulk loads and one-update transactions, and on index queries it is no slower at all.

## What the results show

**Lookups and writes are bound by LMDB, not the binding.** A lookup walks three or four B+tree pages inside LMDB, which is the same work for both libraries, and most likely where most of its time goes. Both libraries reach LMDB with one native call per operation and no allocation, so they come out within 1–3% of each other, mostly within the error margins. Bulk loads, index builds and small transactions are likewise dominated by LMDB's page management.

**Scans are where the binding shows.** Here the binding's work is done once per entry rather than once per call, so small differences add up. Both libraries end a range the same way: after comparing the first keys with the stop key, they recognise the stop key by its address, and a prefix range checks each key's prefix in place. What differs is moving to the next entry. LmdbJava points its reused key and value buffers at the new entry, through its buffer proxy; lmdbjava2 copies four numbers from LMDB's output into the entry, and reads fields straight from LMDB's memory. That is the likely cause of the difference, though it has not been profiled. On range scans it saves a third of the time; on prefix scans about a fifth (8% against Agrona).

**Agrona and `ByteBuffer` perform alike** in LmdbJava, except on prefix scans, where Agrona is 12% faster.

**The writers' p99.9 latency of about 5.3 ms** is the same for both libraries, so it comes from LMDB or the operating system rather than either binding. It may be the operating system writing back the pages that `MDB_WRITEMAP` dirtied. Why the careless port sees much less of it (a p99.9 of 228 µs), with much the same writer throughput, is unexplained; it is not investigated further here.

## Caveats

* These are the results of one machine and one run. The differences that matter, the scan results and the careless port, are many times the confidence intervals; the 1–3% lookup differences are mostly within them, so read those as equal.
* All data fits in memory, and commits do not wait for the disk. With a cold cache or durable commits, both libraries wait on the same I/O, and the differences shrink further.
* The workloads use LMDB's default key order. With a callback comparator, every comparison is a call from LMDB back into Java in both libraries, and that cost dominates.

## Running the benchmarks

The benchmarks are in the `lmdbjava2-compare` module of the [LmdbJava benchmarks](https://github.com/lmdbjava/benchmarks) project. Its `run.sh` builds LmdbJava from a chosen commit and lmdbjava2 from a local checkout, and runs them side by side:

```
./run.sh smoketest 'org.lmdbjava.bench.realworld'   # 1,000 accounts: checks everything runs
./run.sh benchmark 'org.lmdbjava.bench.realworld'   # the full run reported here, about 1.5 to 2 hours
```

`report.py` turns the JMH JSON output into the tables above.
