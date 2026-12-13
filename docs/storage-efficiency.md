# Introduction

We often receive questions about how LMDB stores data, especially when disk space consumption is being reported at higher levels than would be expected. This page tries to explain a little more about what is going on and how to optimise the storage efficiency.

# Default Environments

To make this page more concrete, let’s use the `Verifier` that ships with lmdbjava2 to create a database to look at. The `Verifier` is useful for proving that LMDB operates properly on a given system, and here it gives a convenient way to create a database containing several `Dbi`s, many `Txn`s and a mix of inserts, deletes and reads.

To run the `Verifier` we’ll use the following code:

```java
    final Path path = Path.of("lmdb");
    final Path copy = Path.of("lmdb-copy");
    try (Arena arena = Arena.ofShared()) {
      try (Env env = Env.create(arena)
          .setMaxReaders(1)
          .setMaxDbs(Verifier.DBI_COUNT)
          .setMapSize(50, ByteUnit.MEBIBYTES)
          .setEnvFlags(EnvFlags.MDB_NOSUBDIR)
          .open(path)) {
        final Verifier v = new Verifier(env);
        final long r = v.runFor(30, TimeUnit.SECONDS);
        System.out.println("Records verified: " + r);
        System.out.println(env.info());
        System.out.println(env.stat());
        env.copy(copy, CopyFlags.MDB_CP_COMPACT);
      }
    }
```

With `MDB_NOSUBDIR` the path is the data file itself rather than a directory, and the copy destination must be a file that does not yet exist.

The figures below come from one run on one machine; yours will differ with hardware, file system and run time, but the relationships between them are what matter here. A run printed:

```
Records verified: 9615745
EnvInfo{lastPageNumber=292, lastTransactionId=150251, mapAddress=0, mapSize=52428800, maxReaders=1, numReaders=1}
Stat{branchPages=0, depth=1, entries=5, leafPages=1, overflowPages=0, pageSize=4096}
```

`Verifier` writes records with an incrementing `long` key and a random value of up to 64 KiB, reading back and deleting the prior record each time. In this run 9,615,745 records were written, of which all but one would have been deleted. Note that `entries=5` indicates there are 5 `Dbi`s in the environment (not 5 records). Because `Verifier` commits a `Txn` every 64 records, we should see around 150,246 transactions (9,615,745 / 64). Indeed we see a slightly-higher value of `lastTransactionId=150251` because there were also 5 transactions to create the `Dbi`s. When the database is closed it should contain only one record, of at most 64 KiB.

Let’s have a look at the size of the resulting database files, starting with `ls`:

```bash
$ ls -lh lmdb lmdb-copy
-rw-r--r-- 1 user user 1.2M Dec 13 15:48 lmdb
-rw-r--r-- 1 user user  80K Dec 13 15:49 lmdb-copy
```

Here is the first surprise: `lmdb-copy` is only 80 KiB, but the database we worked with, `lmdb`, is roughly 15 times larger. Although most of the data was deleted as the `Verifier` went along, LMDB still needed enough pages to hold each `Txn`'s writes alongside the last committed state, and a file does not shrink once pages are allocated. The compacting copy writes only the pages in use.

The `du` output tells us the same as `ls` in this case:

```
$ du -h lmdb lmdb-copy
1.2M	lmdb
80K	lmdb-copy
```

Now we’ll look at `stat`, which shows the blocks used. This will be useful for comparison in the next section:

```
$ stat lmdb | head -n 2
  File: lmdb
  Size: 1179648   	Blocks: 2304       IO Block: 4096   regular file
```

# Writeable Memory Map Environments

LMDB always reads through a memory map. By default it writes with ordinary file writes; with `EnvFlags.MDB_WRITEMAP` it writes straight into a writeable memory map instead. This usually improves write performance, at the expense of some safety (a stray write through the map can corrupt the database). With a writeable map LMDB sizes the file to the full map size up front, which on most file systems produces a [sparse file](https://en.wikipedia.org/wiki/Sparse_file). To try it, add the flag when building the `Env`: `.setEnvFlags(EnvFlags.MDB_NOSUBDIR, EnvFlags.MDB_WRITEMAP)`.

After deleting the old databases and running again with `MDB_WRITEMAP`, a run printed:

```
Records verified: 11089345
EnvInfo{lastPageNumber=292, lastTransactionId=173276, mapAddress=0, mapSize=52428800, maxReaders=1, numReaders=1}
Stat{branchPages=0, depth=1, entries=5, leafPages=1, overflowPages=0, pageSize=4096}
```

This run processed more records than the earlier one. Our goal here is to look at disk space, not to compare the speed of `Env` flags, so we’ll look only at the broader report.

Note that despite more records being processed and correspondingly more transactions (173,276), the last page number is once again 292. Let’s take a look at `ls` again:

```bash
$ ls -lh lmdb lmdb-copy
-rw-r--r-- 1 user user 50M Dec 13 15:49 lmdb
-rw-r--r-- 1 user user 80K Dec 13 15:49 lmdb-copy
```

The `lmdb-copy` is the same size as our earlier copy. This is exactly what you’d expect given the database should end up with only a single 64 KiB record at the end. But what is going on with the `lmdb` database? It’s gone from 1.2 MiB to 50 MiB. This is because it’s a sparse file and `ls` reports its apparent size (the full map size), not the space it consumes.

If we use `du`, we discover the actual space consumed by the sparse file is 1.2 MiB. This is the same size as our earlier run without a sparse file:

```
$ du -h lmdb
1.2M	lmdb
```

We can verify this further using `stat`. While it reports a 50 MiB file, it only uses 2344 blocks (very close to the 2304 blocks reported on our earlier run):

```
$ stat lmdb | head -n 2
  File: lmdb
  Size: 52428800  	Blocks: 2344       IO Block: 4096   regular file
```

# Minimising Space Consumption

There are some techniques available to reduce the size of LMDB databases.

The starting point is to minimise the amount of data you are asking LMDB to store. This is discussed in detail on the [Value Serialisation and Compression](value-serialisation-and-compression.md) page.

As discussed on the [Concurrency](concurrency.md) page, due to MVCC it is important to avoid long-lived read `Txn`s while writes are happening: LMDB cannot reuse a page that an open read `Txn` may still see, so writes allocate new pages and the file grows.

If your workload allows you to insert data in key order, you should always do this. LMDB has internal optimisations that detect sequential inserts and assume these will continue, meaning it biases page splits in a manner that is more space efficient.

If you are inserting data in sequential order and will not be adding random data later on, use `PutFlags.MDB_APPEND`, as in `db.put(txn, key, val, PutFlags.MDB_APPEND)` or `cursor.put(key, val, PutFlags.MDB_APPEND)`. This prevents page splits, leading to greater space efficiency. If you add random data later on it will be slower due to the required page split.

To recover space you can make a copy with `MDB_CP_COMPACT`, as we saw earlier. If a database requires no further modifications (as is often the case with time series or archival data) you can save space by generating a new database in key order.

If you need to store larger values, it’s worth considering LMDB’s page allocation approach. A page is usually 4096 bytes and requires a 16 byte header. This leaves 4080 bytes for records. Each record consists of an 8 byte overhead plus the user data (ie length of the user-provided key and value). With a minimum of 2 records per page, the optimal value for the user-provided key and value is 2032 bytes (ie (4080 / 2) – 8). If records are larger than this, they spill to overflow pages. Larger records should provide user data in 4096 byte increments, less 16 bytes for the initial header.

# Conclusion

We have seen that LMDB storage consumption can be examined using several approaches, including `Env.info()`, `Env.stat()`, `Dbi.stat(Txn)`, `ls`, `du` and `stat`. Each tool offers a different insight into the space being consumed and why. If asking for consumption-related advice on the issue tracker, please include the output of these tools.

There are always storage consumption benefits by reducing concurrent `Txn`s, reducing the size of the records you’re asking LMDB to store, and inserting data in order of key. We’ve also touched on some of the page sizing internals if you are storing larger values.
