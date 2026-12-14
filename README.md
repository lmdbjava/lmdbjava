[![Maven Build and Deployment](https://github.com/lmdbjava/lmdbjava/workflows/Maven%20Build%20and%20Deployment/badge.svg)](https://github.com/lmdbjava/lmdbjava/actions)

# LmdbJava2: LMDB for Java, on the Foreign Function and Memory API

[LMDB](http://symas.com/lmdb/) offers:

* Transactions (full ACID semantics)
* Ordered keys (enabling very fast cursor-based iteration)
* Memory-mapped files (enabling optimal OS-level memory management)
* Zero copy design (no serialization or memory copy overhead)
* No blocking between readers and writers
* Configuration-free (no need to "tune" it to your storage)
* Instant crash recovery (no logs, journals or other complexity)
* Minimal file handle consumption (just one data file)
* Same-thread operation (LMDB is invoked within your application thread; no compactor thread is needed)
* Multi-threading support (each thread can have its own MVCC-isolated transaction)
* Multi-process support (on the same host with a local file system)
* Atomic hot backups

**LmdbJava2** is a reimagining of [LmdbJava](https://github.com/lmdbjava/lmdbjava) for modern Java:

* Built on Java's Foreign Function and Memory API (Java 22+): no JNI, no JNR, no `sun.misc.Unsafe`
* Keys and values are `java.lang.foreign.MemorySegment`s, read and written where they lie in LMDB's memory map
* An API that only offers the fast way: reads and writes in hot paths create no objects
* Optional checks that can be disabled in production
* Nothing to install: the native library comes from [`org.lmdbjava:native`](https://github.com/lmdbjava/native)
* Stock, officially released LMDB C code; runs on LMDB 0.9 and 1.x

The existing `org.lmdbjava:lmdbjava` library carries on in maintenance. LmdbJava2 is a
separate library, not a compatibility layer: see [Migrating from LmdbJava](docs/migrating-from-lmdbjava.md)
and how the two [compare in performance](docs/performance.md).

### Getting started

```xml
<dependency>
  <groupId>org.lmdbjava</groupId>
  <artifactId>lmdbjava2</artifactId>
  <version>0.1.0-SNAPSHOT</version>
</dependency>
```

LmdbJava2 calls native code, so run with `--enable-native-access=ALL-UNNAMED` (or the
name of your module).

```java
import static org.lmdbjava2.Codec.BE_LONG; // big-endian, unaligned

try (Arena arena = Arena.ofConfined()) {
  Env env = Env.builder().mapSize(64, ByteUnit.MEBIBYTES).maxDbs(1).open(dir);
  Dbi db = env.dbiBuilder().name("counts").defaultComparator().flags(MDB_CREATE).open();
  // The key's UTF-8 bytes, without the terminating zero allocateFrom("apples") would add
  MemorySegment key = Codec.utf8(arena, "apples");

  // Writes go through a write transaction, committed once for many writes
  try (Txn txn = env.txnWrite()) {
    db.reserve(txn, key, Long.BYTES).set(BE_LONG, 0, 42L);
    txn.commit();
  }

  // Reads create nothing: find returns an Entry over LMDB's memory, or null
  try (Txn txn = env.txnRead()) {
    Entry found = db.find(txn, key);
    long count = found == null ? 0 : found.val(BE_LONG, 0);
  }

  env.close();
}
```

LMDB stores bytes, and how numbers and strings become bytes is up to you. `Codec` has the
big-endian layouts and UTF-8 encoding that LmdbJava code usually used; see
[Encoding numbers and strings](docs/keys.md#encoding-numbers-and-strings) before porting code
or sharing data with other programs.

### Documentation

* [Documentation](docs/README.md)
* [Tutorial](src/test/java/org/lmdbjava2/TutorialTest.java)
* The package documentation in the Javadoc, which covers reading and writing without allocation

### LMDB versions

LmdbJava2 embeds LMDB 0.9.38 through `org.lmdbjava:native`. It also runs on LMDB 1.x:
select it with a 1.x release of
[`org.lmdbjava:native`](https://central.sonatype.com/artifact/org.lmdbjava/native/versions)
or by setting the `lmdbjava.native.lib` system property to an LMDB 1.x library. LMDB 1.x
uses a [new file format](http://www.lmdb.tech/doc/upgrading.html) and cannot open LMDB
0.9 databases, so migrate them first with LMDB's own
[command line tools](https://github.com/lmdbjava/native#command-line-tools).

### Building

LmdbJava2 uses a standard Maven build and needs Java 22 or later. Its native libraries are
provided by the [`org.lmdbjava:native`](https://github.com/lmdbjava/native) dependency.

To use a different LMDB library, set the `lmdbjava.native.lib` system property to the file path.

### Contributing

Contributions are welcome! Please see the [Contributing Guidelines](CONTRIBUTING.md).

### License

This project is licensed under the
[Apache License, Version 2.0](http://www.apache.org/licenses/LICENSE-2.0.html).

The `org.lmdbjava:native` dependency includes LMDB, which is licensed under
[The OpenLDAP Public License](http://www.openldap.org/software/release/license.html).
