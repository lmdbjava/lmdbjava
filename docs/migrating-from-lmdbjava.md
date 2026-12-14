# Migrating from LmdbJava

This page is for code written against `org.lmdbjava:lmdbjava`, the library in package `org.lmdbjava`. lmdbjava2 is a separate library in package `org.lmdbjava2`. It is not a compatibility layer, so a port changes code rather than imports. The concepts are the same: `Env`, `Dbi`, `Txn`, `Cursor`, `CursorIterable` and `KeyRange` keep their names and roles. The main change is that keys and values are `java.lang.foreign.MemorySegment`s, and that reads go through an `Entry` instead of a buffer.

[Performance](performance.md) compares the two libraries on the same workloads. Ported carefully, as described here, lmdbjava2 matches LmdbJava on lookups and writes and is faster on scans. Ported carelessly, it can be slower; the last section lists what to avoid.

## Before you start

**Java 22 or later.** LmdbJava runs on Java 8 and later; lmdbjava2 needs the Foreign Function and Memory API, final in Java 22.

**Dependency.**

```xml
<dependency>
  <groupId>org.lmdbjava</groupId>
  <artifactId>lmdbjava2</artifactId>
  <version>0.1.0-SNAPSHOT</version>
</dependency>
```

lmdbjava2 depends only on `org.lmdbjava:native`, which provides LMDB itself. jnr-ffi, jnr-constants and their dependencies go. If you used the Agrona or Netty buffer proxies, those libraries are no longer needed by lmdbjava2, though your own code may still use them.

**JVM options.** Remove `--add-opens java.base/java.nio=ALL-UNNAMED`, `--add-opens java.base/sun.nio.ch=ALL-UNNAMED` and any `--sun-misc-unsafe-memory-access` setting added for LmdbJava: lmdbjava2 does not use `sun.misc.Unsafe` or JDK internals. Add `--enable-native-access=ALL-UNNAMED`, or name your module. Without it, Java prints a warning when lmdbjava2 first calls LMDB; later Java releases are expected to refuse the call instead.

**System properties keep their names.** `lmdbjava.disable.checks`, `lmdbjava.native.lib`, `lmdbjava.embedded.lib`, `lmdbjava.extract.dir` and `lmdbjava.range.address.threshold` mean what they did, so deployment settings carry over. `lmdbjava.disable.unsafe` has no effect, as there is no `Unsafe` to disable. See [Deployment](deployment.md).

**Both libraries can be on one classpath** while you port, as their packages differ. Do not open the same environment from both in one process: LMDB does not allow an environment to be opened twice in a process.

## Your data files stay as they are

Both libraries call the same LMDB, so an environment written by LmdbJava opens in lmdbjava2 unchanged, and the reverse. Both use LMDB 0.9 by default; switching either to LMDB 1.x changes the file format, as the [README](../README.md#lmdb-versions) explains.

What you must keep is the encoding of your keys and values, and that is where a port can go wrong without failing:

* **Byte order.** A direct `ByteBuffer` is big-endian unless you called `order(...)`. Agrona's `UnsafeBuffer` reads and writes in the machine's native order (little-endian on x86 and ARM) unless you passed a `ByteOrder`. Java's `ValueLayout.JAVA_LONG` and friends are native order. Read and write each field in the order your old code used: `Codec.BE_LONG` and its kin match a `ByteBuffer`, and for native order use `JAVA_LONG_UNALIGNED`.
* **Alignment.** LMDB aligns keys only to 2 bytes, and a value directly follows its key, so it can be at any address. `JAVA_LONG`, `JAVA_INT` and the other aligned layouts throw `IllegalArgumentException` when read at a misaligned address. Use the `_UNALIGNED` layouts for anything read from LMDB. `JAVA_SHORT_UNALIGNED` and `JAVA_BYTE` are safe everywhere.
* **String keys.** `Arena.allocateFrom(String)` adds a terminating zero byte, so `arena.allocateFrom("apples")` is a 7-byte key, and it will not find the 6-byte key LmdbJava stored for `"apples"`. Use `Codec.utf8(arena, s)`, or `Codec.writeUtf8(buffer, offset, s)` into a buffer you reuse. Likewise `segment.getString(0)` looks for a terminating zero that the stored string does not have: read strings with `entry.keyUtf8()`, `entry.valUtf8()` or `Codec.utf8(segment)`.

The [Keys](keys.md#encoding-numbers-and-strings) page has a table of what to use for each, and a short example:

```java
import static org.lmdbjava2.Codec.BE_INT;
import static org.lmdbjava2.Codec.BE_LONG;
import static org.lmdbjava2.Codec.BE_SHORT;
```

## At a glance

| LmdbJava | lmdbjava2 |
|---|---|
| `Env<ByteBuffer>`, `Dbi<ByteBuffer>`, `Txn<ByteBuffer>`, `Cursor<ByteBuffer>` | `Env`, `Dbi`, `Txn`, `Cursor`: no type parameter |
| `Env.create()`, `Env.create(PROXY_DB)`, any `BufferProxy` | `Env.builder()`, which keeps its native memory in an arena of its own |
| Builder setters: `setMapSize(...)`, `setMaxDbs(...)`, `setMaxReaders(...)`, `setFilePermissions(...)` | Named after the property: `mapSize(...)`, `maxDbs(...)`, `maxReaders(...)`, `filePermissions(...)` |
| `setEnvFlags(...)`, `addEnvFlag(...)`, `setDbiFlags(...)`, `addDbiFlag(...)` and their overloads | One `flags(...)` each, taking a flag set: `flags(MDB_NOSUBDIR)` or `flags(EnvFlagSet.of(MDB_NOSUBDIR, MDB_NOTLS))`; a later call replaces an earlier one |
| `env.createDbi()`, `setDbName(name)`, `setDbName(null)` or `withoutDbName()`, `setTxn(txn)` | `env.dbiBuilder()`, `name(name)` (not null), `unnamed()`, `txn(txn)` |
| `.open(File)`, `Env.open(File, int, EnvFlags...)` | `.open(Path)`, as in `.open(file.toPath())` |
| `env.openDbi(name, flags...)` | `env.dbiBuilder().name(name).defaultComparator().flags(DbiFlagSet.of(flags...)).open()` |
| `ByteBuffer`, `DirectBuffer`, `ByteBuf` or `byte[]` keys and values | `MemorySegment` keys and values, which must be native (not `byte[]`-backed) |
| `dbi.get(txn, key)` returning a buffer or null | `dbi.find(txn, key)` returning an `Entry` or null |
| `txn.key()`, `txn.val()` | The `Entry` that `find` returns |
| `buffer.getLong(offset)` on a returned value | `entry.val(BE_LONG, offset)` |
| `cursor.key()`, `cursor.val()` returning a buffer | `cursor.key(layout, offset)` and `cursor.val(layout, offset)`; `key()` and `val()` still return a segment |
| `kv.key()`, `kv.val()` in a `CursorIterable` loop | The same methods, or `kv.val(layout, offset)` |
| `dbi.stream(txn)`, `dbi.stream(txn, range)` | A loop over `dbi.iterate(txn, range)` in try-with-resources, or `dbi.forEach(txn, range, e -> ...)` |
| `EntryConsumer<T>.accept(T key, T val)` | `EntryConsumer.accept(Entry entry)` |
| `dbi.put(key, val)`, `dbi.delete(key)` (each in its own transaction) | Removed: open a write `Txn`, `put` or `delete` in it, and commit |
| `dbi.reserve(txn, key, size)` returning a `ByteBuffer` to fill | `dbi.reserve(txn, key, size)` returning a `Reserved`: `.set(BE_LONG, 0, v).set(BE_INT, 8, n)` |
| `cursor.putMultiple(key, vals, count, MDB_MULTIPLE)` | `cursor.putMultiple(key, vals, elementSize, count)`, which returns how many were stored |
| `dbi.put(txn, key, val, MDB_NOOVERWRITE)`, then `txn.val()` for the value already there | `dbi.putIfAbsent(txn, key, val)`, which returns the existing value as an `Entry`, or null if it stored `val` |
| Put flags as varargs (deprecated in LmdbJava): `put(txn, k, v, MDB_NOOVERWRITE, MDB_APPEND)` | A flag set, as LmdbJava also accepts. One flag passes as itself, `put(txn, k, v, MDB_APPEND)`; several as `PutFlagSet.of(MDB_NOOVERWRITE, MDB_APPEND)` |
| `env.txn(parent, TxnFlags...)` | `env.txn(parent)`, `env.txn(parent, TxnFlagSet)` |
| `env.copy(File, CopyFlags...)` | `env.copy(Path)`, `env.copy(Path, CopyFlagSet)` |
| `ComparatorFactory<T>` returning `Comparator<T>` | `ComparatorFactory` returning `Comparator<MemorySegment>` |
| Exceptions such as `Dbi.KeyExistsException`, `Env.MapFullException` | The same names in `org.lmdbjava2` |

New, with no LmdbJava equivalent: `dbi.find(txn, key, cursor)`, to hold several lookup results at once; and the `Entry` methods that copy or compare part of a key or value in place: `copyKey`, `copyVal`, `keyMismatch` and `valMismatch`.

## Step by step

### The environment

The builder's methods are named after their properties, without `set`:

```java
// LmdbJava
Env<ByteBuffer> env = Env.create().setMapSize(1L << 30).setMaxDbs(4).open(dir);
...
env.close();

// lmdbjava2
Env env = Env.builder().mapSize(1L << 30).maxDbs(4).open(dir.toPath());
...
env.close();
```

An `Env` keeps the native memory it needs in a shared arena of its own, which `close()` closes. To use your own, for example one shared by several environments, pass it with `.arena(arena)`: it must be shared, and you close it after the `Env`.

Environment flags, map size, readers, file permissions, `info()`, `stat()`, `sync(...)`, `getDbiNames()`, `read(...)`, `write(...)`, `readValue(...)` and `writeValue(...)` are as they were.

### Databases

`Env.openDbi` and its overloads are gone. Use the builder, which LmdbJava also has:

```java
Dbi db = env.dbiBuilder().name("accounts").defaultComparator().flags(MDB_CREATE).open();
```

The comparator choices are LmdbJava's, without the `with`: `defaultComparator()`, `nativeComparator()`, `callbackComparator(...)` and `iteratorComparator(...)`. A comparator now compares two `MemorySegment`s. `KeyComparators.compareLexicographically` and `KeyComparators.compareAsIntegerKeys` order keys as LMDB does without and with `MDB_INTEGERKEY`. One difference: a callback comparator must not throw. LMDB calls it from C, and an exception cannot unwind through C frames, so Java ends the JVM if one escapes.

### Keys

A key is a native `MemorySegment` of exactly the key's length. A segment over a `byte[]` or a heap `ByteBuffer` is refused with `IllegalArgumentException`, as LMDB needs a native address.

As with LmdbJava's direct buffers, allocate keys once per thread and rewrite them, rather than allocating one per call:

```java
// LmdbJava
ByteBuffer key = ByteBuffer.allocateDirect(8);
key.putLong(0, id);

// lmdbjava2
MemorySegment key = arena.allocate(8);
key.set(BE_LONG, 0, id);
```

For keys of several lengths, keep one buffer of the maximum key size per thread and pass a slice of it. The JIT removes the slice's allocation when it does not escape:

```java
MemorySegment buffer = arena.allocate(511);
...
MemorySegment.copy(bytes, 0, buffer, JAVA_BYTE, 0, bytes.length);
Entry e = db.find(txn, buffer.asSlice(0, bytes.length));
```

Allocate per-thread buffers from an arena that frees them when the thread is done, such as `Arena.ofAuto()` or one the thread closes. A buffer from a shared arena lives until that arena closes, so buffers for many short-lived threads pile up until then.

Where existing code already holds a direct `ByteBuffer`, `MemorySegment.ofBuffer(buffer)` views its position-to-limit bytes as a native segment. That creates an object per call, so it suits code at the edges of a port, not hot loops.

### Reading

`Dbi.get` returned a buffer that the transaction pointed elsewhere on its next call. `Dbi.find` returns an `Entry` that the transaction reuses in the same way: it holds the result until the next call through that transaction (`find`, `put`, `delete`, `reserve` or `putIfAbsent`), or until the transaction ends. Read fields from it directly:

```java
// LmdbJava
ByteBuffer v = db.get(txn, key);
if (v != null) {
  total += v.getInt(COUNT);
}

// lmdbjava2
Entry e = db.find(txn, key);
if (e != null) {
  total += e.val(BE_INT, COUNT);
}
```

`e.val(layout, offset)` creates nothing. `e.val()` returns a `MemorySegment` over the value, which is fine where you want the rest of the FFM API, such as slicing or `asByteBuffer()`, but it is a new object each call, and the JIT removes it only when it does not escape.

The offset is checked against the value's size only when checks are enabled. With `lmdbjava.disable.checks=true`, reading past the end of a value reads whatever lies after it, where a `ByteBuffer` would have thrown; the same goes for writing through `Reserved`. Run your tests with checks enabled.

To keep one result while finding another, find each through its own cursor: `db.find(txn, keyA, cursorA)` and `db.find(txn, keyB, cursorB)` stay valid together.

The lifetime rules are LmdbJava's: a key or value read from LMDB is valid until the transaction ends, or until the next write in a write transaction. Copy what must outlive that with `copyVal(byte[], int)`, `copyVal(MemorySegment, long)` or `val().toArray(JAVA_BYTE)`. With checks enabled, using a closed transaction or cursor throws; with them disabled, reading stale memory may crash the JVM, as it could with LmdbJava.

Close a read-only transaction's cursors and `CursorIterable`s before the transaction commits or closes, as try-with-resources does when they are opened inside its block. LMDB 1.x reads the freed transaction when a read-only cursor is closed after it ([ITS#10791](https://bugs.openldap.org/show_bug.cgi?id=10791)), so on every LMDB version such a close throws `Cursor.TxnEndedException`. LmdbJava's master throws an `LmdbException` in the same case. Closing one while the transaction is reset is fine.

### Iterating

`Dbi.stream` is gone. Each entry of an iteration is a view that the next entry replaces, and a `Stream` encourages code (collecting, sorting, `parallel()`) that holds entries past that point. Use a loop or a callback:

```java
// LmdbJava
long sum = db.stream(txn, range).mapToLong(kv -> kv.val().getLong(0)).sum();

// lmdbjava2
long sum = 0;
try (CursorIterable it = db.iterate(txn, range)) {
  for (CursorIterable.KeyVal kv : it) {
    sum += kv.val(BE_LONG, 0);
  }
}
```

`KeyRange` keeps all its factory methods (`closed`, `atLeast`, `prefix`, the `Backward` forms and the rest), with segments for the bounds.

### Writing

`Dbi.put(key, val)` and `Dbi.delete(key)`, which each ran in their own write transaction, are removed. Write in an explicit transaction, which also lets you commit many writes at once:

```java
try (Txn txn = env.txnWrite()) {
  db.put(txn, key, val);
  db.delete(txn, oldKey);
  txn.commit();
}
```

`reserve` returns a `Reserved` rather than a buffer. It writes fields in place, chained:

```java
// LmdbJava
ByteBuffer out = db.reserve(txn, key, 16);
out.putLong(0, id).putLong(8, count);

// lmdbjava2
db.reserve(txn, key, 16).set(BE_LONG, 0, id).set(BE_LONG, 8, count);
```

`Reserved.copyFrom` copies bytes or a segment into it, and `segment()` returns the reserved space as a segment. Fill it before the transaction's next write, which may move it; the next reserve also reuses the holder.

A read-modify-write is best done on the cursor that found the value, so LMDB rewrites it where it lies:

```java
if (c.get(key, MDB_SET_KEY)) {
  long next = c.val(BE_LONG, 0) + 1;
  c.reserve(key, Long.BYTES, MDB_CURRENT).set(BE_LONG, 0, next);
}
```

`putMultiple` takes the element size as well as the values and their count (LmdbJava worked it out by dividing the buffer's size by the count), implies `MDB_MULTIPLE`, and returns how many values LMDB stored:

```java
cursor.putMultiple(categoryKey, ids, Long.BYTES, count);
```

### Flags and null

Each flag enum is also a set of one, so a single flag is passed as itself; several are combined with `PutFlagSet.of(...)` (or `DbiFlagSet`, `EnvFlagSet`, `TxnFlagSet`, `CopyFlagSet`). The varargs overloads of `put`, `delete`, `reserve`, `putMultiple`, `txn` and `copy` are gone, as are the builders' varargs, `Collection` and `add` flag methods. Pass the empty set, such as `PutFlagSet.EMPTY`, for no flags. `null` flags are refused with `NullPointerException`: by the environment and database builders always, and elsewhere when checks are enabled. LmdbJava's builders treated `null` as no flags.

## What not to do

The benchmarks include a careless port, written in the ways below, to show what each costs. On the same workloads it was 10–21% slower on lookups, 44% slower on read-modify-write, and 3.5 times slower building an index, where it also allocated 258 MB per build instead of about 0.6 MB ([Performance](performance.md)).

* **A new arena or `allocateFrom` per request.** Allocating native memory is far slower than rewriting a buffer. Allocate key buffers once per thread.
* **`val()` and `key()` in hot loops.** Each returns a new segment that survives when it escapes, for example into a field, a non-inlined method, or a decoded object. Read fields with `val(layout, offset)`.
* **Building a value, then `put`.** Reserve the space and write into it with `reserve`.
* **`find` then `put` to update a value.** Two searches where one will do: update through the cursor that found it, as above.
* **One `put` per duplicate.** For `MDB_DUPFIXED` databases, store a key's values with one `putMultiple`.
* **Aligned or native-order layouts for existing data.** These fail or return wrong numbers rather than being slow; see [Your data files stay as they are](#your-data-files-stay-as-they-are).

The [README](../README.md), the package documentation in the Javadoc and [TutorialTest](../src/test/java/org/lmdbjava2/TutorialTest.java) show the intended style in full.
