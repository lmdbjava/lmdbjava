# Migrating to 1.0.0

LmdbJava 1.0.0 replaces JNR and `Unsafe` with Java's Foreign Function and Memory (FFM) API. Keys and values become `java.lang.foreign.MemorySegment`s, so `Env`, `Dbi`, `Txn`, `Cursor`, `CursorIterable` and `KeyRange` lose their type parameter. The builders, flag sets, `KeyRange` and most method names are those of 0.10.0, so for most code the migration is removing `<T>` and changing buffer types. The [1.0.0 roadmap](https://github.com/lmdbjava/lmdbjava/issues/324) explains why.

The simplest path is two steps:

1. Move to 0.10.0 and replace every deprecated call, as the [0.10.0 release notes](release-notes-0.10.0.md) describe. 1.0.0 removes all of them.
2. Move to 1.0.0 as this page describes.

## Before you start

**Java 25 or later.** LmdbJava 1.0.0 needs the final FFM API. Projects that must stay on an older Java can stay on 0.10.x, which will receive bug fixes.

**Dependencies.** LmdbJava 1.0.0 depends only on the JDK and `org.lmdbjava:native`, which provides LMDB itself. jnr-ffi, jnr-constants, Agrona and Netty are no longer needed by LmdbJava, though your own code may still use them.

**JVM options.** Remove `--add-opens java.base/java.nio=ALL-UNNAMED`, `--add-opens java.base/sun.nio.ch=ALL-UNNAMED` and any `--sun-misc-unsafe-memory-access` setting added for LmdbJava. Add `--enable-native-access=ALL-UNNAMED` on the class path, or `--enable-native-access=org.lmdbjava` on the module path. Without it Java prints a warning when LmdbJava first calls LMDB, and later Java releases are expected to refuse the call instead.

**System properties are renamed.** Setting a 0.10.0 name makes `Env.builder()` throw, so an old setting is never silently ignored. The most common is `-Dlmdbjava.disable.checks=true`, which becomes `-Dlmdbjava.checks=none`. [System Properties](system-properties.md#renamed-in-100) lists them all.

## Your data files

**LMDB 1.0 is now embedded.** LMDB 1.x uses a [new file format](http://www.lmdb.tech/doc/upgrading.html) and cannot open an LMDB 0.9 environment: opening one throws `Env.FileInvalidException`. To keep reading existing files, select LMDB 0.9 with a 0.9 release of `org.lmdbjava:native`, which replaces the embedded library:

```xml
<dependency>
  <groupId>org.lmdbjava</groupId>
  <artifactId>native</artifactId>
  <version>0.9.38-2</version>
</dependency>
```

Or set `lmdbjava.library.path` to an LMDB 0.9 library. Every test passes on both versions.

To move to LMDB 1.x, migrate each environment with LMDB 0.9's `mdb_dump` and LMDB 1.x's `mdb_load`, as [Migrating data](release-notes-0.10.0.md#migrating-data) in the 0.10.0 release notes shows. Stop writing to the environment first, as changes made after the dump starts are not copied. Check the result before relying on it, as the tools give no error for either of these:

* **Databases with a callback comparator.** Load with `mdb_load -a`, which keeps the order of the dump. Without it `mdb_load` sorts keys in byte order, and the database no longer matches its comparator.
* **Entries in the unnamed database beside named ones.** With named databases, `mdb_dump -a` dumps only those, so entries stored directly in the unnamed database are lost. Move them into a named database with 0.10.0 before the dump.

**Keep your encoding.** Whichever LMDB you use, a key written by 0.10.0 is found only by the same bytes. Three FFM defaults differ from what `ByteBuffer` code stored:

* **Byte order.** A `ByteBuffer` is big-endian unless you called `order(...)`. `ValueLayout.JAVA_LONG` and its kin are in the CPU's order, little-endian on x86 and ARM. Agrona's buffers are also native order unless given a `ByteOrder`. Read and write each field in the order your old code used.
* **Alignment.** LMDB's keys and values can be at any address, and `JAVA_LONG`, `JAVA_INT` and the other aligned layouts throw `IllegalArgumentException` at a misaligned one. Use the `_UNALIGNED` layouts for anything read from LMDB.
* **Strings.** `Arena.allocateFrom(String)` and `MemorySegment.setString` write C strings with a terminating zero byte, so `arena.allocateFrom("apples")` is a 7-byte key that does not find the 6-byte key `"apples".getBytes(UTF_8)` stored. `getString` needs that zero byte, so on a stored string it throws `IndexOutOfBoundsException`. Use `new String(segment.toArray(JAVA_BYTE), UTF_8)` instead.

```java
// The layouts a ByteBuffer used: big-endian, at any address
static final ValueLayout.OfLong BE_LONG = JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN);
static final ValueLayout.OfInt BE_INT = JAVA_INT_UNALIGNED.withOrder(BIG_ENDIAN);

key.set(BE_LONG, 0, id);                       // was key.putLong(0, id)
int count = val.get(BE_INT, 8);                // was val.getInt(8)

MemorySegment name = MemorySegment.ofArray(s.getBytes(UTF_8));   // was s.getBytes(UTF_8)
String back = new String(val.toArray(JAVA_BYTE), UTF_8);
```

For `MDB_INTEGERKEY` databases, which store native-order numbers, use `JAVA_LONG_UNALIGNED` or `JAVA_INT_UNALIGNED` as they are.

## At a glance

| 0.10.0 | 1.0.0 |
|---|---|
| `Env<ByteBuffer>`, `Dbi<ByteBuffer>`, `Txn<ByteBuffer>`, `Cursor<ByteBuffer>`, `CursorIterable<ByteBuffer>`, `KeyRange<ByteBuffer>` | `Env`, `Dbi`, `Txn`, `Cursor`, `CursorIterable`, `KeyRange` |
| `Env.builder()`, `Env.builder(PROXY_OPTIMAL)` or another `BufferProxy` | `Env.builder()`: there are no buffer proxies |
| `ByteBuffer`, `DirectBuffer`, `ByteBuf` or `byte[]` keys and values | `MemorySegment` keys and values |
| `dbi.get(txn, key)` returning a buffer or null | The same, returning a read-only `MemorySegment` or null |
| | New: `dbi.get(txn, key, into)` copies the value into your segment if it fits, and returns its size, or -1 if not found. Compare the size with `into.byteSize()` |
| `cursor.key()`, `cursor.val()`, `kv.key()`, `kv.val()` | The same, returning read-only `MemorySegment`s |
| `txn.key()`, `txn.val()` | Removed: use the segment `get` returns, or the cursor's `key()` and `val()` |
| `Stat`, `EnvInfo` and `Meta.Version` fields, such as `db.stat(txn).entries` and `Meta.version().major` | Records with the same names as methods, such as `db.stat(txn).entries()` and `Meta.version().major()` |
| `Txn.EnvIsReadOnly`, `Txn.IncompatibleParent`, `Env.InvalidCopyDestination` | `Txn.EnvIsReadOnlyException`, `Txn.IncompatibleParentException`, `Env.InvalidCopyDestinationException` |
| `dbi.reserve(...)`, `cursor.reserve(...)` returning a buffer to fill | The same, returning a writable `MemorySegment` |
| `EntryConsumer<T>.accept(T key, T val)` | `EntryConsumer.accept(MemorySegment key, MemorySegment val)` |
| `ComparatorFactory<T>` returning `Comparator<T>` | `ComparatorFactory` returning `KeyComparator` |
| `ByteBufferProxy.AbstractByteBufferProxy.compareLexicographically` and the other proxies' helpers | `KeyComparators.lexicographic()`, `LexicographicKeyComparator`, `LexicographicKeyComparatorWithMismatch` and `IntegerKeyUnsignedComparator` |
| `-Dlmdbjava.disable.checks=true` | `-Dlmdbjava.checks=none` |
| `cursor.get(key, val, SeekOp.MDB_GET_BOTH)` and `MDB_GET_BOTH_RANGE` | `GetBothOp.MDB_GET_BOTH` and `MDB_GET_BOTH_RANGE` |
| `dbi.reserve(txn, key, size, flag1, flag2)` | `dbi.reserve(txn, key, size, PutFlagSet.of(flag1, flag2))` |
| `dbi.listFlags(txn)` returning a `List<DbiFlags>` | Returns a `DbiFlagSet` |
| Opening an existing named database with flags other than those stored, which LMDB ignored | Throws `Dbi.FlagMismatchException`, naming the stored flags. `MDB_CREATE` is not stored, so it can always be given |
| Opening the unnamed database with persistent flags other than those stored | Throws `Dbi.FlagMismatchException` if it holds entries, or if it is empty and the flags leave out any stored ones |
| `Env.SHOULD_CHECK` and the `*_PROP` constants on `Env` and `TargetName` | `SystemProperties` constants; `SHOULD_CHECK` is no longer public |
| Methods deprecated in 0.10.0, such as `Env.open(File, ...)`, `env.openDbi(...)` and flag varargs | Removed: use the replacements the [0.10.0 release notes](release-notes-0.10.0.md) give |

Builders, `KeyRange`, `Env.read`, `write`, `readValue`, `writeValue`, `Dbi.forEach`, `Dbi.stream` and the comparator choices are as in 0.10.0.

## Step by step

### Buffers

Convert at the edge of your code, where buffers meet LmdbJava:

| 0.10.0 | Into LmdbJava 1.0.0 | Out of LmdbJava 1.0.0 |
|---|---|---|
| direct `ByteBuffer` | `MemorySegment.ofBuffer(buffer)`, over its position to limit | `segment.asByteBuffer()` |
| `byte[]` | `MemorySegment.ofArray(bytes)` | `segment.toArray(JAVA_BYTE)` |
| Agrona `DirectBuffer`, Netty `ByteBuf` | through their `ByteBuffer` views | `segment.asByteBuffer()`, wrapped |

A segment over a `byte[]` or a heap `ByteBuffer` can be passed as a key or value: LmdbJava copies it into native memory for the call. A native segment avoids that copy, so for keys in a hot path, allocate one once per thread and rewrite it, as you would a direct `ByteBuffer`:

```java
// 0.10.0
ByteBuffer key = ByteBuffer.allocateDirect(8);
key.putLong(0, id);

// 1.0.0
MemorySegment key = arena.allocate(8);
key.set(BE_LONG, 0, id);
```

For keys of several lengths, keep one buffer of `env.maxKeySize()` bytes and pass a slice: `db.get(txn, buffer.asSlice(0, length))`.

`segment.asByteBuffer()` is big-endian, like any new `ByteBuffer`, and read-only for a segment LmdbJava returned.

With `MDB_NOTLS`, a read-only transaction's keys and values belong to a shared arena that can be closed. The JDK refuses the native address of a `ByteBuffer` view over such a segment, so a library that reads a buffer through its address fails on these views, with `UnsupportedOperationException`. Examples are zero-allocation-hashing's `hashBytes(ByteBuffer)` and Kryo's unsafe input. Pass the `MemorySegment` to libraries that accept one, or copy the value first.

### Reading

`Dbi.get` returns the value as a segment bounded to its size and read-only: reading past its end, or writing to it, throws rather than crashing the JVM. It is LMDB's own memory, so it is valid until the transaction ends, or in a write transaction until the next write, as the buffer was in 0.10.0. Copy what must outlive that:

```java
// 0.10.0
ByteBuffer v = db.get(txn, key);
long total = v == null ? 0 : v.getLong(0);

// 1.0.0
MemorySegment v = db.get(txn, key);
long total = v == null ? 0 : v.get(BE_LONG, 0);

byte[] copy = v.toArray(JAVA_BYTE);           // outlives the transaction
long size = db.get(txn, key, into);          // or copy into your own segment
```

With checks on, which is the default, every key and value also belongs to its transaction: reading one after the transaction ends, or on another thread, throws. With `lmdbjava.checks=none` that check is skipped, and such a read can crash the JVM as it could in 0.10.0. With `MDB_NOTLS` or `MDB_NOLOCK`, a read-only transaction's segments belong to the environment instead, so a late read returns whatever that page now holds but cannot crash. Run your tests with checks on.

### Iterating

`iterate`, `forEach` and `stream` work as in 0.10.0. Each entry's key and value are views that the next entry replaces, so copy any you need later:

```java
try (CursorIterable it = db.iterate(txn, KeyRange.builder().startInclusive(start).build())) {
  for (CursorIterable.KeyVal kv : it) {
    sum += kv.val().get(BE_LONG, 0);
  }
}
```

### Writing

`put`, `delete` and the transaction helpers are unchanged apart from their types. `reserve` returns a writable segment of the reserved size, to fill before the transaction's next write:

```java
// 0.10.0
db.reserve(txn, key, 16).putLong(0, id).putLong(8, count);

// 1.0.0
MemorySegment out = db.reserve(txn, key, 16);
out.set(BE_LONG, 0, id);
out.set(BE_LONG, 8, count);
```

`Cursor.putMultiple(key, values, count)` stores `count` equal-sized elements. With checks on, a count that does not divide the values' size throws `IllegalArgumentException`.

### Comparators

A comparator now implements `KeyComparator`, which compares two `MemorySegment`s. Wrap an existing `Comparator<MemorySegment>` with `KeyComparator.fromComparator`:

```java
Dbi db = env.dbiBuilder()
    .name("by-name")
    .callbackComparator(flags -> KeyComparator.fromComparator(myComparator))
    .flags(MDB_CREATE)
    .open();
```

`KeyComparators.lexicographic()` and `ComparatorFactories.defaultComparatorFactory()` give LMDB's own key orders as a `KeyComparator`/`ComparatorFactory` without wrapping.

A callback comparator should not throw, as LMDB calls it from C and an exception cannot unwind through LMDB. If it does, LmdbJava returns 0 to LMDB and keeps the exception. When the transaction then commits, it aborts instead, and the commit, abort or close throws `Dbi.ComparatorException` with your exception as its cause.

## Removed

* `BufferProxy` and its implementations: `ByteBufferProxy` (`PROXY_OPTIMAL`, `PROXY_SAFE`), `DirectBufferProxy`, `ByteBufProxy` and `ByteArrayProxy`, and with them `Env.builder(BufferProxy)`.
* Every method deprecated in 0.10.0.
* The `lmdbjava.disable.unsafe` property, as there is no `Unsafe`.
* `SeekOp.getCode()`, `GetOp.getCode()`, `Dbi.getNameBytes`, `TargetName`, `ReferenceUtil` and `ByteBufferProxy.BufferMustBeDirectException`.
* Subclassing `LmdbException` or `LmdbNativeException`, which are now sealed.

The [Tutorial](../src/test/java/org/lmdbjava/TutorialTest.java) shows the 1.0.0 API in full.
