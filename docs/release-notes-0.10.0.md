Most code written for 0.9 compiles and runs unchanged on 0.10.0. Several methods are deprecated in favour of new builders and flag sets. The deprecated methods still work, but they will be removed in a future release, so we recommend migrating when convenient.

## Opening an `Env`

The static `Env.open(File, int, EnvFlags...)` method and the `File` based `Env.Builder.open(...)` methods are deprecated. Create an `Env` with `Env.builder()` or `Env.builder(BufferProxy)`, configure the builder, then call `open(Path)`. Builders now use plain names, so `Env.create()` and the builder's `setMapSize`, `setMaxDbs` and `setMaxReaders` are deprecated in favour of `Env.builder()`, `mapSize`, `maxDbs` and `maxReaders`.

Before:

```java
final Env<ByteBuffer> env = Env.create()
    .setMapSize(10_485_760)
    .setMaxDbs(1)
    .open(new File("/tmp/my.db"), MDB_NOSUBDIR);
```

After:

```java
final Env<ByteBuffer> env = Env.builder()
    .mapSize(10, ByteUnit.MEBIBYTES)
    .maxDbs(1)
    .flags(MDB_NOSUBDIR)
    .open(Paths.get("/tmp/my.db"));
```

The builder provides `filePermissions(int)`, which replaces the `mode` argument of the deprecated `open` method. It accepts environment flags with `flags`, as varargs or a flag set, which replaces any flags already set. Flags chosen conditionally can be collected in an `EnumSet` and passed as `EnvFlagSet.of(set)`. More information about flags is in the [Flags](#flags) section below.

LMDB has always required every transaction to be closed before its environment. This release detects and enforces more of that requirement, and `Env.close()` now throws `Env.EnvInUseException` if transactions are still open. Using try-with-resources for each `Txn` is the simplest way to close them in time. The check is skipped when the `lmdbjava.disable.checks` system property is set to `true`.

## Accessor names

Accessors drop `get`, as records do. `Env.getMaxKeySize()`, `Env.getDbiNames()`, `Dbi.getName()`, `Txn.getId()`, `Txn.getParent()`, `KeyRange.getStart()`, `KeyRange.getStop()`, `MaskedFlag.getMask()` and `LmdbNativeException.getResultCode()` are deprecated in favour of `maxKeySize()`, `dbiNames()`, `name()`, `id()`, `parent()`, `start()`, `stop()`, `mask()` and `resultCode()`. `GetOp.getCode()` and `SeekOp.getCode()` are deprecated without a replacement, as LMDB's codes are internal. Boolean queries keep `isX`. The static `MaskedFlag.mask(...)` helper is now `MaskedFlag.combine(...)`, so `mask` names only the per-flag accessor and `MaskedFlag::mask` works as a method reference. Its `Stream` and `boolean` overloads have been removed: pass the flags, or a `Collection` of them, to `combine(...)` instead.

## Opening a `Dbi`

All `Env.openDbi(...)` methods are deprecated. Open a `Dbi` with the builder returned by `Env.dbiBuilder()`.

Before:

```java
final Dbi<ByteBuffer> db = env.openDbi("db1", MDB_CREATE);
```

After:

```java
final Dbi<ByteBuffer> db = env.dbiBuilder()
    .name("db1")
    .defaultComparator()
    .flags(MDB_CREATE)
    .open();
```

Use `unnamed()` instead of `name` for the unnamed database. To open a `Dbi` within an existing transaction, call `txn(txn)` before `open()`, then commit that transaction as before.

The builder requires a choice of comparator. Use `defaultComparator()` unless you previously supplied your own comparator, in which case see [Comparators](#comparators) below.

## Flags

Methods taking flags as varargs, such as `Dbi.put(Txn, T, T, PutFlags...)`, are deprecated in favour of overloads taking a flag set (`EnvFlagSet`, `DbiFlagSet`, `TxnFlagSet`, `PutFlagSet` or `CopyFlagSet`). A flag set computes the mask LMDB needs once, rather than on every call.

Each flag enum is itself a flag set, so code passing no flags or a single flag needs no change. For several flags, create a flag set with `of(...)` and ideally hold it in a `static final` field for reuse.

```java
private static final PutFlagSet APPEND_NEW_DUP = PutFlagSet.of(MDB_APPENDDUP, MDB_NODUPDATA);

db.put(txn, key, val, MDB_NOOVERWRITE);  // a single flag, unchanged
db.put(txn, key, val, APPEND_NEW_DUP);   // several flags
```

## Comparators

LmdbJava now compares keys unsigned by default, consistent with LMDB's own ordering, and `DbiFlags.MDB_UNSIGNEDKEY` has been removed. Simply remove that flag from your code. If you relied on `KeyRange` scans comparing keys signed, which was the default without `MDB_UNSIGNEDKEY`, ranges whose keys contain bytes of `0x80` or above will now return different entries.

The `Dbi` builder offers four comparator choices.

* `defaultComparator()` compares range keys with LmdbJava's Java comparators, which match LMDB's order. This is the fastest choice.
* `nativeComparator()` compares range keys by calling LMDB's own `mdb_cmp`, at a small cost.
* `callbackComparator(ComparatorFactory)` makes LMDB call your comparator for all comparisons, so it controls the order keys are stored in. It is slower, as LMDB calls back to Java.
* `iteratorComparator(ComparatorFactory)` uses your comparator for range keys only. It must order keys exactly as LMDB does, or range iteration will return the wrong entries, so avoid it unless you understand the risks.

A `ComparatorFactory` receives the `Dbi`'s flags once, when the `Dbi` is opened, and returns the `Comparator` to use. An existing comparator can simply be wrapped in a lambda.

Before:

```java
final Dbi<ByteBuffer> db = env.openDbi("db2", myComparator, true, MDB_CREATE);
```

After:

```java
final Dbi<ByteBuffer> db = env.dbiBuilder()
    .name("db2")
    .callbackComparator(flags -> myComparator)
    .flags(MDB_CREATE)
    .open();
```

The deprecated methods map to the builder as follows.

| Deprecated                                        | Builder                                   |
|---------------------------------------------------|-------------------------------------------|
| `openDbi(name, flags)`                            | `defaultComparator()`                     |
| `openDbi(name, comparator, flags)`                | `iteratorComparator(flags -> comparator)` |
| `openDbi(name, comparator, true, flags)`          | `callbackComparator(flags -> comparator)` |
| `openDbi(txn, name, comparator, nativeCb, flags)` | As above, plus `txn(txn)`                 |

If you called `openDbi` with `nativeCb` set to `true` but no comparator, LMDB stored that database in signed key order. That call is now rejected and LmdbJava no longer provides signed comparators, so supply your own signed comparator with `callbackComparator` to keep reading the database in the order it was written.

### Comparator helpers and custom `BufferProxy` implementations

The public static comparison helpers have been renamed. `ByteArrayProxy.compareArrays`, `ByteBufferProxy.AbstractByteBufferProxy.compareBuff` and `DirectBufferProxy.compareBuff` are now `compareLexicographically`, and each proxy also has a `compareAsIntegerKeys` for `MDB_INTEGERKEY` databases. `ByteArrayProxy.compareArraysSigned` has been removed.

Custom `BufferProxy` implementations must implement `getComparator(DbiFlagSet)`, which replaces `getSignedComparator()` and `getUnsignedComparator()`. They must also implement `containsPrefix` and `prefixSuccessor`, which support the new prefix key ranges. `MaskedFlag.isPropagatedToLmdb()` has also been removed.

## Closing cursors

A read-only `Cursor` must now be closed before its `Txn` commits or aborts, as LMDB 1.x reads the freed transaction if it is closed afterwards (ITS#10791). `Cursor.close()` then throws `LmdbException`, with LMDB 0.9 too, so code behaves the same on both. Closing it while the transaction is reset is still allowed.

## New capabilities

0.10.0 also adds the following. They are optional, and existing code needs no changes to keep working.

### Transaction helpers

`Env` can now open and close a transaction for you. `read` and `readValue` run in a read-only transaction. `write` and `writeValue` run in a read-write transaction, committing it on return or aborting it if the code throws.

```java
env.write(txn -> db.put(txn, key, val));
long count = env.readValue(txn -> db.stat(txn).entries);
```

Buffers obtained in the transaction are valid only until it closes, so copy any data needed afterwards.

### Iterating without a cursor

`Dbi.forEach` visits every entry, or those in a `KeyRange`, and manages the cursor itself. `Dbi.stream` returns a `Stream` of the same entries, which must be closed.

```java
db.forEach(txn, (k, v) -> process(k, v));

try (Stream<CursorIterable.KeyVal<ByteBuffer>> entries = db.stream(txn, range)) {
  entries.forEach(kv -> process(kv.key(), kv.val()));
}
```

Each entry's key and value are reused as iteration advances, so copy any that are needed later. Do not make the stream parallel.

### Building key ranges

`KeyRange.builder()` builds a range from start and stop keys, each inclusive or exclusive, and replaces the bounded `KeyRange` factory methods, which are deprecated along with the public constructor, `getType()` and `KeyRangeType`. `all()`, `allBackward()`, `prefix()` and `prefixBackward()` remain:

```java
KeyRange<ByteBuffer> range =
    KeyRange.builder().startInclusive(from).stopExclusive(to).build();
```

### Prefix ranges

`KeyRange.prefix` and `KeyRange.prefixBackward` visit every key beginning with a prefix. They rely on LMDB's default key order, so they are rejected for databases using `MDB_REVERSEKEY`, `MDB_INTEGERKEY` or a callback comparator.

### Running on LMDB 1.x

0.10.0 still embeds LMDB 0.9, but it also runs on LMDB 1.x. To use LMDB 1.x, depend on a 1.x release of `org.lmdbjava:native`, which replaces the embedded library:

```xml
<dependency>
  <groupId>org.lmdbjava</groupId>
  <artifactId>native</artifactId>
  <version>1.0.4-1</version>
</dependency>
```

Or set the `lmdbjava.native.lib` system property to the path of an LMDB 1.x library, such as one installed by your operating system.

0.10.0 only offers the functions LMDB 0.9 provides. The new LMDB 1.x functions, such as encryption, checksums and two-phase commit, will be added in a later release.

LMDB 1.x behaves differently in two ways that can affect existing code:

* It cannot drop the unnamed database while a named database is open, and `Dbi.drop()` then throws an `LmdbNativeException`
* It reports a larger maximum key size, which depends on the page size

#### Migrating data

LMDB 1.x uses a [new file format](http://www.lmdb.tech/doc/upgrading.html) and cannot open LMDB 0.9 databases: opening one throws `Env.FileInvalidException`. Export each environment with the LMDB 0.9 `mdb_dump` and import it with the LMDB 1.x `mdb_load`. Both are published in the `tools` archive of each [native release](https://github.com/lmdbjava/native#command-line-tools):

```bash
OLD=0.9.38-2
NEW=1.0.4-1
for v in $OLD $NEW; do
  curl -fLO https://repo1.maven.org/maven2/org/lmdbjava/native/$v/native-$v-tools.tar.gz
  tar xzf native-$v-tools.tar.gz
done
lmdbjava-native-$OLD-tools/x86_64-linux-gnu/mdb_dump -a -f env.dump /path/to/old-env
lmdbjava-native-$NEW-tools/x86_64-linux-gnu/mdb_load -a -f env.dump /path/to/new-env
```

Choose the directory for your platform, and add `-n` to both commands if the environment was opened with `MDB_NOSUBDIR`. `mdb_load -a` appends records in the order they were dumped, so databases that use a custom comparator keep their order. `mdb_dump -a` exports every named database but not records kept in the unnamed database. If an environment only uses the unnamed database, leave `-a` off `mdb_dump`. Records kept in the unnamed database beside named databases are not carried, so move them into a named database first. Keep the old environment until the new one has been checked, for example by comparing the entry counts `mdb_stat -a` reports for both.
