# Introduction

LMDB generally has no structural understanding of the data being persisted. Keys and values are just arrays of bytes, and it is up to you to encode them as you see fit. However, because LMDB is an **ordered** key store, there are some important factors to consider when deciding how to structure your keys:

1. LMDB needs to "understand" them well enough to store and retrieve them in the intended order
2. Significant space and performance optimisations occur if keys are inserted in order
3. Space optimisations occur if using numeric keys with native CPU endianness and size

This page discusses these issues so you are better placed to design your keys.

# Keys as Memory Segments

In lmdbjava2 a key is a `java.lang.foreign.MemorySegment`, and LMDB stores exactly `key.byteSize()` bytes. There is no position or limit as with a `ByteBuffer`: the segment's size is the key's size. Segments you pass in must be native segments, such as those allocated from an `Arena`; a heap segment wrapping a `byte[]` is refused with an exception.

When keys vary in size, do not allocate a new segment for each one. Keep one buffer per thread, as large as the largest key, write the key at its start, and pass a slice of exactly the key's length:

```java
import static org.lmdbjava2.Codec.BE_LONG; // big-endian, unaligned

// One buffer per thread, from an arena that is freed when the thread is done with it
MemorySegment keyBuffer = Arena.ofAuto().allocate(env.getMaxKeySize());

// The string's UTF-8 bytes, written without allocating
int length = Codec.writeUtf8(keyBuffer, 0, "example");
MemorySegment key = keyBuffer.asSlice(0, length);

Entry found = db.find(txn, key);
if (found != null) {
  long count = found.val(BE_LONG, 0);
}
```

The JIT removes the slice's allocation when the slice does not escape. Allocate the buffer from an arena that frees it when its thread is finished with it, such as `Arena.ofAuto()` or an arena the thread closes. A buffer from a long-lived shared arena is freed only when that arena is closed, so buffers for many short-lived threads would pile up until then.

Passing the whole buffer instead of a slice stores a different, longer key padded with whatever follows the key in the buffer.

Keys read back from LMDB can be read without creating a segment through `Entry`: `keySize()`, `key(layout, offset)`, `copyKey(...)` and `keyMismatch(segment)`. `Entry.key()` returns a segment, which is a new object on each call. Either way, a key read from LMDB is valid only while its transaction (and, for a cursor or iterator, its current position) lasts.

# Encoding Numbers and Strings

LMDB stores and returns exactly the bytes it is given, so data written by any program reads back unchanged. Whether it *means* the same depends on encoding it the same way, and two defaults of the Foreign Function and Memory API differ from what Java code using `ByteBuffer`, including LmdbJava code, usually did. A mismatch does not fail: numbers read back wrong, keys are not found, and a put adds a near-duplicate key beside the old one.

`org.lmdbjava2.Codec` holds the encodings that match:

| To | Use | Not |
|---|---|---|
| Write or read a number as a `ByteBuffer` does | `Codec.BE_LONG`, `BE_INT`, `BE_SHORT`, `BE_DOUBLE`, `BE_FLOAT` | `JAVA_LONG` and its kin: native order (little-endian on x86 and ARM) |
| Read a number LMDB returned | the `Codec` layouts, or a `_UNALIGNED` layout | `JAVA_LONG`, `JAVA_INT`: they require aligned addresses, and LMDB's keys and values are not aligned, so they throw |
| Make a string key or value | `Codec.utf8(arena, s)`, or `Codec.writeUtf8(buffer, offset, s)` into a buffer you reuse | `arena.allocateFrom(s)` or `segment.setString(...)`: they add a terminating zero byte, making a different, longer key |
| Read a string LMDB returned | `entry.keyUtf8()`, `entry.valUtf8()`, or `Codec.utf8(segment)` | `segment.getString(0)`: it looks for a terminating zero, which stored strings do not have |

```java
import static org.lmdbjava2.Codec.BE_LONG;

MemorySegment keyBuffer = Arena.ofAuto().allocate(env.getMaxKeySize()); // one per thread

// Write: a string key and a big-endian count
int length = Codec.writeUtf8(keyBuffer, 0, "apples");
MemorySegment key = keyBuffer.asSlice(0, length);
db.reserve(txn, key, Long.BYTES).set(BE_LONG, 0, 42L);

// Read
Entry found = db.find(txn, key);
if (found != null) {
  String name = found.keyUtf8();      // creates a String
  long count = found.val(BE_LONG, 0); // creates nothing
}
```

Native-order layouts are right in one case: integer keys in a database opened with `MDB_INTEGERKEY`, described under [Numeric Keys](#numeric-keys). For a charset other than UTF-8, encode with `s.getBytes(charset)` and decode with `new String(bytes, charset)`, copying through `Entry.copyKey(byte[], int)` or `copyVal(byte[], int)`.

# Simple Keys

Every entry in an LMDB database is identified by its immutable key. A key need only be distinct within its `Dbi`, so different `Dbi`s can hold identical keys. Once inserted, a key cannot be changed, although you can delete the entry and insert a new one with a different key.

A key is limited in length, as reported by `Env.getMaxKeySize()`. The limit defaults to 511 bytes and is set when the LMDB native library is compiled. The libraries in the `org.lmdbjava:native` artifact are compiled with default settings, so the 511 byte limit applies. You can compile and use your own LMDB library if required; the [Deployment](deployment.md) page lists the system properties that select which native library is loaded.

LMDB internally maintains a B+ Tree that reflects the order of your keys. By default LMDB decides where a key belongs by comparing its raw bytes with those of other keys in the `Dbi`. For example, in a small database using a single byte for a key, 'a' would sort before 'b'. Likewise '1' would appear before '2'.

Most keys are more complex. Say you used short strings as keys. For simple details like a name, "Catrina" would appear before "Sally". However "11" would appear **before** "2", which is probably undesirable. To resolve that you would need to zero-pad the strings, so "02" sorts before "11". Negative numbers need further work (one technique is to add a fixed offset to every number so the smallest expected negative value is stored as "0", or more likely a zero-padded "00000000").

It is usually undesirable to encode numbers as decimal strings, zero-padded or otherwise. Support for negative values is error-prone, and once you reach "99999999" you are already at the 8 byte storage cost of a 64-bit binary number, which can hold 18,446,744,073,709,551,616 different values (with proper support for negative values as well).

# Numeric Keys

For space efficiency, encode numeric keys in binary form. To do so you must choose an [endianness](https://en.wikipedia.org/wiki/Endianness). If a key is encoded little-endian in the default LMDB configuration, larger numbers will sort in the wrong order.

There are four ways to resolve this:

1. Never use multi-byte numbers
2. Explicitly encode numbers big-endian
3. Tell LMDB you are using native integers
4. Use a custom comparator

Avoiding multi-byte numeric keys is unrealistic in most cases, but is mentioned for completeness.

Encoding numbers big-endian is easy with a `ValueLayout` that sets the byte order. Once the number has been written, the segment's bytes sort correctly under LMDB's default comparator:

```java
import static org.lmdbjava2.Codec.BE_LONG; // big-endian, unaligned

MemorySegment key = arena.allocate(Long.BYTES);
key.set(BE_LONG, 0, 42L);
db.put(txn, key, val);
```

The same layout reads the number back without allocating, through `Entry.key(BE_LONG, 0)`. Note that big-endian two's complement sorts negative numbers after positive ones; flip the sign bit (`value ^ Long.MIN_VALUE`) when writing and reading if you need signed order.

LMDB also has special support for "native integers". These must all be the same size, either an unsigned `int` or a `size_t` (8 bytes, as lmdbjava2 supports only 64-bit platforms), and in the CPU's byte order. Create the `Dbi` with `DbiFlags.MDB_INTEGERKEY` and write the keys with a native-order layout such as `ValueLayout.JAVA_LONG_UNALIGNED`:

```java
Dbi db = env.dbiBuilder()
    .name("by-id")
    .defaultComparator()
    .flags(DbiFlagSet.of(MDB_CREATE, MDB_INTEGERKEY))
    .open();

MemorySegment key = arena.allocate(Long.BYTES);
key.set(JAVA_LONG_UNALIGNED, 0, 1_000L);
db.put(txn, key, val);
```

A database created this way can only be used on a machine of the same endianness, but LMDB compares its fixed-length keys as numbers, which benefits both ordered and unordered puts.

Finally, you can use a custom comparator, chosen when the `Dbi` is opened with `DbiBuilder`:

```java
Dbi db = env.dbiBuilder()
    .name("custom")
    .callbackComparator(flags -> (a, b) -> /* compare a and b */ 0)
    .flags(MDB_CREATE)
    .open();
```

LMDB then calls the Java `Comparator<MemorySegment>` every time it compares two keys, so you can decode the keys however you wish. Be aware of the costs: each comparison is an upcall from C into Java, and a database with a callback comparator reads through the normal native bindings rather than the faster critical ones. The comparator must not throw, as an exception cannot unwind through LMDB's C frames and the JVM will end. The unnamed database cannot have a callback comparator. `KeyComparators` offers Java comparators that match LMDB's own ordering, should you need them elsewhere.

`DbiBuilder` also offers `defaultComparator()`, `nativeComparator()` and `iteratorComparator(...)`, which leave the order to LMDB and differ only in how `CursorIterable` checks range keys. See their Javadoc for details.

# Multi-Part Keys

Imagine we need to capture details about a series of web sites. The simplest key would consist of the web address string and a "last refresh" timestamp. Given the discussion of numbers above, we will encode the timestamp as a big-endian count of milliseconds since the epoch.

Because the key has two components, we need to decide how to separate them. It is typical either to use a separator character (eg a pipe or comma) or to place each component at a fixed offset. A fixed offset is awkward here: you would either put the web address first and decide up front the maximum length of any web address, or put the timestamp first and lose the ability to efficiently iterate the refresh times of one web address. A separator is better in this case, assuming the usual workload iterates by web address (not timestamp). A `KeyRange.prefix(...)` range then iterates every key that starts with a given web address and separator.

An alternative is to model the data differently. A "web address" `Dbi` could be keyed on the web address, with a value holding a convenient `long` identifier for that address. A "visits by address" `Dbi` would then use a fixed-offset key of the `long` identifier (first 8 bytes) followed by the visit timestamp (last 8 bytes). Maintaining such multi-`Dbi` relationships is safe, as `Txn`s are atomic. With such a key you can quickly seek to the first visit to a web address and move the cursor forward, or to the last visit (by using the identifier with `Long.MAX_VALUE` as the timestamp and iterating backwards). The downside is the first lookup to obtain the identifier for a web address. The benefit is shorter, fixed-length keys in the larger table.

If you need to review which sites were refreshed over a period, you could add a "visits by time" `Dbi` keyed on the visit timestamp (first 8 bytes) and web address identifier (last 8 bytes). Its value would be the same as in "visits by address", so no further lookup is needed for the value. If space matters more than retrieval speed, "visits by time" could instead be keyed on the timestamp alone, with a value listing the web address identifiers visited in that millisecond.

# Conclusion

LMDB offers substantial flexibility in how you structure your keys. You need to be aware of the key length limit and endianness when encoding multi-byte numbers, and decide how to separate the components of multi-part keys. Each `Dbi` accepts `DbiFlags`, which can optimise for native integer keys (along with other settings such as allowing duplicate keys), and you can supply a custom comparator if required.

Deciding how to structure your keys (and `Dbi`s) is much easier if you know the expected access patterns. It is optimal to seek to a key and then move a `Cursor` forward or backward from there without fetching records from other `Dbi`s. Ideally your keys also let you insert data in that same order, as this significantly improves insertion speed and disk space consumption.

These are ideal situations, and application requirements often prevent them. Bear in mind that one of LMDB's most compelling features is its ability to iterate efficiently forward or backward, and key design is how you achieve that.
