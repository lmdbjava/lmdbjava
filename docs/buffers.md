# Introduction

As mentioned on the [Is LMDB A Good Fit?](is-lmdb-a-good-fit.md) page, LMDB is a key-value store that works with arbitrary arrays of bytes that you define. LmdbJava passes these to and from LMDB as `MemorySegment`s, the JDK's standard type for memory on and off the heap. Earlier versions supported several buffer types (`ByteBuffer`, `byte[]`, Agrona and Netty) through a `BufferProxy`. LmdbJava 1.x has one API and no runtime dependencies beyond the JDK and LMDB.

# Passing Keys and Values

Any `MemorySegment` can be passed as a key or value. A native segment, such as one allocated from an `Arena` or made with `MemorySegment.ofBuffer` over a direct `ByteBuffer`, is passed to LMDB as it is. A heap segment, such as one made with `MemorySegment.ofArray`, is first copied into native memory LmdbJava holds for the transaction or cursor. Heap segments are therefore convenient but a little slower.

Encode strings with `MemorySegment.ofArray(string.getBytes(UTF_8))` or similar. `Arena.allocateFrom(String)` adds a terminating zero byte for C, which would become part of the key or value.

# Reading Keys and Values

The keys and values LmdbJava returns, from `Dbi.get`, a `Cursor` or a `CursorIterable`, point into LMDB's memory map. Each is read-only and bounded to its entry. It is only valid until its transaction ends, and in a write transaction only until the next write. Copy anything needed for longer, for example with `segment.toArray(ValueLayout.JAVA_BYTE)` or `MemorySegment.copy`. `Dbi.get(txn, key, into)` copies a value straight into memory you own. It allocates nothing whether or not the JIT inlines the call, so for small values read in a hot loop, reuse one `into` segment per thread and check the size it returns against `into.byteSize()`.

With `lmdbjava.checks=all`, the default, using a returned segment after its transaction ends throws an exception. With `lmdbjava.checks=none` it is not checked and, as in C, can crash the JVM. See [System Properties](system-properties.md).

# Converting From 0.x Buffers

| 0.x | 1.x |
|---|---|
| direct `ByteBuffer` | `MemorySegment.ofBuffer(buffer)` in, `segment.asByteBuffer()` out |
| `byte[]` | `MemorySegment.ofArray(bytes)` in, `segment.toArray(JAVA_BYTE)` out |
| Agrona `DirectBuffer`, Netty `ByteBuf` | through their `ByteBuffer` views |

# Encoding Numbers

`MemorySegment` reads and writes numbers through a `ValueLayout`, which sets the byte order. Keys sort as unsigned bytes by default, so numbers in keys are usually written Big Endian, for example `segment.set(JAVA_LONG_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN), 0, value)`. See [Keys](keys.md).
