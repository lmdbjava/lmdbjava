/*
 * Copyright © 2016-2026 The LmdbJava Open Source Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.lmdbjava;

import static io.netty.buffer.PooledByteBufAllocator.DEFAULT;
import static java.lang.Class.forName;
import static java.util.Objects.requireNonNull;
import static org.lmdbjava.Library.RUNTIME;
import static org.lmdbjava.UnsafeAccess.UNSAFE;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Comparator;
import jnr.ffi.Pointer;
import jnr.ffi.provider.MemoryManager;

/**
 * A buffer proxy backed by Netty's {@link ByteBuf}.
 *
 * <p>This class requires {@link UnsafeAccess} and netty-buffer must be in the classpath.
 *
 * <p>{@link ByteBuf#nioBuffer()} does not reflect LMDB memory for buffers returned by this proxy.
 * Copy the readable bytes with {@link ByteBuf#getBytes(int, ByteBuffer)}, or use {@link
 * ByteBufferProxy} for zero-copy {@link ByteBuffer} access.
 */
public final class ByteBufProxy extends BufferProxy<ByteBuf> {

  /**
   * A proxy for using Netty {@link ByteBuf}. Guaranteed to never be null, although a class
   * initialization exception will occur if an attempt is made to access this field when Netty is
   * unavailable.
   */
  public static final BufferProxy<ByteBuf> PROXY_NETTY = new ByteBufProxy();

  private static final int BUFFER_RETRIES = 10;
  private static final String FIELD_NAME_ADDRESS = "memoryAddress";
  private static final String FIELD_NAME_LENGTH = "length";
  private static final String NAME = "io.netty.buffer.PooledUnsafeDirectByteBuf";
  private static final MemoryManager MEM_MGR = RUNTIME.getMemoryManager();
  private final long lengthOffset;
  private final long addressOffset;

  private final PooledByteBufAllocator nettyAllocator;

  private ByteBufProxy() {
    this(DEFAULT);
  }

  /**
   * Constructs a buffer proxy for use with Netty.
   *
   * @param allocator the Netty allocator to obtain the {@link ByteBuf} from
   */
  public ByteBufProxy(final PooledByteBufAllocator allocator) {
    super();
    this.nettyAllocator = allocator;

    try {
      final ByteBuf initBuf = this.allocate();
      initBuf.release();
      final Field address = findField(NAME, FIELD_NAME_ADDRESS);
      final Field length = findField(NAME, FIELD_NAME_LENGTH);
      addressOffset = UNSAFE.objectFieldOffset(address);
      lengthOffset = UNSAFE.objectFieldOffset(length);
    } catch (final SecurityException e) {
      throw new LmdbException("Field access error", e);
    }
  }

  /**
   * Lexicographically compare two buffers.
   *
   * @param o1 left operand (required)
   * @param o2 right operand (required)
   * @return as specified by {@link Comparable} interface
   */
  public static int compareLexicographically(final ByteBuf o1, final ByteBuf o2) {
    requireNonNull(o1);
    requireNonNull(o2);
    return o1.compareTo(o2);
  }

  /**
   * Buffer comparator specifically for 4/8 byte keys that are unsigned ints/longs, i.e. when using
   * MDB_INTEGER_KEY/MDB_INTEGERDUP. Compares the buffers numerically.
   *
   * @param o1 left operand (required)
   * @param o2 right operand (required)
   * @return as specified by {@link Comparable} interface
   */
  public static int compareAsIntegerKeys(final ByteBuf o1, final ByteBuf o2) {
    requireNonNull(o1);
    requireNonNull(o2);
    // Both buffers should be same length according to LMDB API.
    // From the LMDB docs for MDB_INTEGER_KEY
    // numeric keys in native byte order: either unsigned int or size_t. The keys must all be of the
    // same size.
    final int len1 = o1.readableBytes();
    final int len2 = o2.readableBytes();
    if (len1 != len2) {
      throw new RuntimeException(
          "Length mismatch, len1: "
              + len1
              + ", len2: "
              + len2
              + ". Lengths must be identical and either 4 or 8 bytes.");
    }
    if (len1 == 8) {
      final long lw;
      final long rw;
      if (ByteOrder.nativeOrder() == ByteOrder.LITTLE_ENDIAN) {
        lw = o1.getLongLE(o1.readerIndex());
        rw = o2.getLongLE(o2.readerIndex());
      } else {
        lw = o1.getLong(o1.readerIndex());
        rw = o2.getLong(o2.readerIndex());
      }
      return Long.compareUnsigned(lw, rw);
    } else if (len1 == 4) {
      final int lw;
      final int rw;
      if (ByteOrder.nativeOrder() == ByteOrder.LITTLE_ENDIAN) {
        lw = o1.getIntLE(o1.readerIndex());
        rw = o2.getIntLE(o2.readerIndex());
      } else {
        lw = o1.getInt(o1.readerIndex());
        rw = o2.getInt(o2.readerIndex());
      }
      return Integer.compareUnsigned(lw, rw);
    } else {
      return compareLexicographically(o1, o2);
    }
  }

  static Field findField(final String c, final String name) {
    Class<?> clazz;
    try {
      clazz = forName(c);
    } catch (final ClassNotFoundException e) {
      throw new LmdbException(c + " class unavailable", e);
    }
    do {
      try {
        final Field field = clazz.getDeclaredField(name);
        field.setAccessible(true);
        return field;
      } catch (final NoSuchFieldException e) {
        clazz = clazz.getSuperclass();
      }
    } while (clazz != null);
    throw new LmdbException(name + " not found");
  }

  @Override
  protected ByteBuf allocate() {
    for (int i = 0; i < BUFFER_RETRIES; i++) {
      final ByteBuf bb = nettyAllocator.directBuffer();
      if (NAME.equals(bb.getClass().getName())) {
        return bb;
      } else {
        bb.release();
      }
    }
    throw new IllegalStateException("Netty buffer must be " + NAME);
  }

  @Override
  public Comparator<ByteBuf> getComparator(final DbiFlagSet dbiFlagSet) {
    if (dbiFlagSet.areAnySet(DbiFlagSet.INTEGER_KEY_FLAGS)) {
      return ByteBufProxy::compareAsIntegerKeys;
    } else {
      return ByteBufProxy::compareLexicographically;
    }
  }

  @Override
  protected void deallocate(final ByteBuf buff) {
    buff.release();
  }

  @Override
  protected byte[] getBytes(final ByteBuf buffer) {
    final byte[] dest = new byte[buffer.capacity()];
    buffer.getBytes(0, dest);
    return dest;
  }

  @Override
  protected Pointer in(final ByteBuf buffer, final Pointer ptr) {
    final int size = buffer.writerIndex() - buffer.readerIndex();
    if (buffer.hasMemoryAddress()) {
      // Fast path: the buffer is direct, so point the MDB_val straight at its memory (zero copy).
      final long ptrAddr = ptr.address();
      UNSAFE.putLong(ptrAddr + STRUCT_FIELD_OFFSET_SIZE, size);
      UNSAFE.putLong(
          ptrAddr + STRUCT_FIELD_OFFSET_DATA, buffer.memoryAddress() + buffer.readerIndex());
      return null;
    }
    // Address-less buffer (any heap ByteBuf, incl. a heap-backed Netty 4.2 AdaptiveByteBuf):
    // buffer.memoryAddress() would throw UnsupportedOperationException (lmdbjava#261). Copy the
    // readable bytes into native scratch and point the MDB_val there — the same approach
    // ByteArrayProxy uses. The returned Pointer keeps that scratch reachable for the native call.
    return copyToNative(buffer, size, ptr);
  }

  @Override
  protected Pointer in(final ByteBuf buffer, final int size, final Pointer ptr) {
    if (!buffer.hasMemoryAddress()) {
      // The reserve path repoints the caller's buffer at LMDB-owned memory via out()'s field swap,
      // which only works on a direct PooledUnsafeDirectByteBuf. A heap buffer cannot be repointed,
      // so fail with a clear message instead of an opaque UnsupportedOperationException.
      throw new LmdbException(
          "ByteBuf reserve requires a direct buffer (hasMemoryAddress()==true)");
    }
    final long ptrAddr = ptr.address();
    UNSAFE.putLong(ptrAddr + STRUCT_FIELD_OFFSET_SIZE, size);
    UNSAFE.putLong(
        ptrAddr + STRUCT_FIELD_OFFSET_DATA, buffer.memoryAddress() + buffer.readerIndex());
    return null;
  }

  private static Pointer copyToNative(final ByteBuf buffer, final int size, final Pointer ptr) {
    final Pointer pointer = MEM_MGR.allocateDirect(size);
    final byte[] bytes = new byte[size];
    buffer.getBytes(buffer.readerIndex(), bytes);
    pointer.put(0, bytes, 0, size);
    ptr.putLong(STRUCT_FIELD_OFFSET_SIZE, size);
    ptr.putAddress(STRUCT_FIELD_OFFSET_DATA, pointer.address());
    return pointer;
  }

  @Override
  protected ByteBuf out(final ByteBuf buffer, final Pointer ptr) {
    final long ptrAddr = ptr.address();
    final long addr = UNSAFE.getLong(ptrAddr + STRUCT_FIELD_OFFSET_DATA);
    final long size = UNSAFE.getLong(ptrAddr + STRUCT_FIELD_OFFSET_SIZE);
    UNSAFE.putLong(buffer, addressOffset, addr);
    UNSAFE.putInt(buffer, lengthOffset, (int) size);
    buffer.clear().writerIndex((int) size);
    return buffer;
  }

  @Override
  boolean containsPrefix(final ByteBuf buffer, final ByteBuf prefixBuffer) {
    if (buffer.capacity() < prefixBuffer.capacity()) {
      return false;
    }
    return buffer.slice(0, prefixBuffer.capacity()).compareTo(prefixBuffer) == 0;
  }

  @Override
  ByteBuf incrementLeastSignificantByte(final ByteBuf buffer) {
    if (buffer == null || buffer.capacity() == 0) {
      return null;
    }

    // TODO : Endianness isn't known so we will need a different way to do this for LE systems,
    //  e.g. when using MDB_INTEGERKEY.
    // Start from the least significant byte (closest to limit)
    for (int i = buffer.capacity() - 1; i >= 0; i--) {
      final byte b = buffer.getByte(i);

      // Check if byte is not at max unsigned value (0xFF = 255 = -1 in signed)
      if (b != (byte) 0xFF) {
        // Copy up to and including index i, dropping any trailing 0xFF bytes, then increment.
        // This yields the tight prefix successor (e.g. {0x01,0xFF} -> {0x02}, not {0x02,0xFF}).
        final ByteBuf oneBigger = buffer.copy(0, i + 1);
        oneBigger.setByte(i, (byte) (b + 1));
        return oneBigger;
      }
    }

    // All bytes are at maximum value
    return null;
  }
}
