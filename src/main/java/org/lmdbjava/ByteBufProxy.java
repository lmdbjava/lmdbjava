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
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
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
 * <p>This proxy requires Netty's {@code PooledUnsafeDirectByteBuf}, so Netty must be permitted to
 * use {@code sun.misc.Unsafe}. Netty 4.2 does not use it by default on Java 25 and later, so there
 * set the system property {@code io.netty.noUnsafe=false}, or initialising {@link #PROXY_NETTY}
 * throws {@link IllegalStateException}. Buffers Netty's leak detector wraps are supported: the
 * proxy writes the wrapped buffer's fields and releases the wrapper, so leak tracking still works.
 * At the {@code ADVANCED} and {@code PARANOID} levels Netty records an access trace for each read
 * of a tracked buffer, which slows every lookup; use those levels for diagnosis only.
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

  private static final String FIELD_NAME_ADDRESS = "memoryAddress";
  private static final String FIELD_NAME_LENGTH = "length";
  private static final String FIELD_NAME_MAX_CAPACITY = "maxCapacity";
  private static final String NAME = "io.netty.buffer.PooledUnsafeDirectByteBuf";
  private static final MemoryManager MEM_MGR = RUNTIME.getMemoryManager();

  /**
   * Per-thread scratch buffer for {@link #prefixSuccessor}, grown as needed. It wraps a JDK direct
   * buffer so the memory is reclaimed by GC and never needs releasing.
   */
  private static final ThreadLocal<ByteBuf> SUCCESSOR =
      ThreadLocal.withInitial(() -> newSuccessor(64));

  private static ByteBuf newSuccessor(final int capacity) {
    return Unpooled.wrappedBuffer(ByteBuffer.allocateDirect(capacity));
  }

  private final long lengthOffset;
  private final long addressOffset;
  private final long maxCapacityOffset;

  private final PooledByteBufAllocator nettyAllocator;

  private ByteBufProxy() {
    this(DEFAULT);
  }

  /**
   * Constructs a buffer proxy for use with Netty.
   *
   * <p>Create one proxy per allocator and share it between environments. Each thread that uses a
   * proxy keeps a few of its buffers for reuse until the thread ends, even once the proxy is no
   * longer used, so a proxy created and discarded repeatedly on long-lived threads holds more
   * buffers each time.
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
      final Field maxCapacity = findField(NAME, FIELD_NAME_MAX_CAPACITY);
      addressOffset = UNSAFE.objectFieldOffset(address);
      lengthOffset = UNSAFE.objectFieldOffset(length);
      maxCapacityOffset = UNSAFE.objectFieldOffset(maxCapacity);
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
    final ByteBuf bb = nettyAllocator.directBuffer();
    // A buffer sampled by Netty's leak detector comes back inside a leak-aware wrapper. Keep the
    // wrapper, so releasing it closes the leak record; out() writes the fields of real(bb).
    if (NAME.equals(real(bb).getClass().getName())) {
      return bb;
    }
    bb.release();
    throw new IllegalStateException("Netty buffer must be " + NAME);
  }

  /** The buffer whose fields out() writes: the one a leak-aware wrapper wraps, else the buffer. */
  private static ByteBuf real(final ByteBuf buffer) {
    final ByteBuf unwrapped = buffer.unwrap();
    return unwrapped == null ? buffer : unwrapped;
  }

  @Override
  public Comparator<ByteBuf> getComparator(final DbiFlagSet dbiFlagSet) {
    requireForwardKeyOrder(dbiFlagSet);
    if (dbiFlagSet.isSet(DbiFlags.MDB_INTEGERKEY)) {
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
    ptr.putAddress(STRUCT_FIELD_OFFSET_SIZE, size);
    ptr.putAddress(STRUCT_FIELD_OFFSET_DATA, pointer.address());
    return pointer;
  }

  @Override
  protected ByteBuf out(final ByteBuf buffer, final Pointer ptr) {
    final long ptrAddr = ptr.address();
    final long addr = UNSAFE.getLong(ptrAddr + STRUCT_FIELD_OFFSET_DATA);
    final int size = bufferSize(UNSAFE.getLong(ptrAddr + STRUCT_FIELD_OFFSET_SIZE));
    final ByteBuf real = real(buffer);
    UNSAFE.putLong(real, addressOffset, addr);
    UNSAFE.putInt(real, lengthOffset, size);
    UNSAFE.putInt(real, maxCapacityOffset, size);
    buffer.clear().writerIndex(size);
    return buffer;
  }

  @Override
  void reuse(final ByteBuf buffer) {
    // Point a kept buffer at no memory, so a caller reading it after its transaction or cursor
    // closed gets an IndexOutOfBoundsException rather than memory LMDB may have freed or unmapped.
    // That relies on Netty's bounds checks; with io.netty.buffer.checkBounds=false such a read
    // dereferences address 0 and crashes the JVM, as reading unmapped LMDB memory could.
    // The fields belong to PooledUnsafeDirectByteBuf, so write those of a wrapped buffer if
    // wrapped.
    final ByteBuf unwrapped = buffer.unwrap();
    final ByteBuf real = unwrapped == null ? buffer : unwrapped;
    UNSAFE.putLong(real, addressOffset, 0L);
    UNSAFE.putInt(real, lengthOffset, 0);
    UNSAFE.putInt(real, maxCapacityOffset, 0);
    buffer.clear();
  }

  @Override
  boolean isEmpty(final ByteBuf buffer) {
    return buffer.readableBytes() == 0;
  }

  @Override
  protected boolean containsPrefix(final ByteBuf buffer, final ByteBuf prefixBuffer) {
    final int length = prefixBuffer.readableBytes();
    if (buffer.readableBytes() < length) {
      return false;
    }
    return ByteBufUtil.equals(
        buffer, buffer.readerIndex(), prefixBuffer, prefixBuffer.readerIndex(), length);
  }

  @Override
  protected ByteBuf prefixSuccessor(final ByteBuf buffer) {
    if (buffer == null) {
      return null;
    }
    final int start = buffer.readerIndex();
    for (int i = buffer.writerIndex() - 1; i >= start; i--) {
      final byte b = buffer.getByte(i);
      if (b != (byte) 0xFF) {
        // Drop any trailing 0xFF bytes and increment the new last byte, giving the tight prefix
        // successor (e.g. {0x01,0xFF} -> {0x02}).
        final int length = i - start + 1;
        ByteBuf successor = SUCCESSOR.get();
        if (successor.capacity() < length) {
          successor = newSuccessor(Math.max(length, successor.capacity() * 2));
          SUCCESSOR.set(successor);
        }
        successor.setIndex(0, length);
        successor.setBytes(0, buffer, start, length);
        successor.setByte(length - 1, (byte) (b + 1));
        return successor;
      }
    }
    // Empty, or every byte is 0xFF: no successor exists.
    return null;
  }
}
