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

import static java.lang.Math.min;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Objects.requireNonNull;
import static org.lmdbjava.Library.RUNTIME;
import static org.lmdbjava.UnsafeAccess.UNSAFE;

import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Comparator;
import jnr.ffi.Pointer;
import jnr.ffi.provider.MemoryManager;

/**
 * Byte array proxy.
 *
 * <p>{@link Env#create(org.lmdbjava.BufferProxy)}.
 *
 * <p>Keys and values are copied to native memory for LMDB, and results are copied into new arrays.
 * Each key and value slot of a transaction or cursor reuses its native copy, growing it as needed,
 * so a copy is only valid until the next key or value is passed through the same slot. Copies use
 * {@link UnsafeAccess} when available, and jnr-ffi otherwise. On Java 24 and later the JVM prints a
 * one-time warning to standard error when this proxy is first used, as {@code sun.misc.Unsafe}
 * memory access is deprecated there; set the system property {@code lmdbjava.disable.unsafe=true}
 * to copy with jnr-ffi instead.
 *
 * <p>An open transaction or cursor keeps the native copy of the largest key or value passed through
 * each slot until it closes, so a very large value stays allocated for that long. When a pooled
 * transaction or cursor closes, copies up to 8 KiB are kept for reuse, at most 256 KiB per thread.
 */
public final class ByteArrayProxy extends BufferProxy<byte[]> {

  /** The byte array proxy. Guaranteed to never be null. */
  public static final BufferProxy<byte[]> PROXY_BA = new ByteArrayProxy();

  private static final MemoryManager MEM_MGR = RUNTIME.getMemoryManager();

  /** Smallest native copy, so small keys and values share one size and empty ones get memory. */
  private static final int MIN_COPY_CAPACITY = 64;

  /** Largest native copy a pooled {@link KeyVal} keeps when closed, to bound pooled memory. */
  private static final int MAX_RETAINED_COPY_SIZE = 8 * 1024;

  /** Whether {@link UnsafeCopy} works here. Decided once, as Unsafe may be disabled or denied. */
  private static final boolean UNSAFE_COPY = unsafeCopyAvailable();

  private ByteArrayProxy() {}

  private static boolean unsafeCopyAvailable() {
    try {
      return UnsafeCopy.BYTE_ARRAY_BASE_OFFSET >= 0;
    } catch (final LinkageError | RuntimeException e) {
      return false;
    }
  }

  /**
   * Lexicographically compare two byte arrays.
   *
   * @param o1 left operand (required)
   * @param o2 right operand (required)
   * @return as specified by {@link Comparable} interface
   */
  public static int compareLexicographically(final byte[] o1, final byte[] o2) {
    requireNonNull(o1);
    requireNonNull(o2);
    if (o1 == o2) {
      return 0;
    }
    final int minLength = min(o1.length, o2.length);

    for (int i = 0; i < minLength; i++) {
      final int lw = Byte.toUnsignedInt(o1[i]);
      final int rw = Byte.toUnsignedInt(o2[i]);
      final int result = Integer.compareUnsigned(lw, rw);
      if (result != 0) {
        return result;
      }
    }

    return o1.length - o2.length;
  }

  /**
   * Compare two byte arrays holding unsigned integer keys in native byte order, as used by {@link
   * DbiFlags#MDB_INTEGERKEY}.
   *
   * @param o1 left operand (required)
   * @param o2 right operand (required)
   * @return as specified by {@link Comparable} interface
   */
  public static int compareAsIntegerKeys(final byte[] o1, final byte[] o2) {
    requireNonNull(o1);
    requireNonNull(o2);
    if (o1.length != o2.length) {
      throw new RuntimeException(
          "Length mismatch, len1: "
              + o1.length
              + ", len2: "
              + o2.length
              + ". Lengths must be identical and either 4 or 8 bytes.");
    }
    if (o1.length == Long.BYTES) {
      return Long.compareUnsigned(nativeValue(o1), nativeValue(o2));
    } else if (o1.length == Integer.BYTES) {
      return Integer.compareUnsigned((int) nativeValue(o1), (int) nativeValue(o2));
    } else {
      return compareLexicographically(o1, o2);
    }
  }

  private static long nativeValue(final byte[] bytes) {
    final boolean littleEndian = ByteOrder.nativeOrder() == LITTLE_ENDIAN;
    long value = 0;
    for (int i = 0; i < bytes.length; i++) {
      final int index = littleEndian ? bytes.length - 1 - i : i;
      value = (value << Byte.SIZE) | Byte.toUnsignedInt(bytes[index]);
    }
    return value;
  }

  @Override
  protected byte[] allocate() {
    return new byte[0];
  }

  @Override
  protected void deallocate(final byte[] buff) {
    // byte arrays cannot be allocated
  }

  @Override
  protected byte[] getBytes(final byte[] buffer) {
    return Arrays.copyOf(buffer, buffer.length);
  }

  @Override
  public Comparator<byte[]> getComparator(final DbiFlagSet dbiFlagSet) {
    requireForwardKeyOrder(dbiFlagSet);
    if (dbiFlagSet.isSet(DbiFlags.MDB_INTEGERKEY)) {
      return ByteArrayProxy::compareAsIntegerKeys;
    } else {
      return ByteArrayProxy::compareLexicographically;
    }
  }

  @Override
  protected Pointer in(final byte[] buffer, final Pointer ptr) {
    return in(buffer, ptr, null);
  }

  @Override
  Pointer in(final byte[] buffer, final Pointer ptr, final Pointer previous) {
    final int length = buffer.length;
    final Pointer copy =
        previous != null && previous.size() >= length ? previous : allocateCopy(length);
    final long addr = copy.address();
    if (UNSAFE_COPY) {
      UnsafeCopy.in(buffer, addr, ptr.address());
    } else {
      copy.put(0, buffer, 0, length);
      ptr.putAddress(STRUCT_FIELD_OFFSET_SIZE, length);
      ptr.putAddress(STRUCT_FIELD_OFFSET_DATA, addr);
    }
    return copy;
  }

  /**
   * Allocate native memory for a copy of {@code length} bytes. Sizes up to {@link
   * #MAX_RETAINED_COPY_SIZE} round up to a power of two, so a reused copy grows rarely. The memory
   * is freed when the returned pointer is garbage collected. It is sliced to the capacity so that
   * {@link Pointer#size()} is the capacity, which {@link #in(byte[], Pointer, Pointer)} checks,
   * whatever size the memory manager reports for its own allocation.
   */
  private static Pointer allocateCopy(final int length) {
    final int capacity;
    if (length <= MIN_COPY_CAPACITY) {
      capacity = MIN_COPY_CAPACITY;
    } else if (length > MAX_RETAINED_COPY_SIZE) {
      capacity = length;
    } else {
      capacity = Integer.highestOneBit(length - 1) << 1;
    }
    // Not zeroed: every byte up to the length is overwritten before LMDB reads it
    return MEM_MGR.allocateDirect(capacity, false).slice(0, capacity);
  }

  @Override
  protected Pointer in(final byte[] buffer, final int size, final Pointer ptr) {
    throw new UnsupportedOperationException(
        "MDB_RESERVE is not supported for byte arrays, which cannot refer to LMDB memory");
  }

  @Override
  Pointer retainOnClose(final Pointer copy) {
    return copy != null && copy.size() <= MAX_RETAINED_COPY_SIZE ? copy : null;
  }

  @Override
  protected byte[] out(final byte[] buffer, final Pointer ptr) {
    if (UNSAFE_COPY) {
      return UnsafeCopy.out(ptr.address());
    }
    final long addr = ptr.getAddress(STRUCT_FIELD_OFFSET_DATA);
    final int size = bufferSize(ptr.getAddress(STRUCT_FIELD_OFFSET_SIZE));
    final Pointer pointer = MEM_MGR.newPointer(addr, size);
    final byte[] bytes = new byte[size];
    pointer.get(0, bytes, 0, size);
    return bytes;
  }

  /** Unsigned lexicographic comparison of the first {@code length} bytes of each array. */
  private static int compareLexicographically(final byte[] o1, final byte[] o2, final int length) {
    for (int i = 0; i < length; i++) {
      final int result = Integer.compare(Byte.toUnsignedInt(o1[i]), Byte.toUnsignedInt(o2[i]));
      if (result != 0) {
        return result;
      }
    }
    return 0;
  }

  @Override
  boolean isEmpty(final byte[] buffer) {
    return buffer.length == 0;
  }

  @Override
  protected boolean containsPrefix(final byte[] buffer, final byte[] prefixBuffer) {
    if (buffer.length < prefixBuffer.length) {
      return false;
    }
    return compareLexicographically(buffer, prefixBuffer, prefixBuffer.length) == 0;
  }

  @Override
  protected byte[] prefixSuccessor(final byte[] buffer) {
    if (buffer == null) {
      return null;
    }
    for (int i = buffer.length - 1; i >= 0; i--) {
      final byte b = buffer[i];
      if (b != (byte) 0xFF) {
        // Drop any trailing 0xFF bytes and increment the new last byte, giving the tight prefix
        // successor (e.g. {0x01,0xFF} -> {0x02}).
        final byte[] successor = Arrays.copyOf(buffer, i + 1);
        successor[i] = (byte) (b + 1);
        return successor;
      }
    }
    // Empty, or every byte is 0xFF: no successor exists.
    return null;
  }

  /**
   * Copies with Unsafe. A separate class so that {@link ByteArrayProxy} still loads, and falls back
   * to jnr-ffi, when Unsafe is disabled, unavailable or denied.
   */
  private static final class UnsafeCopy {

    static final long BYTE_ARRAY_BASE_OFFSET = UNSAFE.arrayBaseOffset(byte[].class);

    static {
      // Fail now, not on first use, if Unsafe memory access is denied (Java 23+)
      UNSAFE.copyMemory(
          new byte[1], BYTE_ARRAY_BASE_OFFSET, new byte[1], BYTE_ARRAY_BASE_OFFSET, 1);
    }

    private UnsafeCopy() {}

    static void in(final byte[] buffer, final long addr, final long ptrAddr) {
      UNSAFE.copyMemory(buffer, BYTE_ARRAY_BASE_OFFSET, null, addr, buffer.length);
      // MDB_val's size_t and pointer fields are 8 bytes: lmdbjava ships 64-bit natives only
      UNSAFE.putLong(ptrAddr + STRUCT_FIELD_OFFSET_SIZE, buffer.length);
      UNSAFE.putLong(ptrAddr + STRUCT_FIELD_OFFSET_DATA, addr);
    }

    static byte[] out(final long ptrAddr) {
      final long addr = UNSAFE.getLong(ptrAddr + STRUCT_FIELD_OFFSET_DATA);
      final int size = bufferSize(UNSAFE.getLong(ptrAddr + STRUCT_FIELD_OFFSET_SIZE));
      final byte[] bytes = new byte[size];
      UNSAFE.copyMemory(null, addr, bytes, BYTE_ARRAY_BASE_OFFSET, size);
      return bytes;
    }
  }
}
