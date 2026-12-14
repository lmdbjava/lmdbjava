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

import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Comparator;
import jnr.ffi.Pointer;
import jnr.ffi.provider.MemoryManager;

/**
 * Byte array proxy.
 *
 * <p>{@link Env#create(org.lmdbjava.BufferProxy)}.
 */
public final class ByteArrayProxy extends BufferProxy<byte[]> {

  /** The byte array proxy. Guaranteed to never be null. */
  public static final BufferProxy<byte[]> PROXY_BA = new ByteArrayProxy();

  private static final MemoryManager MEM_MGR = RUNTIME.getMemoryManager();

  private ByteArrayProxy() {}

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
  public byte[] fromLong(final long value) {
    final boolean littleEndian = ByteOrder.nativeOrder() == LITTLE_ENDIAN;
    final byte[] bytes = new byte[Long.BYTES];
    for (int i = 0; i < Long.BYTES; i++) {
      final int index = littleEndian ? i : Long.BYTES - 1 - i;
      bytes[index] = (byte) (value >>> (i * Byte.SIZE));
    }
    return bytes;
  }

  @Override
  public long toLong(final byte[] buffer) {
    requireNonNull(buffer);
    if (buffer.length != Long.BYTES) {
      throw new IllegalArgumentException(
          "Buffer holds " + buffer.length + " bytes, so it is not a long");
    }
    return nativeValue(buffer);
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
    final Pointer pointer = MEM_MGR.allocateDirect(buffer.length);
    pointer.put(0, buffer, 0, buffer.length);
    ptr.putAddress(STRUCT_FIELD_OFFSET_SIZE, buffer.length);
    ptr.putAddress(STRUCT_FIELD_OFFSET_DATA, pointer.address());
    return pointer;
  }

  @Override
  protected Pointer in(final byte[] buffer, final int size, final Pointer ptr) {
    throw new UnsupportedOperationException(
        "MDB_RESERVE is not supported for byte arrays, which cannot refer to LMDB memory");
  }

  @Override
  protected byte[] out(final byte[] buffer, final Pointer ptr) {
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
}
