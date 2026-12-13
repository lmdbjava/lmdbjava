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
package org.lmdbjava2.internal;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static org.lmdbjava2.Env.SHOULD_CHECK;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

/**
 * Reads and writes LMDB's memory by address, without creating a segment for each key or value:
 * every access goes through one segment over all memory. Offsets are checked against the key or
 * value's size only when {@link org.lmdbjava2.Env#SHOULD_CHECK} is true.
 */
public final class Raw {

  private static final MemorySegment ALL = MemorySegment.NULL.reinterpret(Long.MAX_VALUE);

  private Raw() {}

  /**
   * Reads a byte.
   *
   * @param layout layout
   * @param address start of the key or value
   * @param size its size in bytes
   * @param offset offset of the byte
   * @return the byte
   */
  public static byte get(
      final ValueLayout.OfByte layout, final long address, final long size, final long offset) {
    check(size, offset, 1);
    return ALL.get(layout, address + offset);
  }

  /**
   * Reads a short.
   *
   * @param layout layout, giving the byte order and alignment
   * @param address start of the key or value
   * @param size its size in bytes
   * @param offset offset of the short
   * @return the short
   */
  public static short get(
      final ValueLayout.OfShort layout, final long address, final long size, final long offset) {
    check(size, offset, 2);
    return ALL.get(layout, address + offset);
  }

  /**
   * Reads a char.
   *
   * @param layout layout, giving the byte order and alignment
   * @param address start of the key or value
   * @param size its size in bytes
   * @param offset offset of the char
   * @return the char
   */
  public static char get(
      final ValueLayout.OfChar layout, final long address, final long size, final long offset) {
    check(size, offset, 2);
    return ALL.get(layout, address + offset);
  }

  /**
   * Reads an int.
   *
   * @param layout layout, giving the byte order and alignment
   * @param address start of the key or value
   * @param size its size in bytes
   * @param offset offset of the int
   * @return the int
   */
  public static int get(
      final ValueLayout.OfInt layout, final long address, final long size, final long offset) {
    check(size, offset, 4);
    return ALL.get(layout, address + offset);
  }

  /**
   * Reads a long.
   *
   * @param layout layout, giving the byte order and alignment
   * @param address start of the key or value
   * @param size its size in bytes
   * @param offset offset of the long
   * @return the long
   */
  public static long get(
      final ValueLayout.OfLong layout, final long address, final long size, final long offset) {
    check(size, offset, 8);
    return ALL.get(layout, address + offset);
  }

  /**
   * Reads a float.
   *
   * @param layout layout, giving the byte order and alignment
   * @param address start of the key or value
   * @param size its size in bytes
   * @param offset offset of the float
   * @return the float
   */
  public static float get(
      final ValueLayout.OfFloat layout, final long address, final long size, final long offset) {
    check(size, offset, 4);
    return ALL.get(layout, address + offset);
  }

  /**
   * Reads a double.
   *
   * @param layout layout, giving the byte order and alignment
   * @param address start of the key or value
   * @param size its size in bytes
   * @param offset offset of the double
   * @return the double
   */
  public static double get(
      final ValueLayout.OfDouble layout, final long address, final long size, final long offset) {
    check(size, offset, 8);
    return ALL.get(layout, address + offset);
  }

  /**
   * Writes a byte.
   *
   * @param layout layout
   * @param address start of the value
   * @param size its size in bytes
   * @param offset offset of the byte
   * @param value the byte
   */
  public static void set(
      final ValueLayout.OfByte layout,
      final long address,
      final long size,
      final long offset,
      final byte value) {
    check(size, offset, 1);
    ALL.set(layout, address + offset, value);
  }

  /**
   * Writes a short.
   *
   * @param layout layout, giving the byte order and alignment
   * @param address start of the value
   * @param size its size in bytes
   * @param offset offset of the short
   * @param value the short
   */
  public static void set(
      final ValueLayout.OfShort layout,
      final long address,
      final long size,
      final long offset,
      final short value) {
    check(size, offset, 2);
    ALL.set(layout, address + offset, value);
  }

  /**
   * Writes a char.
   *
   * @param layout layout, giving the byte order and alignment
   * @param address start of the value
   * @param size its size in bytes
   * @param offset offset of the char
   * @param value the char
   */
  public static void set(
      final ValueLayout.OfChar layout,
      final long address,
      final long size,
      final long offset,
      final char value) {
    check(size, offset, 2);
    ALL.set(layout, address + offset, value);
  }

  /**
   * Writes an int.
   *
   * @param layout layout, giving the byte order and alignment
   * @param address start of the value
   * @param size its size in bytes
   * @param offset offset of the int
   * @param value the int
   */
  public static void set(
      final ValueLayout.OfInt layout,
      final long address,
      final long size,
      final long offset,
      final int value) {
    check(size, offset, 4);
    ALL.set(layout, address + offset, value);
  }

  /**
   * Writes a long.
   *
   * @param layout layout, giving the byte order and alignment
   * @param address start of the value
   * @param size its size in bytes
   * @param offset offset of the long
   * @param value the long
   */
  public static void set(
      final ValueLayout.OfLong layout,
      final long address,
      final long size,
      final long offset,
      final long value) {
    check(size, offset, 8);
    ALL.set(layout, address + offset, value);
  }

  /**
   * Writes a float.
   *
   * @param layout layout, giving the byte order and alignment
   * @param address start of the value
   * @param size its size in bytes
   * @param offset offset of the float
   * @param value the float
   */
  public static void set(
      final ValueLayout.OfFloat layout,
      final long address,
      final long size,
      final long offset,
      final float value) {
    check(size, offset, 4);
    ALL.set(layout, address + offset, value);
  }

  /**
   * Writes a double.
   *
   * @param layout layout, giving the byte order and alignment
   * @param address start of the value
   * @param size its size in bytes
   * @param offset offset of the double
   * @param value the double
   */
  public static void set(
      final ValueLayout.OfDouble layout,
      final long address,
      final long size,
      final long offset,
      final double value) {
    check(size, offset, 8);
    ALL.set(layout, address + offset, value);
  }

  /**
   * Copies part of a key or value into a segment.
   *
   * @param address start of the key or value
   * @param size its size in bytes
   * @param srcOffset offset of the first byte to copy
   * @param dst destination
   * @param dstOffset offset in the destination
   * @param length bytes to copy
   */
  public static void copy(
      final long address,
      final long size,
      final long srcOffset,
      final MemorySegment dst,
      final long dstOffset,
      final long length) {
    check(size, srcOffset, length);
    MemorySegment.copy(ALL, address + srcOffset, dst, dstOffset, length);
  }

  /**
   * Copies part of a key or value into an array.
   *
   * @param address start of the key or value
   * @param size its size in bytes
   * @param srcOffset offset of the first byte to copy
   * @param dst destination
   * @param dstOffset offset in the destination
   * @param length bytes to copy
   */
  public static void copy(
      final long address,
      final long size,
      final long srcOffset,
      final byte[] dst,
      final int dstOffset,
      final int length) {
    check(size, srcOffset, length);
    MemorySegment.copy(ALL, JAVA_BYTE, address + srcOffset, dst, dstOffset, length);
  }

  /**
   * Copies bytes from a segment into a value.
   *
   * @param src source
   * @param srcOffset offset in the source
   * @param address start of the value
   * @param size its size in bytes
   * @param dstOffset offset in the value
   * @param length bytes to copy
   */
  public static void copyFrom(
      final MemorySegment src,
      final long srcOffset,
      final long address,
      final long size,
      final long dstOffset,
      final long length) {
    check(size, dstOffset, length);
    MemorySegment.copy(src, srcOffset, ALL, address + dstOffset, length);
  }

  /**
   * Copies bytes from an array into a value.
   *
   * @param src source
   * @param srcOffset offset in the source
   * @param address start of the value
   * @param size its size in bytes
   * @param dstOffset offset in the value
   * @param length bytes to copy
   */
  public static void copyFrom(
      final byte[] src,
      final int srcOffset,
      final long address,
      final long size,
      final long dstOffset,
      final int length) {
    check(size, dstOffset, length);
    MemorySegment.copy(src, srcOffset, ALL, JAVA_BYTE, address + dstOffset, length);
  }

  /**
   * Finds the first byte at which a key or value and a segment differ, as {@link
   * MemorySegment#mismatch(MemorySegment)} does.
   *
   * @param address start of the key or value
   * @param size its size in bytes
   * @param other the segment
   * @return the offset of the first difference, or -1 if they are equal
   */
  public static long mismatch(final long address, final long size, final MemorySegment other) {
    return MemorySegment.mismatch(ALL, address, address + size, other, 0, other.byteSize());
  }

  /**
   * Whether a key starts with a prefix. An empty prefix matches any key.
   *
   * @param address start of the key
   * @param size its size in bytes
   * @param prefix the prefix
   * @return true if the key starts with every byte of the prefix
   */
  public static boolean startsWith(
      final long address, final long size, final MemorySegment prefix) {
    final long length = prefix.byteSize();
    return size >= length
        && MemorySegment.mismatch(ALL, address, address + length, prefix, 0, length) < 0;
  }

  /**
   * Compares a key with a segment as unsigned bytes, a shorter key before a longer one it starts,
   * as LMDB does by default.
   *
   * @param address start of the key
   * @param size its size in bytes
   * @param other the segment
   * @return as specified by {@link Comparable}
   */
  public static int compareLexicographically(
      final long address, final long size, final MemorySegment other) {
    final long otherSize = other.byteSize();
    final long i = MemorySegment.mismatch(ALL, address, address + size, other, 0, otherSize);
    if (i < 0) {
      return 0;
    }
    if (i == size || i == otherSize) {
      return Long.compare(size, otherSize);
    }
    return Integer.compare(
        Byte.toUnsignedInt(ALL.get(JAVA_BYTE, address + i)),
        Byte.toUnsignedInt(other.get(JAVA_BYTE, i)));
  }

  /**
   * Compares a 4 or 8 byte key with a segment of the same size as unsigned integers in native byte
   * order, as LMDB does for <code>MDB_INTEGERKEY</code>; other sizes compare as bytes.
   *
   * @param address start of the key
   * @param size its size in bytes
   * @param other the segment
   * @return as specified by {@link Comparable}
   * @throws IllegalArgumentException if the sizes differ, which LMDB does not allow
   */
  public static int compareAsIntegerKeys(
      final long address, final long size, final MemorySegment other) {
    if (size != other.byteSize()) {
      throw new IllegalArgumentException(
          "Length mismatch, len1: "
              + size
              + ", len2: "
              + other.byteSize()
              + ". Lengths must be identical and either 4 or 8 bytes.");
    }
    if (size == Long.BYTES) {
      return Long.compareUnsigned(
          ALL.get(JAVA_LONG_UNALIGNED, address), other.get(JAVA_LONG_UNALIGNED, 0));
    }
    if (size == Integer.BYTES) {
      return Integer.compareUnsigned(
          ALL.get(JAVA_INT_UNALIGNED, address), other.get(JAVA_INT_UNALIGNED, 0));
    }
    return compareLexicographically(address, size, other);
  }

  private static void check(final long size, final long offset, final long bytes) {
    if (SHOULD_CHECK && (offset < 0 || bytes < 0 || offset > size - bytes)) {
      throw new IndexOutOfBoundsException(
          "Offset " + offset + " + " + bytes + " bytes is outside " + size + " bytes");
    }
  }
}
