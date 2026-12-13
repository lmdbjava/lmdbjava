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
import static org.lmdbjava2.Env.SHOULD_CHECK;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

/**
 * Reads LMDB's memory by address, without creating a segment for each key or value: every read goes
 * through one segment over all memory. Bounds are checked against the value's size only when {@link
 * org.lmdbjava2.Env#SHOULD_CHECK} is true.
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
   * Copies a key or value into a segment.
   *
   * @param address start of the key or value
   * @param size its size in bytes
   * @param dst destination
   * @param dstOffset offset in the destination
   */
  public static void copy(
      final long address, final long size, final MemorySegment dst, final long dstOffset) {
    MemorySegment.copy(ALL, address, dst, dstOffset, size);
  }

  /**
   * Copies a key or value into an array.
   *
   * @param address start of the key or value
   * @param size its size in bytes
   * @param dst destination
   * @param dstOffset offset in the destination
   */
  public static void copy(
      final long address, final long size, final byte[] dst, final int dstOffset) {
    MemorySegment.copy(ALL, JAVA_BYTE, address, dst, dstOffset, Math.toIntExact(size));
  }

  private static void check(final long size, final long offset, final long bytes) {
    if (SHOULD_CHECK && (offset < 0 || offset > size - bytes)) {
      throw new IndexOutOfBoundsException(
          "Offset " + offset + " + " + bytes + " bytes is outside a value of " + size + " bytes");
    }
  }
}
