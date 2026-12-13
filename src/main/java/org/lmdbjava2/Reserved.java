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
package org.lmdbjava2;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import org.lmdbjava2.internal.Library;
import org.lmdbjava2.internal.Raw;

/**
 * Space that {@link Dbi#reserve} or {@link Cursor#reserve} reserved for a value, in LMDB's memory
 * map, to be filled before the transaction's next write. It is written without creating a segment:
 *
 * <pre>{@code
 * db.reserve(txn, key, 16).set(BE_LONG, 0, id).set(BE_LONG, 8, count);
 * }</pre>
 *
 * <p>The same holder is returned by every reserve through a transaction, or through a cursor, so it
 * describes the latest reservation. Writing after the next write in the transaction, or after it
 * ends, may crash the JVM. Offsets are checked against the reserved size only when {@link
 * Env#SHOULD_CHECK} is true.
 */
public final class Reserved {

  private long address;
  private long size;

  Reserved() {}

  /** Points this holder at newly reserved space. */
  Reserved at(final long address, final long size) {
    this.address = address;
    this.size = size;
    return this;
  }

  /**
   * Returns the size of the reserved space.
   *
   * @return size in bytes
   */
  public long size() {
    return size;
  }

  /**
   * Returns the reserved space as a segment, a new object on each call.
   *
   * @return the reserved space
   */
  public MemorySegment segment() {
    return Library.segment(address, size);
  }

  /**
   * Writes a byte.
   *
   * @param layout layout of the byte
   * @param offset offset in the reserved space
   * @param value the byte
   * @return this, to write the next field
   */
  public Reserved set(final ValueLayout.OfByte layout, final long offset, final byte value) {
    Raw.set(layout, address, size, offset, value);
    return this;
  }

  /**
   * Writes a short. The layout gives the byte order and alignment: use an <code>_UNALIGNED</code>
   * layout unless the address is known to be aligned.
   *
   * @param layout layout of the short
   * @param offset offset in the reserved space
   * @param value the short
   * @return this, to write the next field
   */
  public Reserved set(final ValueLayout.OfShort layout, final long offset, final short value) {
    Raw.set(layout, address, size, offset, value);
    return this;
  }

  /**
   * Writes a char. The layout gives the byte order and alignment: use an <code>_UNALIGNED</code>
   * layout unless the address is known to be aligned.
   *
   * @param layout layout of the char
   * @param offset offset in the reserved space
   * @param value the char
   * @return this, to write the next field
   */
  public Reserved set(final ValueLayout.OfChar layout, final long offset, final char value) {
    Raw.set(layout, address, size, offset, value);
    return this;
  }

  /**
   * Writes an int. The layout gives the byte order and alignment: use an <code>_UNALIGNED</code>
   * layout unless the address is known to be aligned.
   *
   * @param layout layout of the int
   * @param offset offset in the reserved space
   * @param value the int
   * @return this, to write the next field
   */
  public Reserved set(final ValueLayout.OfInt layout, final long offset, final int value) {
    Raw.set(layout, address, size, offset, value);
    return this;
  }

  /**
   * Writes a long. The layout gives the byte order and alignment: use an <code>_UNALIGNED</code>
   * layout unless the address is known to be aligned.
   *
   * @param layout layout of the long
   * @param offset offset in the reserved space
   * @param value the long
   * @return this, to write the next field
   */
  public Reserved set(final ValueLayout.OfLong layout, final long offset, final long value) {
    Raw.set(layout, address, size, offset, value);
    return this;
  }

  /**
   * Writes a float. The layout gives the byte order and alignment: use an <code>_UNALIGNED</code>
   * layout unless the address is known to be aligned.
   *
   * @param layout layout of the float
   * @param offset offset in the reserved space
   * @param value the float
   * @return this, to write the next field
   */
  public Reserved set(final ValueLayout.OfFloat layout, final long offset, final float value) {
    Raw.set(layout, address, size, offset, value);
    return this;
  }

  /**
   * Writes a double. The layout gives the byte order and alignment: use an <code>_UNALIGNED</code>
   * layout unless the address is known to be aligned.
   *
   * @param layout layout of the double
   * @param offset offset in the reserved space
   * @param value the double
   * @return this, to write the next field
   */
  public Reserved set(final ValueLayout.OfDouble layout, final long offset, final double value) {
    Raw.set(layout, address, size, offset, value);
    return this;
  }

  /**
   * Copies bytes from a segment into the reserved space.
   *
   * @param src source
   * @param srcOffset offset in the source
   * @param dstOffset offset in the reserved space
   * @param length bytes to copy
   * @return this, to write the next field
   */
  public Reserved copyFrom(
      final MemorySegment src, final long srcOffset, final long dstOffset, final long length) {
    Raw.copyFrom(src, srcOffset, address, size, dstOffset, length);
    return this;
  }

  /**
   * Copies bytes from an array into the reserved space.
   *
   * @param src source
   * @param srcOffset offset in the source
   * @param dstOffset offset in the reserved space
   * @param length bytes to copy
   * @return this, to write the next field
   */
  public Reserved copyFrom(
      final byte[] src, final int srcOffset, final long dstOffset, final int length) {
    Raw.copyFrom(src, srcOffset, address, size, dstOffset, length);
    return this;
  }
}
