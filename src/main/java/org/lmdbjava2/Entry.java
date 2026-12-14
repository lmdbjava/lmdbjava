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

import static java.nio.charset.StandardCharsets.UTF_8;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import org.lmdbjava2.internal.Library;
import org.lmdbjava2.internal.Raw;

/**
 * A key and value, read where they lie: the current entry of a {@link Cursor}, an entry of a {@link
 * CursorIterable}, or what {@link Dbi#find(Txn, MemorySegment)} or {@link Dbi#putIfAbsent} found.
 *
 * <p>{@link #key()} and {@link #val()} return segments, which work with the whole Foreign Function
 * and Memory API but are new objects on each call. The other methods read, copy or compare the key
 * or value without creating anything, so prefer them in hot loops: see the package documentation on
 * reading without allocation.
 *
 * <p>Values, and keys that LMDB returns, lie in its memory map. A key is the caller's own memory
 * where LMDB only reads it: after {@link Dbi#find} and {@link Dbi#putIfAbsent}, and after a
 * cursor's {@link GetOp#MDB_SET}, put or reserve. What is read is valid only for as long as its
 * source documents:
 *
 * <ul>
 *   <li>a cursor: until it moves, is closed or renewed, or its transaction ends;
 *   <li>a {@link CursorIterable} entry: until the iterator moves on;
 *   <li>what {@link Dbi#find} or {@link Dbi#putIfAbsent} found: until the next call through the
 *       transaction, or its end.
 * </ul>
 *
 * <p>In a write transaction any write also ends it. A read beyond that may crash the JVM. The
 * offset of a read is checked against the key or value's size, and a cursor or transaction that has
 * ended, only when {@link Env#SHOULD_CHECK} is true.
 */
public abstract sealed class Entry permits Cursor, CursorIterable.KeyVal, Txn.Found {

  Entry() {}

  /** Address of the key; checks the source is usable when checks are enabled. */
  abstract long keyAddress();

  /** Size of the key in bytes. */
  abstract long keyLength();

  /** Address of the value; checks the source is usable when checks are enabled. */
  abstract long valAddress();

  /** Size of the value in bytes. */
  abstract long valLength();

  /**
   * Returns the key as a segment over its memory, a new object on each call.
   *
   * @return the key
   */
  public final MemorySegment key() {
    return Library.segment(keyAddress(), keyLength());
  }

  /**
   * Returns the key's size.
   *
   * @return size in bytes
   */
  public final long keySize() {
    return keyLength();
  }

  /**
   * Reads a byte of the key.
   *
   * @param layout layout of the byte
   * @param offset offset in the key
   * @return the byte
   */
  public final byte key(final ValueLayout.OfByte layout, final long offset) {
    return Raw.get(layout, keyAddress(), keyLength(), offset);
  }

  /**
   * Reads a short of the key. The layout gives the byte order and alignment: use an <code>
   * _UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the short
   * @param offset offset in the key
   * @return the short
   */
  public final short key(final ValueLayout.OfShort layout, final long offset) {
    return Raw.get(layout, keyAddress(), keyLength(), offset);
  }

  /**
   * Reads a char of the key. The layout gives the byte order and alignment: use an <code>_UNALIGNED
   * </code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the char
   * @param offset offset in the key
   * @return the char
   */
  public final char key(final ValueLayout.OfChar layout, final long offset) {
    return Raw.get(layout, keyAddress(), keyLength(), offset);
  }

  /**
   * Reads an int of the key. The layout gives the byte order and alignment: use an <code>_UNALIGNED
   * </code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the int
   * @param offset offset in the key
   * @return the int
   */
  public final int key(final ValueLayout.OfInt layout, final long offset) {
    return Raw.get(layout, keyAddress(), keyLength(), offset);
  }

  /**
   * Reads a long of the key. The layout gives the byte order and alignment: use an <code>_UNALIGNED
   * </code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the long
   * @param offset offset in the key
   * @return the long
   */
  public final long key(final ValueLayout.OfLong layout, final long offset) {
    return Raw.get(layout, keyAddress(), keyLength(), offset);
  }

  /**
   * Reads a float of the key. The layout gives the byte order and alignment: use an <code>
   * _UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the float
   * @param offset offset in the key
   * @return the float
   */
  public final float key(final ValueLayout.OfFloat layout, final long offset) {
    return Raw.get(layout, keyAddress(), keyLength(), offset);
  }

  /**
   * Reads a double of the key. The layout gives the byte order and alignment: use an <code>
   * _UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the double
   * @param offset offset in the key
   * @return the double
   */
  public final double key(final ValueLayout.OfDouble layout, final long offset) {
    return Raw.get(layout, keyAddress(), keyLength(), offset);
  }

  /**
   * Copies the key into a segment.
   *
   * @param dst destination, with room for {@link #keySize()} bytes from <code>dstOffset</code>
   * @param dstOffset offset in the destination
   */
  public final void copyKey(final MemorySegment dst, final long dstOffset) {
    final long size = keyLength();
    Raw.copy(keyAddress(), size, 0, dst, dstOffset, size);
  }

  /**
   * Copies the key into an array.
   *
   * @param dst destination, with room for {@link #keySize()} bytes from <code>dstOffset</code>
   * @param dstOffset offset in the destination
   */
  public final void copyKey(final byte[] dst, final int dstOffset) {
    final long size = keyLength();
    Raw.copy(keyAddress(), size, 0, dst, dstOffset, Math.toIntExact(size));
  }

  /**
   * Copies part of the key into a segment.
   *
   * @param srcOffset offset in the key of the first byte to copy
   * @param dst destination
   * @param dstOffset offset in the destination
   * @param length bytes to copy
   */
  public final void copyKey(
      final long srcOffset, final MemorySegment dst, final long dstOffset, final long length) {
    Raw.copy(keyAddress(), keyLength(), srcOffset, dst, dstOffset, length);
  }

  /**
   * Copies part of the key into an array.
   *
   * @param srcOffset offset in the key of the first byte to copy
   * @param dst destination
   * @param dstOffset offset in the destination
   * @param length bytes to copy
   */
  public final void copyKey(
      final long srcOffset, final byte[] dst, final int dstOffset, final int length) {
    Raw.copy(keyAddress(), keyLength(), srcOffset, dst, dstOffset, length);
  }

  /**
   * Finds the first byte at which the key and a segment differ, as {@link
   * MemorySegment#mismatch(MemorySegment)} does, without creating a segment for the key.
   *
   * @param other the segment to compare with
   * @return the offset of the first difference, or -1 if they are equal
   */
  public final long keyMismatch(final MemorySegment other) {
    return Raw.mismatch(keyAddress(), keyLength(), other);
  }

  /**
   * Decodes the whole key as UTF-8, as {@link Codec#utf8(MemorySegment)} does, without creating a
   * segment. This creates an array and the string; a zero byte does not end the string.
   *
   * @return the key as a string
   */
  public final String keyUtf8() {
    final byte[] bytes = new byte[Math.toIntExact(keyLength())];
    copyKey(bytes, 0);
    return new String(bytes, UTF_8);
  }

  /**
   * Returns the value as a segment over its memory, a new object on each call.
   *
   * @return the value
   */
  public final MemorySegment val() {
    return Library.segment(valAddress(), valLength());
  }

  /**
   * Returns the value's size.
   *
   * @return size in bytes
   */
  public final long valSize() {
    return valLength();
  }

  /**
   * Reads a byte of the value.
   *
   * @param layout layout of the byte
   * @param offset offset in the value
   * @return the byte
   */
  public final byte val(final ValueLayout.OfByte layout, final long offset) {
    return Raw.get(layout, valAddress(), valLength(), offset);
  }

  /**
   * Reads a short of the value. The layout gives the byte order and alignment: use an <code>
   * _UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the short
   * @param offset offset in the value
   * @return the short
   */
  public final short val(final ValueLayout.OfShort layout, final long offset) {
    return Raw.get(layout, valAddress(), valLength(), offset);
  }

  /**
   * Reads a char of the value. The layout gives the byte order and alignment: use an <code>
   * _UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the char
   * @param offset offset in the value
   * @return the char
   */
  public final char val(final ValueLayout.OfChar layout, final long offset) {
    return Raw.get(layout, valAddress(), valLength(), offset);
  }

  /**
   * Reads an int of the value. The layout gives the byte order and alignment: use an <code>
   * _UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the int
   * @param offset offset in the value
   * @return the int
   */
  public final int val(final ValueLayout.OfInt layout, final long offset) {
    return Raw.get(layout, valAddress(), valLength(), offset);
  }

  /**
   * Reads a long of the value. The layout gives the byte order and alignment: use an <code>
   * _UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the long
   * @param offset offset in the value
   * @return the long
   */
  public final long val(final ValueLayout.OfLong layout, final long offset) {
    return Raw.get(layout, valAddress(), valLength(), offset);
  }

  /**
   * Reads a float of the value. The layout gives the byte order and alignment: use an <code>
   * _UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the float
   * @param offset offset in the value
   * @return the float
   */
  public final float val(final ValueLayout.OfFloat layout, final long offset) {
    return Raw.get(layout, valAddress(), valLength(), offset);
  }

  /**
   * Reads a double of the value. The layout gives the byte order and alignment: use an <code>
   * _UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the double
   * @param offset offset in the value
   * @return the double
   */
  public final double val(final ValueLayout.OfDouble layout, final long offset) {
    return Raw.get(layout, valAddress(), valLength(), offset);
  }

  /**
   * Copies the value into a segment.
   *
   * @param dst destination, with room for {@link #valSize()} bytes from <code>dstOffset</code>
   * @param dstOffset offset in the destination
   */
  public final void copyVal(final MemorySegment dst, final long dstOffset) {
    final long size = valLength();
    Raw.copy(valAddress(), size, 0, dst, dstOffset, size);
  }

  /**
   * Copies the value into an array.
   *
   * @param dst destination, with room for {@link #valSize()} bytes from <code>dstOffset</code>
   * @param dstOffset offset in the destination
   */
  public final void copyVal(final byte[] dst, final int dstOffset) {
    final long size = valLength();
    Raw.copy(valAddress(), size, 0, dst, dstOffset, Math.toIntExact(size));
  }

  /**
   * Copies part of the value into a segment.
   *
   * @param srcOffset offset in the value of the first byte to copy
   * @param dst destination
   * @param dstOffset offset in the destination
   * @param length bytes to copy
   */
  public final void copyVal(
      final long srcOffset, final MemorySegment dst, final long dstOffset, final long length) {
    Raw.copy(valAddress(), valLength(), srcOffset, dst, dstOffset, length);
  }

  /**
   * Copies part of the value into an array.
   *
   * @param srcOffset offset in the value of the first byte to copy
   * @param dst destination
   * @param dstOffset offset in the destination
   * @param length bytes to copy
   */
  public final void copyVal(
      final long srcOffset, final byte[] dst, final int dstOffset, final int length) {
    Raw.copy(valAddress(), valLength(), srcOffset, dst, dstOffset, length);
  }

  /**
   * Finds the first byte at which the value and a segment differ, as {@link
   * MemorySegment#mismatch(MemorySegment)} does, without creating a segment for the value.
   *
   * @param other the segment to compare with
   * @return the offset of the first difference, or -1 if they are equal
   */
  public final long valMismatch(final MemorySegment other) {
    return Raw.mismatch(valAddress(), valLength(), other);
  }

  /**
   * Decodes the whole value as UTF-8, as {@link Codec#utf8(MemorySegment)} does, without creating a
   * segment. This creates an array and the string; a zero byte does not end the string.
   *
   * @return the value as a string
   */
  public final String valUtf8() {
    final byte[] bytes = new byte[Math.toIntExact(valLength())];
    copyVal(bytes, 0);
    return new String(bytes, UTF_8);
  }
}
