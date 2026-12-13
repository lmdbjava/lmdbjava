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

/**
 * A key and value, read where they lie: the current entry of a {@link Cursor}, an entry of a {@link
 * CursorIterable}, or what {@link Dbi#find(Txn, MemorySegment)} found.
 *
 * <p>{@link #key()} and {@link #val()} return segments, which work with the whole Foreign Function
 * and Memory API but are new objects on each call. The other methods read the key or value without
 * creating anything, so prefer them in hot loops: see the package documentation on reading without
 * allocation.
 *
 * <p>Values, and keys that LMDB returns, lie in its memory map. A key is the caller's own memory
 * where LMDB only reads it: after {@link Dbi#find}, and after a cursor's {@link GetOp#MDB_SET}, put
 * or reserve. What is read is valid only for as long as its source documents:
 *
 * <ul>
 *   <li>a cursor: until it moves, is closed or renewed, or its transaction ends;
 *   <li>a {@link CursorIterable} entry: until the iterator moves on;
 *   <li>what {@link Dbi#find} found: until the next call through the transaction, or its end.
 * </ul>
 *
 * <p>In a write transaction any write also ends it. A read beyond that may crash the JVM. The
 * offset of a read is checked against the key or value's size, and a cursor or transaction that has
 * ended, only when {@link Env#SHOULD_CHECK} is true.
 */
public sealed interface Entry permits Cursor, CursorIterable.KeyVal, Txn.Found {

  /**
   * Returns the key as a segment over LMDB's memory, a new object on each call.
   *
   * @return the key
   */
  MemorySegment key();

  /**
   * Returns the value as a segment over LMDB's memory, a new object on each call.
   *
   * @return the value
   */
  MemorySegment val();

  /**
   * Returns the key's size.
   *
   * @return size in bytes
   */
  long keySize();

  /**
   * Returns the value's size.
   *
   * @return size in bytes
   */
  long valSize();

  /**
   * Reads a byte of the key.
   *
   * @param layout layout of the byte
   * @param offset offset in the key
   * @return the byte
   */
  byte key(ValueLayout.OfByte layout, long offset);

  /**
   * Reads a short of the key. The layout gives the byte order and alignment: use an <code>
   * _UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the short
   * @param offset offset in the key
   * @return the short
   */
  short key(ValueLayout.OfShort layout, long offset);

  /**
   * Reads an int of the key. The layout gives the byte order and alignment: use an <code>_UNALIGNED
   * </code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the int
   * @param offset offset in the key
   * @return the int
   */
  int key(ValueLayout.OfInt layout, long offset);

  /**
   * Reads a long of the key. The layout gives the byte order and alignment: use an <code>
   * _UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the long
   * @param offset offset in the key
   * @return the long
   */
  long key(ValueLayout.OfLong layout, long offset);

  /**
   * Reads a byte of the value.
   *
   * @param layout layout of the byte
   * @param offset offset in the value
   * @return the byte
   */
  byte val(ValueLayout.OfByte layout, long offset);

  /**
   * Reads a short of the value. The layout gives the byte order and alignment: use an <code>
   * _UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the short
   * @param offset offset in the value
   * @return the short
   */
  short val(ValueLayout.OfShort layout, long offset);

  /**
   * Reads an int of the value. The layout gives the byte order and alignment: use an <code>
   * _UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the int
   * @param offset offset in the value
   * @return the int
   */
  int val(ValueLayout.OfInt layout, long offset);

  /**
   * Reads a long of the value. The layout gives the byte order and alignment: use an <code>
   * _UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the long
   * @param offset offset in the value
   * @return the long
   */
  long val(ValueLayout.OfLong layout, long offset);

  /**
   * Copies the key into a segment.
   *
   * @param dst destination, with room for {@link #keySize()} bytes from <code>dstOffset</code>
   * @param dstOffset offset in the destination
   */
  void copyKey(MemorySegment dst, long dstOffset);

  /**
   * Copies the key into an array.
   *
   * @param dst destination, with room for {@link #keySize()} bytes from <code>dstOffset</code>
   * @param dstOffset offset in the destination
   */
  void copyKey(byte[] dst, int dstOffset);

  /**
   * Copies the value into a segment.
   *
   * @param dst destination, with room for {@link #valSize()} bytes from <code>dstOffset</code>
   * @param dstOffset offset in the destination
   */
  void copyVal(MemorySegment dst, long dstOffset);

  /**
   * Copies the value into an array.
   *
   * @param dst destination, with room for {@link #valSize()} bytes from <code>dstOffset</code>
   * @param dstOffset offset in the destination
   */
  void copyVal(byte[] dst, int dstOffset);
}
