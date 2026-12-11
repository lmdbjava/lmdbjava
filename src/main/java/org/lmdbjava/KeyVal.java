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

import static java.lang.ThreadLocal.withInitial;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static org.lmdbjava.Segments.MDB_VAL_STRUCT_SIZE;
import static org.lmdbjava.Segments.STRUCT_FIELD_OFFSET_DATA;
import static org.lmdbjava.Segments.STRUCT_FIELD_OFFSET_SIZE;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.ArrayDeque;

/** The {@code MDB_val} key and value structures a transaction or cursor passes to LMDB. */
final class KeyVal implements AutoCloseable {

  private static final int POOL_SIZE = 16;
  private static final ThreadLocal<ArrayDeque<KeyVal>> POOL = withInitial(ArrayDeque::new);

  private boolean closed;
  private MemorySegment keyCopy;
  private final MemorySegment ptrArray;
  private final MemorySegment ptrKey;
  private final MemorySegment ptrVal;
  private MemorySegment valCopy;

  private KeyVal() {
    final Arena arena = Arena.ofAuto();
    ptrKey = arena.allocate(MDB_VAL_STRUCT_SIZE, Long.BYTES);
    ptrArray = arena.allocate(MDB_VAL_STRUCT_SIZE * 2, Long.BYTES);
    ptrVal = ptrArray.asSlice(0, MDB_VAL_STRUCT_SIZE);
    clearPointers();
  }

  static KeyVal obtain() {
    final KeyVal pooled = POOL.get().poll();
    if (pooled == null) {
      return new KeyVal();
    }
    pooled.clearPointers();
    pooled.closed = false;
    return pooled;
  }

  @Override
  public void close() {
    if (closed) {
      return;
    }
    closed = true;
    keyCopy = null;
    valCopy = null;
    final ArrayDeque<KeyVal> pool = POOL.get();
    if (pool.size() < POOL_SIZE) {
      pool.offer(this);
    }
  }

  private void clearPointers() {
    ptrKey.set(JAVA_LONG, STRUCT_FIELD_OFFSET_SIZE, 0);
    ptrKey.set(JAVA_LONG, STRUCT_FIELD_OFFSET_DATA, 0);
    ptrVal.set(JAVA_LONG, STRUCT_FIELD_OFFSET_SIZE, 0);
    ptrVal.set(JAVA_LONG, STRUCT_FIELD_OFFSET_DATA, 0);
  }

  MemorySegment key(final Arena scope) {
    return Segments.out(ptrKey, scope);
  }

  MemorySegment keyIn(final MemorySegment key) {
    keyCopy = Segments.in(key, ptrKey);
    return keyCopy;
  }

  MemorySegment pointerKey() {
    return ptrKey;
  }

  MemorySegment pointerVal() {
    return ptrVal;
  }

  MemorySegment val(final Arena scope) {
    return Segments.out(ptrVal, scope);
  }

  MemorySegment valIn(final MemorySegment val) {
    return Segments.in(val, ptrVal);
  }

  void valIn(final long size) {
    Segments.reserve(size, ptrVal);
  }

  /**
   * Prepares the two {@code MDB_val}s for an {@code MDB_MULTIPLE} put: the first gives the data and
   * the size of one element, the second the number of elements.
   *
   * @param val the elements, back to back (required)
   * @param elements number of elements
   * @return the pair of {@code MDB_val}s
   */
  MemorySegment valInMulti(final MemorySegment val, final int elements) {
    ptrArray.set(JAVA_LONG, MDB_VAL_STRUCT_SIZE + STRUCT_FIELD_OFFSET_SIZE, elements);
    valCopy = Segments.in(val, ptrVal);
    ptrVal.set(JAVA_LONG, STRUCT_FIELD_OFFSET_SIZE, val.byteSize() / elements);
    return ptrArray;
  }
}
