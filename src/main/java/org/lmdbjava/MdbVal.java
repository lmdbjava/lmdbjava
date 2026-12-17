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
import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static org.lmdbjava.Segments.MDB_VAL_STRUCT_SIZE;
import static org.lmdbjava.Segments.STRUCT_FIELD_OFFSET_DATA;
import static org.lmdbjava.Segments.STRUCT_FIELD_OFFSET_SIZE;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.ArrayDeque;

/** The {@code MDB_val} key and value structures a transaction or cursor passes to LMDB. */
final class MdbVal implements AutoCloseable {

  private static final int POOL_SIZE = 16;
  private static final ThreadLocal<ArrayDeque<MdbVal>> POOL = withInitial(ArrayDeque::new);

  // Two cache lines, so LMDB's writes to one thread's MDB_val never share a line with another's.
  private static final long BLOCK_BYTES = 128;
  // Larger scratch buffers are freed when the transaction or cursor ends, not kept in the pool.
  private static final long MAX_POOLED_SCRATCH = 64 * 1_024;

  private boolean closed;
  private MemorySegment keyScratch = MemorySegment.NULL;
  private final MemorySegment ptrArray;
  private final MemorySegment ptrHandle;
  private final MemorySegment ptrKey;
  private final MemorySegment ptrKeyLong;
  private final MemorySegment ptrKeyInt;
  private final MemorySegment ptrVal;
  private MemorySegment valScratch = MemorySegment.NULL;

  private MdbVal() {
    final MemorySegment block = Arena.ofAuto().allocate(BLOCK_BYTES, BLOCK_BYTES);
    ptrKey = block.asSlice(0, MDB_VAL_STRUCT_SIZE);
    ptrArray = block.asSlice(MDB_VAL_STRUCT_SIZE, MDB_VAL_STRUCT_SIZE * 2);
    ptrVal = ptrArray.asSlice(0, MDB_VAL_STRUCT_SIZE);
    ptrHandle = block.asSlice(MDB_VAL_STRUCT_SIZE * 3, Long.BYTES);
    // Spare room in the same block, so a long key costs no extra allocation.
    ptrKeyLong = block.asSlice(MDB_VAL_STRUCT_SIZE * 3 + Long.BYTES, Long.BYTES);
    // The first half of the long key's own spare room, for an int key.
    ptrKeyInt = ptrKeyLong.asSlice(0, Integer.BYTES);
    clearPointers();
  }

  static MdbVal obtain() {
    final MdbVal pooled = POOL.get().poll();
    if (pooled == null) {
      return new MdbVal();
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
    if (keyScratch.byteSize() > MAX_POOLED_SCRATCH) {
      keyScratch = MemorySegment.NULL;
    }
    if (valScratch.byteSize() > MAX_POOLED_SCRATCH) {
      valScratch = MemorySegment.NULL;
    }
    final ArrayDeque<MdbVal> pool = POOL.get();
    if (pool.size() < POOL_SIZE) {
      pool.offer(this);
    }
  }

  void clearPointers() {
    ptrKey.set(JAVA_LONG, STRUCT_FIELD_OFFSET_SIZE, 0);
    ptrKey.set(JAVA_LONG, STRUCT_FIELD_OFFSET_DATA, 0);
    ptrVal.set(JAVA_LONG, STRUCT_FIELD_OFFSET_SIZE, 0);
    ptrVal.set(JAVA_LONG, STRUCT_FIELD_OFFSET_DATA, 0);
  }

  MemorySegment key(final Arena scope) {
    return Segments.out(ptrKey, scope);
  }

  /**
   * Points the key {@code MDB_val} at a key, copying a heap key into this instance's scratch
   * buffer. The caller keeps this instance reachable until LMDB has finished with the key.
   *
   * @param key the key
   */
  void keyIn(final MemorySegment key) {
    // The field is written only for a heap key, so callers with native keys skip its GC barrier.
    if (key.isNative()) {
      Segments.point(key, ptrKey);
    } else {
      keyScratch = Segments.copyIn(key, ptrKey, keyScratch);
    }
  }

  /**
   * Points the key {@code MDB_val} at a native-order long key, written into this instance's own
   * scratch, for {@link DbiFlags#MDB_INTEGERKEY}. Nothing is allocated.
   *
   * @param key the key
   */
  void keyIn(final long key) {
    ptrKeyLong.set(JAVA_LONG_UNALIGNED, 0, key);
    Segments.point(ptrKeyLong, ptrKey);
  }

  /**
   * Reads the key {@code MDB_val} back as a native-order long, from wherever LMDB last left it.
   *
   * @return the key
   * @throws IllegalStateException if it is not exactly {@link Long#BYTES} long
   */
  long keyOutLong() {
    final MemorySegment keySegment = Segments.out(ptrKey);
    if (keySegment.byteSize() != Long.BYTES) {
      throw new IllegalStateException(
          "Key is " + keySegment.byteSize() + " bytes, not a long (" + Long.BYTES + " bytes)");
    }
    return keySegment.get(JAVA_LONG_UNALIGNED, 0);
  }

  /**
   * Points the key {@code MDB_val} at a native-order int key, written into this instance's own
   * scratch, for {@link DbiFlags#MDB_INTEGERKEY}. Nothing is allocated.
   *
   * @param key the key
   */
  void keyIn(final int key) {
    ptrKeyInt.set(JAVA_INT_UNALIGNED, 0, key);
    Segments.point(ptrKeyInt, ptrKey);
  }

  /**
   * Reads the key {@code MDB_val} back as a native-order int, from wherever LMDB last left it.
   *
   * @return the key
   * @throws IllegalStateException if it is not exactly {@link Integer#BYTES} long
   */
  int keyOutInt() {
    final MemorySegment keySegment = Segments.out(ptrKey);
    if (keySegment.byteSize() != Integer.BYTES) {
      throw new IllegalStateException(
          "Key is " + keySegment.byteSize() + " bytes, not an int (" + Integer.BYTES + " bytes)");
    }
    return keySegment.get(JAVA_INT_UNALIGNED, 0);
  }

  /**
   * Points both {@code MDB_val}s, copying heap segments into this instance's scratch buffers. A
   * segment an earlier call returned can lie in a scratch buffer, so a native argument there is
   * copied aside before the other argument's copy overwrites it.
   *
   * @param key the key
   * @param val the value
   */
  void in(final MemorySegment key, final MemorySegment val) {
    if (!key.isNative() && val.isNative() && Segments.startsIn(val, keyScratch)) {
      valScratch = Segments.copyIn(val, ptrVal, valScratch);
      keyScratch = Segments.copyIn(key, ptrKey, keyScratch);
    } else if (!val.isNative() && key.isNative() && Segments.startsIn(key, valScratch)) {
      keyScratch = Segments.copyIn(key, ptrKey, keyScratch);
      valScratch = Segments.copyIn(val, ptrVal, valScratch);
    } else {
      keyIn(key);
      valIn(val);
    }
  }

  /** Receives a handle LMDB creates, so the {@code MDB_val}s callers read stay untouched. */
  MemorySegment pointerHandle() {
    return ptrHandle;
  }

  MemorySegment pointerKey() {
    return ptrKey;
  }

  /** The address LMDB last returned for the key's data. */
  long keyAddress() {
    return ptrKey.get(JAVA_LONG, STRUCT_FIELD_OFFSET_DATA);
  }

  MemorySegment pointerVal() {
    return ptrVal;
  }

  long copyVal(final MemorySegment into) {
    return Segments.copyOut(ptrVal, into);
  }

  MemorySegment val(final Arena scope) {
    return Segments.out(ptrVal, scope);
  }

  MemorySegment reserved(final Arena scope) {
    return Segments.writable(ptrVal, scope);
  }

  void valIn(final MemorySegment val) {
    if (val.isNative()) {
      Segments.point(val, ptrVal);
    } else {
      valScratch = Segments.copyIn(val, ptrVal, valScratch);
    }
  }

  void valIn(final long size) {
    Segments.reserve(size, ptrVal);
  }

  /**
   * Prepares the key and the two value {@code MDB_val}s for an {@code MDB_MULTIPLE} put: the first
   * gives the data and the size of one element, the second the number of elements.
   *
   * @param key the key (required)
   * @param val the elements, back to back (required)
   * @param elements number of elements
   * @return the pair of {@code MDB_val}s
   */
  MemorySegment inMulti(final MemorySegment key, final MemorySegment val, final int elements) {
    in(key, val);
    ptrArray.set(JAVA_LONG, MDB_VAL_STRUCT_SIZE + STRUCT_FIELD_OFFSET_SIZE, elements);
    ptrVal.set(JAVA_LONG, STRUCT_FIELD_OFFSET_SIZE, val.byteSize() / elements);
    return ptrArray;
  }
}
