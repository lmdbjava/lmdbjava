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

import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static org.lmdbjava.Segments.MDB_VAL_STRUCT_SIZE;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

/** An {@code MDB_val} holding a key for {@code mdb_cmp}. */
final class Key {

  // The memory ptrKey points at, held for as long as this Key.
  private MemorySegment keyMemory;
  private final MemorySegment ptrKey = Arena.ofAuto().allocate(MDB_VAL_STRUCT_SIZE, Long.BYTES);
  // Allocated on first use: most Keys hold a range bound of the usual MemorySegment form.
  private MemorySegment keyLong;
  // Allocated on first use, for an IntKeyRange bound.
  private MemorySegment keyInt;

  void keyIn(final MemorySegment key) {
    if (key.isNative()) {
      Segments.point(key, ptrKey);
      keyMemory = key;
    } else {
      keyMemory = Segments.copyIn(key, ptrKey, MemorySegment.NULL);
    }
  }

  /**
   * Points this key at a native-order long key, for {@link DbiFlags#MDB_INTEGERKEY}.
   *
   * @param key the key
   */
  void keyIn(final long key) {
    if (keyLong == null) {
      keyLong = Arena.ofAuto().allocate(JAVA_LONG_UNALIGNED);
    }
    keyLong.set(JAVA_LONG_UNALIGNED, 0, key);
    Segments.point(keyLong, ptrKey);
    keyMemory = keyLong;
  }

  /**
   * Points this key at a native-order int key, for {@link DbiFlags#MDB_INTEGERKEY}.
   *
   * @param key the key
   */
  void keyIn(final int key) {
    if (keyInt == null) {
      keyInt = Arena.ofAuto().allocate(JAVA_INT_UNALIGNED);
    }
    keyInt.set(JAVA_INT_UNALIGNED, 0, key);
    Segments.point(keyInt, ptrKey);
    keyMemory = keyInt;
  }

  MemorySegment pointer() {
    return ptrKey;
  }
}
