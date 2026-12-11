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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static org.lmdbjava.Env.SHOULD_CHECK;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

/** Moves {@link MemorySegment}s in and out of LMDB's {@code MDB_val} structures. */
final class Segments {

  static final int MDB_VAL_STRUCT_SIZE = 2 * Long.BYTES;
  static final int STRUCT_FIELD_OFFSET_DATA = Long.BYTES;
  static final int STRUCT_FIELD_OFFSET_SIZE = 0;

  private Segments() {}

  /**
   * Points an {@code MDB_val} at a segment, copying a heap segment to native memory.
   *
   * @return the native copy, which must stay reachable for the call, or null if none was needed
   */
  static MemorySegment in(final MemorySegment segment, final MemorySegment val) {
    if (segment.isNative()) {
      val.set(JAVA_LONG, STRUCT_FIELD_OFFSET_SIZE, segment.byteSize());
      val.set(JAVA_LONG, STRUCT_FIELD_OFFSET_DATA, segment.address());
      return null;
    }
    final MemorySegment copy = Arena.ofAuto().allocate(Math.max(1, segment.byteSize()));
    MemorySegment.copy(segment, 0, copy, 0, segment.byteSize());
    val.set(JAVA_LONG, STRUCT_FIELD_OFFSET_SIZE, segment.byteSize());
    val.set(JAVA_LONG, STRUCT_FIELD_OFFSET_DATA, copy.address());
    return copy;
  }

  static void reserve(final long size, final MemorySegment val) {
    val.set(JAVA_LONG, STRUCT_FIELD_OFFSET_SIZE, size);
    val.set(JAVA_LONG, STRUCT_FIELD_OFFSET_DATA, 0);
  }

  static MemorySegment out(final MemorySegment val) {
    return MemorySegment.ofAddress(val.get(JAVA_LONG, STRUCT_FIELD_OFFSET_DATA))
        .reinterpret(val.get(JAVA_LONG, STRUCT_FIELD_OFFSET_SIZE));
  }

  /**
   * The segment an {@code MDB_val} points at, valid until the scope closes.
   *
   * @param val the {@code MDB_val}
   * @param scope the owning transaction's arena, or null for an unchecked segment
   * @return the segment
   */
  static MemorySegment out(final MemorySegment val, final Arena scope) {
    final long address = val.get(JAVA_LONG, STRUCT_FIELD_OFFSET_DATA);
    final long size = val.get(JAVA_LONG, STRUCT_FIELD_OFFSET_SIZE);
    final MemorySegment segment = MemorySegment.ofAddress(address);
    // SHOULD_CHECK is a constant, so when checks are off only the unscoped form is compiled.
    return SHOULD_CHECK && scope != null
        ? segment.reinterpret(size, scope, null)
        : segment.reinterpret(size);
  }

  static boolean containsPrefix(final MemorySegment key, final MemorySegment prefix) {
    final long length = prefix.byteSize();
    return key.byteSize() >= length
        && MemorySegment.mismatch(key, 0, length, prefix, 0, length) == -1;
  }

  /**
   * The smallest key greater than every key with the given prefix, or null if there is none.
   *
   * @param prefix the prefix
   * @return a new heap segment, or null when the prefix is empty or every byte is 0xFF
   */
  static MemorySegment prefixSuccessor(final MemorySegment prefix) {
    for (long i = prefix.byteSize() - 1; i >= 0; i--) {
      final byte b = prefix.get(JAVA_BYTE, i);
      if (b != (byte) 0xFF) {
        final byte[] successor = prefix.asSlice(0, i + 1).toArray(JAVA_BYTE);
        successor[(int) i] = (byte) (b + 1);
        return MemorySegment.ofArray(successor);
      }
    }
    return null;
  }
}
