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
import static java.util.Objects.requireNonNull;

import java.lang.foreign.MemorySegment;

/// Compares 4 or 8 byte unsigned integer keys in native byte order, as used by
/// [DbiFlags#MDB_INTEGERKEY].
public final class IntegerKeyUnsignedComparator implements TrustedKeyComparator {

  public static final KeyComparator INSTANCE = new IntegerKeyUnsignedComparator();

  /// @param o1 left operand (required)
  /// @param offset offset of o1 (required)
  /// @param size size of o1 (required)
  /// @param o2 right operand (required)
  /// @return as specified by [Comparable] interface
  @Override
  public int compareRaw(MemorySegment o1, long offset, long size, MemorySegment o2) {
    requireNonNull(o1);
    requireNonNull(o2);
    if (size != o2.byteSize()) {
      throw new IllegalArgumentException(
          "Integer keys must have identical lengths, not " + size + " and " + o2.byteSize());
    }
    // LMDB owned memory is 2-byte aligned, so we cannot use 4/8 byte aligned access
    if (size == Long.BYTES) {
      return Long.compareUnsigned(
          o1.get(JAVA_LONG_UNALIGNED, offset), o2.get(JAVA_LONG_UNALIGNED, 0));
    }
    if (size == Integer.BYTES) {
      return Integer.compareUnsigned(
          o1.get(JAVA_INT_UNALIGNED, offset), o2.get(JAVA_INT_UNALIGNED, 0));
    }
    // Both are trusted, in-package comparators; INSTANCE is public as a plain KeyComparator, so
    // the raw in-place method needs this cast to reach it.
    return ((TrustedKeyComparator) LexicographicKeyComparator.INSTANCE)
        .compareRaw(o1, offset, size, o2);
  }
}
