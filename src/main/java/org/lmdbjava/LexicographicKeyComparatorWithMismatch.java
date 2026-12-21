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

import java.lang.foreign.MemorySegment;
import java.util.Objects;

/// Same as [LexicographicKeyComparator], but finds the first differing byte with
/// [MemorySegment#mismatch(MemorySegment, long, long, MemorySegment, long, long)], which is
/// intrinsified to a vectorised comparison. A JMH A/B (see
/// `jmh/src/main/java/org/lmdbjava/CompareLexicographicallyBench.java`) decides whether this
/// candidate replaces the word-at-a-time loop above.
public class LexicographicKeyComparatorWithMismatch implements KeyComparator {

  public static KeyComparator INSTANCE = new LexicographicKeyComparatorWithMismatch();

  /// Same as [LexicographicKeyComparator], but finds the first differing byte with
  /// [MemorySegment#mismatch(MemorySegment, long, long, MemorySegment, long, long)], which is
  /// intrinsified to a vectorised comparison. A JMH A/B (see
  /// `jmh/src/main/java/org/lmdbjava/CompareLexicographicallyBench.java`) decides whether this
  /// candidate replaces the word-at-a-time loop above.
  ///
  /// @param o1 left operand (required)
  /// @param offset offset into o1 (required)
  /// @param size size of o1 (required)
  /// @param o2 right operand (required)
  /// @return as specified by [Comparable] interface
  @Override
  public int compareRaw(MemorySegment o1, long offset, long size, MemorySegment o2) {
    Objects.requireNonNull(o1);
    Objects.requireNonNull(o2);
    final long o2Size = o2.byteSize();
    final long length = Math.min(size, o2Size);
    final long mismatch = MemorySegment.mismatch(o1, offset, offset + length, o2, 0, length);
    if (mismatch == -1) {
      return Long.compare(size, o2Size);
    }
    return Integer.compare(
        Byte.toUnsignedInt(o1.get(JAVA_BYTE, offset + mismatch)),
        Byte.toUnsignedInt(o2.get(JAVA_BYTE, mismatch)));
  }
}
