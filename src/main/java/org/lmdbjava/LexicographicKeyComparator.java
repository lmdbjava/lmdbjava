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
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.nio.ByteOrder.BIG_ENDIAN;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

/// Compares keys as unsigned bytes. This is functionally equivalent to LMDB's default comparison.
public final class LexicographicKeyComparator implements TrustedKeyComparator {

  public static final KeyComparator INSTANCE = new LexicographicKeyComparator();

  private static final ValueLayout.OfLong LONG_BE = JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN);

  /// Compares keys as unsigned bytes, as LMDB does by default. In benchmarking, this is faster than
  /// [LexicographicKeyComparatorWithMismatch] with small keys, i.e. less than 100 bytes or so.
  ///
  /// @param o1 The first [MemorySegment] to compare
  /// @param offset offset of o1 (required)
  /// @param size size of o1 (required)
  /// @param o2 The second [MemorySegment] to compare
  @Override
  public int compareRaw(MemorySegment o1, long offset, long size, MemorySegment o2) {
    final long length = Math.min(size, o2.byteSize());
    final long words = length & ~(Long.BYTES - 1);
    for (long i = 0; i < words; i += Long.BYTES) {
      final long w1 = o1.get(LONG_BE, offset + i);
      final long w2 = o2.get(LONG_BE, i);
      if (w1 != w2) {
        return Long.compareUnsigned(w1, w2);
      }
    }
    for (long i = words; i < length; i++) {
      final int c =
          Integer.compare(
              Byte.toUnsignedInt(o1.get(JAVA_BYTE, offset + i)),
              Byte.toUnsignedInt(o2.get(JAVA_BYTE, i)));
      if (c != 0) {
        return c;
      }
    }
    return Long.compare(size, o2.byteSize());
  }
}
