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
import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.nio.ByteOrder.BIG_ENDIAN;
import static java.util.Objects.requireNonNull;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Comparator;

/// [Comparator]s that match the orders LMDB stores keys in.
public final class KeyComparators {

  private static final ValueLayout.OfLong LONG_BE = JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN);

  // Shared instances, so the iterator can recognise the default order and compare in place
  private static final Comparator<MemorySegment> LEXICOGRAPHIC =
      KeyComparators::compareLexicographically;
  private static final Comparator<MemorySegment> INTEGER_KEYS =
      KeyComparators::compareAsIntegerKeys;

  private KeyComparators() {}

  static boolean isLexicographic(final Comparator<MemorySegment> comparator) {
    return comparator == LEXICOGRAPHIC;
  }

  /// Compares keys as unsigned bytes, as LMDB does by default.
  ///
  /// @param o1 left operand (required)
  /// @param o2 right operand (required)
  /// @return as specified by [Comparable] interface
  public static int compareLexicographically(final MemorySegment o1, final MemorySegment o2) {
    requireNonNull(o1);
    requireNonNull(o2);
    return compareLexicographically(o1, 0, o1.byteSize(), o2);
  }

  /// As [#compareLexicographically(MemorySegment, MemorySegment)], with the first key given as
  /// `size` bytes of `s1` from `offset`, so a key can be compared where it lies.
  // TODO Consider using MemorySegment.mismatch(s1, offset, offset + size, o2, 0, o2.byteSize()),
  // which is intrinsified to a vectorised mismatch and should beat this loop on longer keys. It
  // carries more fixed call overhead though, so only adopt it if a JMH A/B shows it also wins on
  // the short keys LMDB usually holds.
  static int compareLexicographically(
      final MemorySegment s1, final long offset, final long size, final MemorySegment o2) {
    final long length = Math.min(size, o2.byteSize());
    final long words = length & ~(Long.BYTES - 1);
    for (long i = 0; i < words; i += Long.BYTES) {
      final long w1 = s1.get(LONG_BE, offset + i);
      final long w2 = o2.get(LONG_BE, i);
      if (w1 != w2) {
        return Long.compareUnsigned(w1, w2);
      }
    }
    for (long i = words; i < length; i++) {
      final int c =
          Integer.compare(
              Byte.toUnsignedInt(s1.get(JAVA_BYTE, offset + i)),
              Byte.toUnsignedInt(o2.get(JAVA_BYTE, i)));
      if (c != 0) {
        return c;
      }
    }
    return Long.compare(size, o2.byteSize());
  }

  /**
   * As {@link #compareLexicographically(MemorySegment, long, long, MemorySegment)}, but finds the
   * first differing byte with {@link MemorySegment#mismatch(MemorySegment, long, long,
   * MemorySegment, long, long)}, which is intrinsified to a vectorised comparison. A JMH A/B (see
   * {@code jmh/src/main/java/org/lmdbjava/CompareLexicographicallyBench.java}) decides whether this
   * candidate replaces the word-at-a-time loop above.
   */
  static int compareLexicographicallyWithMismatch(
      final MemorySegment s1, final long offset, final long size, final MemorySegment o2) {
    final long o2Size = o2.byteSize();
    final long length = Math.min(size, o2Size);
    final long mismatch = MemorySegment.mismatch(s1, offset, offset + length, o2, 0, length);
    if (mismatch == -1) {
      return Long.compare(size, o2Size);
    }
    return Integer.compare(
        Byte.toUnsignedInt(s1.get(JAVA_BYTE, offset + mismatch)),
        Byte.toUnsignedInt(o2.get(JAVA_BYTE, mismatch)));
  }

  /// Compares 4 or 8 byte unsigned integer keys in native byte order, as used by
  /// [DbiFlags#MDB_INTEGERKEY].
  ///
  /// @param o1 left operand (required)
  /// @param o2 right operand (required)
  /// @return as specified by [Comparable] interface
  public static int compareAsIntegerKeys(final MemorySegment o1, final MemorySegment o2) {
    requireNonNull(o1);
    requireNonNull(o2);
    final long length = o1.byteSize();
    if (length != o2.byteSize()) {
      throw new IllegalArgumentException(
          "Integer keys must have identical lengths, not " + length + " and " + o2.byteSize());
    }
    if (length == Long.BYTES) {
      return Long.compareUnsigned(o1.get(JAVA_LONG_UNALIGNED, 0), o2.get(JAVA_LONG_UNALIGNED, 0));
    }
    if (length == Integer.BYTES) {
      return Integer.compareUnsigned(o1.get(JAVA_INT_UNALIGNED, 0), o2.get(JAVA_INT_UNALIGNED, 0));
    }
    return compareLexicographically(o1, o2);
  }

  /// The comparator for a database with the given flags.
  ///
  /// @param dbiFlagSet the database's flags
  /// @return a comparator matching LMDB's order
  /// @throws IllegalArgumentException if [DbiFlags#MDB_REVERSEKEY] is set, as there is no Java
  ///   comparator for its order
  public static Comparator<MemorySegment> forFlags(final DbiFlagSet dbiFlagSet) {
    if (dbiFlagSet.isSet(DbiFlags.MDB_REVERSEKEY)) {
      throw new IllegalArgumentException("No Java comparator for " + DbiFlags.MDB_REVERSEKEY);
    }
    return dbiFlagSet.isSet(DbiFlags.MDB_INTEGERKEY) ? INTEGER_KEYS : LEXICOGRAPHIC;
  }

  /// The comparator for LMDB's default key order.
  ///
  /// @return a comparator matching LMDB's default order
  public static Comparator<MemorySegment> lexicographic() {
    return LEXICOGRAPHIC;
  }
}
