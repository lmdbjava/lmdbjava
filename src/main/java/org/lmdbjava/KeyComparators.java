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

import java.lang.foreign.MemorySegment;
import java.util.Comparator;
import java.util.Objects;

/// [Comparator]s that match the orders LMDB stores keys in.
public final class KeyComparators {

  // Shared instances, so the iterator can recognise the default order and compare in place
  /// LMDBJava's default Lexicographic [Comparator].
  static final KeyComparator DEFAULT_LEXICOGRAPHIC = LexicographicKeyComparator.INSTANCE;

  /// An alternative lexicographic [Comparator] that uses
  /// [java.lang.foreign.MemorySegment#mismatch(MemorySegment, long, long, MemorySegment, long,
  /// long)]. This may be faster than [DEFAULT_LEXICOGRAPHIC] for longer keys.
  static final KeyComparator MISMATCH_LEXICOGRAPHIC =
      LexicographicKeyComparatorWithMismatch.INSTANCE;

  /// LMDBJava's default [Comparator] for unsigned integer/long keys.
  static final KeyComparator INTEGER_KEYS = IntegerKeyUnsignedComparator.INSTANCE;

  private KeyComparators() {}

  /// Return the LMDBJava's default Lexicographic [Comparator].
  @SuppressWarnings("unused")
  public static KeyComparator lexicographic() {
    return DEFAULT_LEXICOGRAPHIC;
  }

  /// Return the LMDBJava's default [Comparator] for unsigned integer/long keys.
  @SuppressWarnings("unused")
  public static KeyComparator defaultIntegerKey() {
    return INTEGER_KEYS;
  }

  /// Return LMDBJava's alternative lexicographic [Comparator] that may be faster than
  /// [#lexicographic()] for longer keys.
  public static KeyComparator lexicographicWithMismatch() {
    return MISMATCH_LEXICOGRAPHIC;
  }

  /// Creates a [KeyComparator] from a [Comparator]
  ///
  /// @param comparator The comparator to use.
  /// @return A [KeyComparator] that used comparator.
  public static KeyComparator fromComparator(final Comparator<MemorySegment> comparator) {
    Objects.requireNonNull(comparator, "comparator must be provided");
    return comparator::compare;
  }
}
