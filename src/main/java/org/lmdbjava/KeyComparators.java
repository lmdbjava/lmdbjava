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

import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.nio.ByteOrder.BIG_ENDIAN;

import java.lang.foreign.ValueLayout;
import java.util.Comparator;

/// [Comparator]s that match the orders LMDB stores keys in.
public final class KeyComparators {

  private static final ValueLayout.OfLong LONG_BE = JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN);

  // Shared instances, so the iterator can recognise the default order and compare in place
  static final KeyComparator DEFAULT_LEXICOGRAPHIC = LexicographicKeyComparator.INSTANCE;
  static final KeyComparator MISMATCH_LEXICOGRAPHIC =
      LexicographicKeyComparatorWithMismatch.INSTANCE;
  static final KeyComparator INTEGER_KEYS = IntegerKeyUnsignedComparator.INSTANCE;

  private KeyComparators() {}

  static boolean isLexicographic(final KeyComparator comparator) {
    return comparator == DEFAULT_LEXICOGRAPHIC || comparator == MISMATCH_LEXICOGRAPHIC;
  }

  /// The comparator for LMDB's default key order.
  ///
  /// @return a comparator matching LMDB's default order
  public static KeyComparator lexicographic() {
    return DEFAULT_LEXICOGRAPHIC;
  }
}
