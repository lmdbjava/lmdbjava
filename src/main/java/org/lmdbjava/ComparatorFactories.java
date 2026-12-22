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

import java.util.Objects;

/// Utility methods for creating [ComparatorFactory]s.
public final class ComparatorFactories {

  private ComparatorFactories() {}

  /// A [ComparatorFactory] wrapping [#createDefault(DbiFlagSet)].
  public static ComparatorFactory defaultComparatorFactory() {
    return ComparatorFactories::createDefault;
  }

  /// The comparators used by [DbiBuilder.Stage2#defaultComparator()]: the Java comparator for the
  /// database's stored flags, or none for [DbiFlags#MDB_REVERSEKEY]. Will return null if
  /// [DbiFlags#MDB_REVERSEKEY] is set.
  public static KeyComparator createDefault(final DbiFlagSet flags) {
    Objects.requireNonNull(flags);
    if (flags.isSet(DbiFlags.MDB_REVERSEKEY)) {
      return null;
    } else if (flags.isSet(DbiFlags.MDB_INTEGERKEY)) {
      return IntegerKeyUnsignedComparator.INSTANCE;
    } else {
      return LexicographicKeyComparator.INSTANCE;
    }
  }

  /// Functionally the same as [LexicographicKeyComparator] but potentially faster for keys with a
  /// long length (i.e. 100s of bytes). Intended for use with
  /// [org.lmdbjava.DbiBuilder.Stage2#iteratorComparator(ComparatorFactory)] Will throw if
  /// [DbiFlags#MDB_INTEGERKEY] or [DbiFlags#MDB_REVERSEKEY] is set, as this comparator only matches
  /// LMDB's default byte order.
  public static ComparatorFactory lexicographicWithMismatchKeyComparatorFactory() {
    return flags -> {
      if (FlagSet.isSet(flags, DbiFlags.MDB_INTEGERKEY)) {
        throw new UnsupportedOperationException(
            "Integer keys are not supported by this comparator");
      }
      if (FlagSet.isSet(flags, DbiFlags.MDB_REVERSEKEY)) {
        throw new UnsupportedOperationException(
            "Reverse keys are not supported by this comparator");
      }
      return LexicographicKeyComparatorWithMismatch.INSTANCE;
    };
  }
}
