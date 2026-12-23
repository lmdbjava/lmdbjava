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

import java.util.Comparator;
import java.util.Iterator;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/// A set of flags, each with a bit mask value. Flags can be combined in a set such that the set has
/// a combined bit mask value.
///
/// @param <T> The type of flag in the set, must extend [MaskedFlag].
public interface FlagSet<T extends MaskedFlag> extends Iterable<T> {

  /// The combined mask for this flagSet.
  ///
  /// @return The combined mask for this flagSet.
  int mask();

  /// Combines this [FlagSet] with another and returns the combined mask value.
  ///
  /// @param other The other [FlagSet] to combine with this.
  /// @return The result of combining the mask of this [FlagSet] with the mask of the other
  ///   [FlagSet].
  default int maskWith(final FlagSet<T> other) {
    if (other != null) {
      return MaskedFlag.combine(mask(), other.mask());
    } else {
      return mask();
    }
  }

  /// Get the set of flags in this [FlagSet].
  ///
  /// @return The set of flags in this [FlagSet].
  Set<T> flags();

  /// Tests if flag is non-null and included in this [FlagSet].
  ///
  /// @param flag The flag to test.
  /// @return True if flag is non-null and included in this [FlagSet].
  boolean isSet(T flag);

  /// The number of flags in this set.
  ///
  /// @return The number of flags in this set.
  int size();

  /// Tests if at least one of flags are included in this [FlagSet]
  ///
  /// @param flags The flags to test.
  /// @return True if at least one of flags are included in this [FlagSet]
  default boolean areAnySet(final FlagSet<T> flags) {
    if (flags == null) {
      return false;
    } else {
      for (final T flag : flags) {
        if (isSet(flag)) {
          return true;
        }
      }
    }
    return false;
  }

  /// Tests if this [FlagSet] is empty.
  ///
  /// @return True if this [FlagSet] is empty.
  boolean isEmpty();

  /// Gets an [Iterator] (in no particular order) for the flags in this [FlagSet].
  ///
  /// @return The [Iterator] (in no particular order) for the flags in this [FlagSet].
  @Override
  default Iterator<T> iterator() {
    return flags().iterator();
  }

  default boolean containsAll(final FlagSet<T> other) {
    return other == null || flags().containsAll(other.flags());
  }

  /// Convert this [FlagSet] to a string for use in toString methods.
  ///
  /// @param flagSet The [FlagSet] to convert to a string.
  /// @param <T> The type of the flags in the [FlagSet].
  /// @return The [String] representation of the flagSet.
  static <T extends MaskedFlag> String asString(final FlagSet<T> flagSet) {
    Objects.requireNonNull(flagSet);
    final String flagsStr =
        flagSet.flags().stream()
            .sorted(Comparator.comparingInt(MaskedFlag::mask))
            .map(MaskedFlag::name)
            .collect(Collectors.joining(", "));
    return "FlagSet{" + "flags=[" + flagsStr + "], mask=" + flagSet.mask() + '}';
  }

  /// Convert this [FlagSet] to a string for use in toString methods.
  ///
  /// @param flagSet The [FlagSet] to convert to a string.
  /// @param <T> The type of the flags in the [FlagSet].
  /// @return The [String] representation of the flagSet.
  static <T extends MaskedFlag> String asSimpleString(final FlagSet<T> flagSet) {
    Objects.requireNonNull(flagSet);
    final String flagsStr =
        flagSet.flags().stream()
            .sorted(Comparator.comparingInt(MaskedFlag::mask))
            .map(MaskedFlag::name)
            .collect(Collectors.joining(", "));
    return "[" + flagsStr + "]";
  }

  /// Compares a [FlagSet] to another object. This method is here because a [FlagSet] is
  /// interchangeable with one of the enums it contains, i.e. a single enum value is 'equal' to a
  /// [FlagSet] containing that enum.
  ///
  /// @param flagSet The [FlagSet] to compare.
  /// @param other THe object to compare against the [FlagSet].
  /// @return True if both arguments implement [FlagSet] and contain the same flags.
  static boolean equals(final FlagSet<?> flagSet, final Object other) {
    if (!(other instanceof FlagSet<?> flagSet2)) {
      return false;
    }
    if (flagSet == flagSet2) {
      return true;
    }
    return flagSet != null
        && flagSet.mask() == flagSet2.mask()
        && Objects.equals(flagSet.flags(), flagSet2.flags());
  }

  /// Returns true if both flagSet and flag are non-null and flagSet contains the flag.
  static <T extends MaskedFlag> boolean isSet(final FlagSet<T> flagSet, final T flag) {
    return flagSet != null && flagSet.isSet(flag);
  }
}
