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

import java.util.Collection;
import java.util.List;
import java.util.Objects;

/// An immutable set of flags for use when opening a [Dbi].
public interface DbiFlagSet extends FlagSet<DbiFlags> {

  /// Gets the immutable empty [DbiFlagSet] instance.
  ///
  /// @return The immutable empty [DbiFlagSet] instance.
  static DbiFlagSet empty() {
    return DbiFlagSetImpl.EMPTY;
  }

  /// Creates an immutable [DbiFlagSet] containing dbiFlag.
  ///
  /// @param dbiFlag The flag to include in the [DbiFlagSet]
  /// @return An immutable [DbiFlagSet] containing just dbiFlag.
  static DbiFlagSet of(final DbiFlags dbiFlag) {
    Objects.requireNonNull(dbiFlag);
    return dbiFlag;
  }

  /// Creates an immutable [DbiFlagSet] containing dbiFlags.
  ///
  /// @param dbiFlags The flags to include in the [DbiFlagSet].
  /// @return An immutable [DbiFlagSet] containing dbiFlags.
  static DbiFlagSet of(final DbiFlags... dbiFlags) {
    return DbiFlagSetImpl.builder().setFlags(dbiFlags).build();
  }

  /// Creates an immutable [DbiFlagSet] containing dbiFlags.
  ///
  /// @param dbiFlags The flags to include in the [DbiFlagSet].
  /// @return An immutable [DbiFlagSet] containing dbiFlags.
  static DbiFlagSet of(final Collection<DbiFlags> dbiFlags) {
    return DbiFlagSetImpl.builder().setFlags(dbiFlags).build();
  }

  /// Creates an immutable [DbiFlagSet] containing the flags set in dbiFlags.
  ///
  /// @param dbiFlags The flags to include in the [DbiFlagSet].
  /// @return An immutable [DbiFlagSet] containing dbiFlags.
  static DbiFlagSet of(final int dbiFlags) {
    final AbstractFlagSet.Builder<DbiFlags, DbiFlagSet> builder = DbiFlagSetImpl.builder();
    for (DbiFlags flag : DbiFlags.values()) {
      if (MaskedFlag.isSet(dbiFlags, flag)) {
        builder.addFlag(flag);
      }
    }
    return builder.build();
  }

  /// Creates a [DbiFlagSet] containing only [DbiFlags] which are not persistent.
  static DbiFlagSet nonPersistent(final DbiFlagSet dbiFlagSet) {
    if (dbiFlagSet == null || dbiFlagSet.isEmpty()) {
      return dbiFlagSet;
    } else {
      final List<DbiFlags> flags =
          dbiFlagSet.flags().stream().filter(flag -> !flag.isPersistent()).toList();
      return DbiFlagSet.of(flags);
    }
  }

  /// Creates a [DbiFlagSet] containing only [DbiFlags] which are persistent.
  static DbiFlagSet persistent(final DbiFlagSet dbiFlagSet) {
    if (dbiFlagSet == null || dbiFlagSet.isEmpty()) {
      return dbiFlagSet;
    } else {
      final List<DbiFlags> flags =
          dbiFlagSet.flags().stream().filter(DbiFlags::isPersistent).toList();
      return DbiFlagSet.of(flags);
    }
  }
}
