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
import java.util.Objects;

/// An immutable set of flags for use when opening the [Env].
public interface EnvFlagSet extends FlagSet<EnvFlags> {

  /// Gets the immutable empty [EnvFlagSet] instance.
  ///
  /// @return The immutable empty [EnvFlagSet] instance.
  static EnvFlagSet empty() {
    return EnvFlagSetImpl.EMPTY;
  }

  /// Creates an immutable [EnvFlagSet] containing envFlag.
  ///
  /// @param envFlag The flag to include in the [EnvFlagSet]
  /// @return An immutable [EnvFlagSet] containing just envFlag.
  static EnvFlagSet of(final EnvFlags envFlag) {
    Objects.requireNonNull(envFlag);
    return envFlag;
  }

  /// Creates an immutable [EnvFlagSet] containing envFlags.
  ///
  /// @param envFlags The flags to include in the [EnvFlagSet].
  /// @return An immutable [EnvFlagSet] containing envFlags.
  static EnvFlagSet of(final EnvFlags... envFlags) {
    return EnvFlagSetImpl.builder().setFlags(envFlags).build();
  }

  /// Creates an immutable [EnvFlagSet] containing envFlags.
  ///
  /// @param envFlags The flags to include in the [EnvFlagSet].
  /// @return An immutable [EnvFlagSet] containing envFlags.
  static EnvFlagSet of(final Collection<EnvFlags> envFlags) {
    return EnvFlagSetImpl.builder().setFlags(envFlags).build();
  }
}
