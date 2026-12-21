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

/// An immutable set of flags for use when creating a [Txn].
public interface TxnFlagSet extends FlagSet<TxnFlags> {

  /// Gets the immutable empty [TxnFlagSet] instance.
  ///
  /// @return The immutable empty [TxnFlagSet] instance.
  static TxnFlagSet empty() {
    return TxnFlagSetImpl.EMPTY;
  }

  /// Creates an immutable [TxnFlagSet] containing txnFlag.
  ///
  /// @param txnFlag The flag to include in the [TxnFlagSet]
  /// @return An immutable [TxnFlagSet] containing just txnFlag.
  static TxnFlagSet of(final TxnFlags txnFlag) {
    Objects.requireNonNull(txnFlag);
    return txnFlag;
  }

  /// Creates an immutable [TxnFlagSet] containing txnFlags.
  ///
  /// @param txnFlags The flags to include in the [TxnFlagSet].
  /// @return An immutable [TxnFlagSet] containing txnFlags.
  static TxnFlagSet of(final TxnFlags... txnFlags) {
    if (txnFlags != null && txnFlags.length == 1 && txnFlags[0] != null) {
      return txnFlags[0];
    }
    return TxnFlagSetImpl.builder().setFlags(txnFlags).build();
  }

  /// Creates an immutable [TxnFlagSet] containing txnFlags.
  ///
  /// @param txnFlags The flags to include in the [TxnFlagSet].
  /// @return An immutable [TxnFlagSet] containing txnFlags.
  static TxnFlagSet of(final Collection<TxnFlags> txnFlags) {
    return TxnFlagSetImpl.builder().setFlags(txnFlags).build();
  }
}
