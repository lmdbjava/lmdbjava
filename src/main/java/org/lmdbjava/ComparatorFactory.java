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

/// A factory for creating a [Comparator] from a [DbiFlagSet].
@FunctionalInterface
public interface ComparatorFactory {

  /// Creates a comparator for the supplied [DbiFlagSet]. This will only be called once during the
  /// initialisation of the [Dbi].
  ///
  /// @param dbiFlagSet The flags set on the DB that the returned [KeyComparator] will be used by.
  ///   The flags in the set may impact how the returned [KeyComparator] should behave.
  /// @return A [KeyComparator] applicable to the passed DB flags.
  KeyComparator create(final DbiFlagSet dbiFlagSet);
}
