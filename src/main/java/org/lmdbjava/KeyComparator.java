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

/// A class for comparing keys in LMDB.
@FunctionalInterface
public interface KeyComparator extends Comparator<MemorySegment> {

  /// Creates a [KeyComparator] from a [Comparator]
  ///
  /// @param comparator The comparator to use.
  /// @return A [KeyComparator] that used comparator.
  static KeyComparator fromComparator(final Comparator<MemorySegment> comparator) {
    Objects.requireNonNull(comparator, "comparator must be provided");
    return comparator::compare;
  }
}
