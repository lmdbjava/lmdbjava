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

/// A [Comparator] implemented within LmdbJava itself, trusted to compare a key in place: given the
/// whole mapped database (see [Segments#ALL]) and an offset and size locating the key within it,
/// rather than a bounds-checked, read-only slice holding only that key. Sealed to LmdbJava's own
/// comparators, so no comparator a caller supplies is ever handed more than the key it is being
/// asked to compare.
sealed interface TrustedKeyComparator extends Comparator<MemorySegment>
    permits LexicographicKeyComparator,
        LexicographicKeyComparatorWithMismatch,
        IntegerKeyUnsignedComparator {

  @Override
  default int compare(MemorySegment o1, MemorySegment o2) {
    return compareRaw(o1, 0, o1.byteSize(), o2);
  }

  /// Compare a portion of a segment o1 with all of segment o2. The implementation must respect the
  /// offset and size parameters for o1 and not read outside of this.
  ///
  /// @param o1 A segment containing size bytes at position offset for comparison with 02
  /// @param offset The offset into `o1` to start comparing from
  /// @param size The number of bytes to compare
  /// @param o2 The other segment to compare with
  int compareRaw(MemorySegment o1, long offset, long size, MemorySegment o2);
}
