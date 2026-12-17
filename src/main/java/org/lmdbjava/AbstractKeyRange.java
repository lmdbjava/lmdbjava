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

import static java.util.Objects.requireNonNull;

abstract sealed class AbstractKeyRange implements KeyRange
    permits MemorySegmentKeyRange, LongKeyRange, IntKeyRange {

  private final KeyRangeType type;
  private final int addressThreshold;

  AbstractKeyRange(final KeyRangeType type, final int addressThreshold) {
    this.type = requireNonNull(type, "Key range type is required");
    this.addressThreshold = addressThreshold;
  }

  /**
   * Key range type.
   *
   * @return type (never null)
   */
  KeyRangeType type() {
    return type;
  }

  /**
   * How many entries of this range are compared with its stop key, or tested for its prefix, in a
   * read-only transaction before the rest is ended by key address, as set by {@link
   * MemorySegmentKeyRange.RangeBuilder#addressThreshold(int)} or {@link
   * MemorySegmentKeyRange.PrefixBuilder#addressThreshold(int)}.
   *
   * @return the range's threshold, or -1 if it uses the default from {@link
   *     SystemProperties#RANGE_THRESHOLD} or {@link SystemProperties#PREFIX_THRESHOLD}
   */
  int getAddressThreshold() {
    return addressThreshold;
  }
}
