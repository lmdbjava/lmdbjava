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

/// Key range type.
///
/// The terminology used in this class is adapted from Google Guava's ranges. Refer to the <a
/// href="https://github.com/google/guava/wiki/RangesExplained">Ranges Explained</a> wiki page for
/// more information. LmddJava prepends either "FORWARD" or "BACKWARD" to denote the iterator order.
///
/// In the examples below, it is assumed the table has keys 2, 4, 6 and 8.
enum KeyRangeType {

  /// Starting on the first key and iterate forward until no keys remain.
  ///
  /// The "start" and "stop" values are ignored.
  ///
  /// In our example, the returned keys would be 2, 4, 6 and 8.
  FORWARD_ALL(true, false, false, false, false),
  /// Start on the passed key (or the first key immediately after it) and iterate forward until no
  /// keys remain.
  ///
  /// The "start" value is required. The "stop" value is ignored.
  ///
  /// In our example and with a passed search key of 5, the returned keys would be 6 and 8. With a
  /// passed key of 6, the returned keys would be 6 and 8.
  FORWARD_AT_LEAST(true, true, true, false, false),
  /// Start on the first key and iterate forward until a key equal to it (or the first key
  /// immediately after it) is reached.
  ///
  /// The "stop" value is required. The "start" value is ignored.
  ///
  /// In our example and with a passed search key of 5, the returned keys would be 2 and 4. With a
  /// passed key of 6, the returned keys would be 2, 4 and 6.
  FORWARD_AT_MOST(true, false, false, true, true),
  /// Iterate forward between the passed keys, matching on the first keys directly equal to the
  /// passed key (or immediately following it in the case of the "start" key, or immediately
  /// preceding it in the case of the "stop" key).
  ///
  /// The "start" and "stop" values are both required.
  ///
  /// In our example and with a passed search range of 3 - 7, the returned keys would be 4 and 6.
  /// With a range of 2 - 6, the keys would be 2, 4 and 6.
  FORWARD_CLOSED(true, true, true, true, true),
  /// Iterate forward between the passed keys, matching on the first keys directly equal to the
  /// passed key (or immediately following it in the case of the "start" key, or immediately
  /// preceding it in the case of the "stop" key). Do not return the "stop" key.
  ///
  /// The "start" and "stop" values are both required.
  ///
  /// In our example and with a passed search range of 3 - 8, the returned keys would be 4 and 6.
  /// With a range of 2 - 6, the keys would be 2 and 4.
  FORWARD_CLOSED_OPEN(true, true, true, true, false),
  /// Start after the passed key (but not equal to it) and iterate forward until no keys remain.
  ///
  /// The "start" value is required. The "stop" value is ignored.
  ///
  /// In our example and with a passed search key of 4, the returned keys would be 6 and 8. With a
  /// passed key of 3, the returned keys would be 4, 6 and 8.
  FORWARD_GREATER_THAN(true, true, false, false, false),
  /// Start on the first key and iterate forward until a key the passed key has been reached (but do
  /// not return that key).
  ///
  /// The "stop" value is required. The "start" value is ignored.
  ///
  /// In our example and with a passed search key of 5, the returned keys would be 2 and 4. With a
  /// passed key of 8, the returned keys would be 2, 4 and 6.
  FORWARD_LESS_THAN(true, false, false, true, false),
  /// Iterate forward between the passed keys but not equal to either of them.
  ///
  /// The "start" and "stop" values are both required.
  ///
  /// In our example and with a passed search range of 3 - 7, the returned keys would be 4 and 6.
  /// With a range of 2 - 8, the key would be 4 and 6.
  FORWARD_OPEN(true, true, false, true, false),
  /// Iterate forward between the passed keys. Do not return the "start" key, but do return the
  /// "stop" key.
  ///
  /// The "start" and "stop" values are both required.
  ///
  /// In our example and with a passed search range of 3 - 8, the returned keys would be 4, 6 and 8.
  /// With a range of 2 - 6, the keys would be 4 and 6.
  FORWARD_OPEN_CLOSED(true, true, false, true, true),
  /// Start on the last key and iterate backward until no keys remain.
  ///
  /// The "start" and "stop" values are ignored.
  ///
  /// In our example, the returned keys would be 8, 6, 4 and 2.
  BACKWARD_ALL(false, false, false, false, false),
  /// Start on the passed key (or the first key immediately preceding it) and iterate backward until
  /// no keys remain.
  ///
  /// The "start" value is required. The "stop" value is ignored.
  ///
  /// In our example and with a passed search key of 5, the returned keys would be 4 and 2. With a
  /// passed key of 6, the returned keys would be 6, 4 and 2. With a passed key of 9, the returned
  /// keys would be 8, 6, 4 and 2.
  BACKWARD_AT_LEAST(false, true, true, false, false),
  /// Start on the last key and iterate backward until a key equal to it (or the first key
  /// immediately preceding it it) is reached.
  ///
  /// The "stop" value is required. The "start" value is ignored.
  ///
  /// In our example and with a passed search key of 5, the returned keys would be 8 and 6. With a
  /// passed key of 6, the returned keys would be 8 and 6.
  BACKWARD_AT_MOST(false, false, false, true, true),
  /// Iterate backward between the passed keys, matching on the first keys directly equal to the
  /// passed key (or immediately preceding it in the case of the "start" key, or immediately
  /// following it in the case of the "stop" key).
  ///
  /// The "start" and "stop" values are both required.
  ///
  /// In our example and with a passed search range of 7 - 3, the returned keys would be 6 and 4.
  /// With a range of 6 - 2, the keys would be 6, 4 and 2. With a range of 9 - 3, the returned keys
  /// would be 8, 6 and 4.
  BACKWARD_CLOSED(false, true, true, true, true),
  /// Iterate backward between the passed keys, matching on the first keys directly equal to the
  /// passed key (or immediately preceding it in the case of the "start" key, or immediately
  /// following it in the case of the "stop" key). Do not return the "stop" key.
  ///
  /// The "start" and "stop" values are both required.
  ///
  /// In our example and with a passed search range of 8 - 3, the returned keys would be 8, 6 and 4.
  /// With a range of 7 - 2, the keys would be 6 and 4. With a range of 9 - 3, the keys would be 8,
  /// 6 and 4.
  BACKWARD_CLOSED_OPEN(false, true, true, true, false),
  /// Start immediate prior to the passed key (but not equal to it) and iterate backward until no
  /// keys remain.
  ///
  /// The "start" value is required. The "stop" value is ignored.
  ///
  /// In our example and with a passed search key of 6, the returned keys would be 4 and 2. With a
  /// passed key of 7, the returned keys would be 6, 4 and 2. With a passed key of 9, the returned
  /// keys would be 8, 6, 4 and 2.
  BACKWARD_GREATER_THAN(false, true, false, false, false),
  /// Start on the last key and iterate backward until the last key greater than the passed "stop"
  /// key is reached. Do not return the "stop" key.
  ///
  /// The "stop" value is required. The "start" value is ignored.
  ///
  /// In our example and with a passed search key of 5, the returned keys would be 8 and 6. With a
  /// passed key of 2, the returned keys would be 8, 6 and 4
  BACKWARD_LESS_THAN(false, false, false, true, false),
  /// Iterate backward between the passed keys, but do not return the passed keys.
  ///
  /// The "start" and "stop" values are both required.
  ///
  /// In our example and with a passed search range of 7 - 2, the returned keys would be 6 and 4.
  /// With a range of 8 - 1, the keys would be 6, 4 and 2. With a range of 9 - 4, the keys would be
  /// 8 and 6.
  BACKWARD_OPEN(false, true, false, true, false),
  /// Iterate backward between the passed keys. Do not return the "start" key, but do return the
  /// "stop" key.
  ///
  /// The "start" and "stop" values are both required.
  ///
  /// In our example and with a passed search range of 7 - 2, the returned keys would be 6, 4 and 2.
  /// With a range of 8 - 4, the keys would be 6 and 4. With a range of 9 - 4, the keys would be 8,
  /// 6 and 4.
  BACKWARD_OPEN_CLOSED(false, true, false, true, true),
  /// Iterate forward over every key that starts with the bytes of the passed prefix.
  ///
  /// The "start" value is required and is the prefix; an empty prefix matches every key. The "stop"
  /// value is ignored. Prefix ranges rely on LMDB's default unsigned lexicographic key order, so
  /// are not supported for databases with [DbiFlags#MDB_REVERSEKEY], [DbiFlags#MDB_INTEGERKEY] or a
  /// native callback comparator.
  ///
  /// In an example table with keys `[1,1]`, `[1,2]`, `[2,1]` and `[2,2]` and a prefix of `[1]`, the
  /// returned keys would be `[1,1]` and `[1,2]`.
  FORWARD_PREFIX(true, true, true, false, false),
  /// Iterate backward over every key that starts with the bytes of the passed prefix. See
  /// [#FORWARD_PREFIX].
  ///
  /// In the [#FORWARD_PREFIX] example table and with a prefix of `[1]`, the returned keys would be
  /// `[1,2]` and `[1,1]`.
  BACKWARD_PREFIX(false, true, true, false, false);

  private final boolean directionForward;
  private final boolean startKeyRequired;
  private final boolean startKeyInclusive;
  private final boolean stopKeyRequired;
  private final boolean stopKeyInclusive;

  KeyRangeType(
      final boolean directionForward,
      final boolean startKeyRequired,
      final boolean startKeyInclusive,
      final boolean stopKeyRequired,
      final boolean stopKeyInclusive) {
    this.directionForward = directionForward;
    this.startKeyRequired = startKeyRequired;
    this.startKeyInclusive = startKeyInclusive;
    this.stopKeyRequired = stopKeyRequired;
    this.stopKeyInclusive = stopKeyInclusive;
  }

  /// Whether the key space is iterated in the order provided by LMDB.
  ///
  /// @return true if forward, false if reverse
  public boolean isDirectionForward() {
    return directionForward;
  }

  /// Whether the iteration requires a "start" key.
  ///
  /// @return true if start key must be non-null
  public boolean isStartKeyRequired() {
    return startKeyRequired;
  }

  /// Is the start key to be treated as inclusive in the range.
  ///
  /// @return true if start key is inclusive. False if not inclusive or no start key is required by
  ///   the range type.
  public boolean isStartKeyInclusive() {
    return startKeyInclusive;
  }

  /// Whether the iteration requires a "stop" key.
  ///
  /// @return true if stop key must be non-null
  public boolean isStopKeyRequired() {
    return stopKeyRequired;
  }

  /// Is the stop key to be treated as inclusive in the range.
  ///
  /// @return true if stop key is inclusive. False if not inclusive or no stop key is required by
  ///   the range type.
  public boolean isStopKeyInclusive() {
    return stopKeyInclusive;
  }

  /// Whether this is a prefix range, [#FORWARD_PREFIX] or [#BACKWARD_PREFIX], whose "start" key is
  /// the prefix.
  ///
  /// @return true for a prefix range
  public boolean isPrefix() {
    return this == FORWARD_PREFIX || this == BACKWARD_PREFIX;
  }
}
