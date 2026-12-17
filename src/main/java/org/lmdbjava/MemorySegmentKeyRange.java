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
import static org.lmdbjava.KeyRangeType.BACKWARD_ALL;
import static org.lmdbjava.KeyRangeType.FORWARD_ALL;

import java.lang.foreign.MemorySegment;

/**
 * A {@link KeyRange} whose bounds are {@link MemorySegment}s, for a {@link Dbi}.
 *
 * <p>Immutable once created (although the buffers themselves may not be).
 */
public final class MemorySegmentKeyRange extends AbstractKeyRange {

  private static final MemorySegmentKeyRange BK =
      new MemorySegmentKeyRange(BACKWARD_ALL, null, null);
  private static final MemorySegmentKeyRange FW =
      new MemorySegmentKeyRange(FORWARD_ALL, null, null);
  private final MemorySegment start;
  private final MemorySegment stop;
  private final long startLong;
  private final long stopLong;
  private final boolean longKeys;

  /**
   * Construct a key range.
   *
   * @param type key type
   * @param start start key (required if applicable for the passed range type)
   * @param stop stop key (required if applicable for the passed range type)
   */
  MemorySegmentKeyRange(
      final KeyRangeType type, final MemorySegment start, final MemorySegment stop) {
    this(type, start, stop, -1);
  }

  MemorySegmentKeyRange(
      final KeyRangeType type,
      final MemorySegment start,
      final MemorySegment stop,
      final int addressThreshold) {
    super(type, addressThreshold);
    if (type.isStartKeyRequired()) {
      requireNonNull(start, "Start key is required for this key range type");
    }
    if (type.isStopKeyRequired()) {
      requireNonNull(stop, "Stop key is required for this key range type");
    }
    this.start = start;
    this.stop = stop;
    this.startLong = 0;
    this.stopLong = 0;
    this.longKeys = false;
  }

  /**
   * Construct a key range with native-order long bounds, for {@link DbiFlags#MDB_INTEGERKEY}.
   *
   * @param type key type
   * @param startLong start key, if applicable for the passed range type
   * @param stopLong stop key, if applicable for the passed range type
   * @param addressThreshold see {@link #getAddressThreshold()}
   */
  MemorySegmentKeyRange(
      final KeyRangeType type,
      final long startLong,
      final long stopLong,
      final int addressThreshold) {
    super(type, addressThreshold);
    this.start = null;
    this.stop = null;
    this.startLong = startLong;
    this.stopLong = stopLong;
    this.longKeys = true;
  }

  /**
   * A range of every key, in key order.
   *
   * @return a key range (never null)
   */
  public static MemorySegmentKeyRange all() {
    return FW;
  }

  /**
   * A range of every key, in reverse key order.
   *
   * @return a key range (never null)
   */
  public static MemorySegmentKeyRange allBackward() {
    return BK;
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_AT_LEAST} range.
   *
   * @param start start key (required)
   * @return a key range (never null)
   */
  static MemorySegmentKeyRange atLeast(final MemorySegment start) {
    return new MemorySegmentKeyRange(KeyRangeType.FORWARD_AT_LEAST, start, null);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_AT_LEAST} range.
   *
   * @param start start key (required)
   * @return a key range (never null)
   */
  static MemorySegmentKeyRange atLeastBackward(final MemorySegment start) {
    return new MemorySegmentKeyRange(KeyRangeType.BACKWARD_AT_LEAST, start, null);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_AT_MOST} range.
   *
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  static MemorySegmentKeyRange atMost(final MemorySegment stop) {
    return new MemorySegmentKeyRange(KeyRangeType.FORWARD_AT_MOST, null, stop);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_AT_MOST} range.
   *
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  static MemorySegmentKeyRange atMostBackward(final MemorySegment stop) {
    return new MemorySegmentKeyRange(KeyRangeType.BACKWARD_AT_MOST, null, stop);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_CLOSED} range.
   *
   * @param start start key (required)
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  static MemorySegmentKeyRange closed(final MemorySegment start, final MemorySegment stop) {
    return new MemorySegmentKeyRange(KeyRangeType.FORWARD_CLOSED, start, stop);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_CLOSED} range.
   *
   * @param start start key (required)
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  static MemorySegmentKeyRange closedBackward(final MemorySegment start, final MemorySegment stop) {
    return new MemorySegmentKeyRange(KeyRangeType.BACKWARD_CLOSED, start, stop);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_CLOSED_OPEN} range.
   *
   * @param start start key (required)
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  static MemorySegmentKeyRange closedOpen(final MemorySegment start, final MemorySegment stop) {
    return new MemorySegmentKeyRange(KeyRangeType.FORWARD_CLOSED_OPEN, start, stop);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_CLOSED_OPEN} range.
   *
   * @param start start key (required)
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  static MemorySegmentKeyRange closedOpenBackward(
      final MemorySegment start, final MemorySegment stop) {
    return new MemorySegmentKeyRange(KeyRangeType.BACKWARD_CLOSED_OPEN, start, stop);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_GREATER_THAN} range.
   *
   * @param start start key (required)
   * @return a key range (never null)
   */
  static MemorySegmentKeyRange greaterThan(final MemorySegment start) {
    return new MemorySegmentKeyRange(KeyRangeType.FORWARD_GREATER_THAN, start, null);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_GREATER_THAN} range.
   *
   * @param start start key (required)
   * @return a key range (never null)
   */
  static MemorySegmentKeyRange greaterThanBackward(final MemorySegment start) {
    return new MemorySegmentKeyRange(KeyRangeType.BACKWARD_GREATER_THAN, start, null);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_LESS_THAN} range.
   *
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  static MemorySegmentKeyRange lessThan(final MemorySegment stop) {
    return new MemorySegmentKeyRange(KeyRangeType.FORWARD_LESS_THAN, null, stop);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_LESS_THAN} range.
   *
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  static MemorySegmentKeyRange lessThanBackward(final MemorySegment stop) {
    return new MemorySegmentKeyRange(KeyRangeType.BACKWARD_LESS_THAN, null, stop);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_OPEN} range.
   *
   * @param start start key (required)
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  static MemorySegmentKeyRange open(final MemorySegment start, final MemorySegment stop) {
    return new MemorySegmentKeyRange(KeyRangeType.FORWARD_OPEN, start, stop);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_OPEN} range.
   *
   * @param start start key (required)
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  static MemorySegmentKeyRange openBackward(final MemorySegment start, final MemorySegment stop) {
    return new MemorySegmentKeyRange(KeyRangeType.BACKWARD_OPEN, start, stop);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_OPEN_CLOSED} range.
   *
   * @param start start key (required)
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  static MemorySegmentKeyRange openClosed(final MemorySegment start, final MemorySegment stop) {
    return new MemorySegmentKeyRange(KeyRangeType.FORWARD_OPEN_CLOSED, start, stop);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_OPEN_CLOSED} range.
   *
   * @param start start key (required)
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  static MemorySegmentKeyRange openClosedBackward(
      final MemorySegment start, final MemorySegment stop) {
    return new MemorySegmentKeyRange(KeyRangeType.BACKWARD_OPEN_CLOSED, start, stop);
  }

  /**
   * A range of every key that starts with the prefix's bytes, in key order. The prefix is the
   * range's start key. An empty prefix matches every key.
   *
   * <p>Prefix ranges rely on LMDB's default key order, so are not supported for databases with
   * {@link DbiFlags#MDB_REVERSEKEY}, {@link DbiFlags#MDB_INTEGERKEY} or a native callback
   * comparator.
   *
   * @param prefix key prefix (required)
   * @return a key range (never null)
   */
  public static MemorySegmentKeyRange prefix(final MemorySegment prefix) {
    return new MemorySegmentKeyRange(KeyRangeType.FORWARD_PREFIX, prefix, null);
  }

  /**
   * A range of every key that starts with the prefix's bytes, in reverse key order. See {@link
   * #prefix(MemorySegment)}.
   *
   * @param prefix key prefix (required)
   * @return a key range (never null)
   */
  public static MemorySegmentKeyRange prefixBackward(final MemorySegment prefix) {
    return new MemorySegmentKeyRange(KeyRangeType.BACKWARD_PREFIX, prefix, null);
  }

  /**
   * Start key.
   *
   * @return start key (may be null)
   */
  public MemorySegment start() {
    return start;
  }

  /**
   * Stop key.
   *
   * @return stop key (may be null)
   */
  public MemorySegment stop() {
    return stop;
  }

  /**
   * Whether this range's bounds are native-order longs, set through {@link
   * Builder#startInclusive(long)} or one of its siblings, rather than {@link MemorySegment} bounds.
   * {@link #start()} and {@link #stop()} are null when this is true.
   *
   * @return true if this range has long bounds
   */
  boolean longKeys() {
    return longKeys;
  }

  /**
   * Start key, as a native-order long.
   *
   * @return start key, meaningful only if {@link #longKeys()}
   */
  long startLong() {
    return startLong;
  }

  /**
   * Stop key, as a native-order long.
   *
   * @return stop key, meaningful only if {@link #longKeys()}
   */
  long stopLong() {
    return stopLong;
  }

  /**
   * Start building a key range by choosing its bounds and direction, as an alternative to the
   * static factories. For example {@code MemorySegmentKeyRange.builder().startInclusive(a)
   * .stopExclusive(b).build()} is the same as {@link #closedOpen(MemorySegment, MemorySegment)
   * closedOpen(a, b)}, and adding {@code .reverse()} gives {@link
   * #closedOpenBackward(MemorySegment, MemorySegment) closedOpenBackward(a, b)}.
   *
   * <p>The start key is where iteration begins and the stop key is where it ends, so in a reversed
   * range the start key is the higher one, as with the backward factories. A bound that is not set
   * is unbounded. The result is an ordinary range whose type is the matching {@link KeyRangeType}.
   *
   * @return a new builder (never null)
   */
  public static Builder builder() {
    return new Builder();
  }

  /**
   * Builder for a {@link MemorySegmentKeyRange} before any key is set, from {@link
   * MemorySegmentKeyRange#builder()}. Setting a start or stop key returns a {@link RangeBuilder},
   * setting a prefix returns a {@link PrefixBuilder}, and building without either gives {@link
   * MemorySegmentKeyRange#all()} or {@link MemorySegmentKeyRange#allBackward()}.
   */
  public static final class Builder {

    private boolean forward = true;

    private Builder() {}

    /**
     * Iterate backwards, from the start key down to the stop key.
     *
     * @return this builder
     */
    public Builder reverse() {
      return reverse(true);
    }

    /**
     * Choose the direction of iteration.
     *
     * @param reverse true to iterate backwards, false (the default) to iterate forwards
     * @return this builder
     */
    public Builder reverse(final boolean reverse) {
      forward = !reverse;
      return this;
    }

    /**
     * Begin iteration at the start key, including it.
     *
     * @param start start key (not null)
     * @return a builder for the range
     */
    public RangeBuilder startInclusive(final MemorySegment start) {
      return start(start, true);
    }

    /**
     * Begin iteration just past the start key, excluding it.
     *
     * @param start start key (not null)
     * @return a builder for the range
     */
    public RangeBuilder startExclusive(final MemorySegment start) {
      return start(start, false);
    }

    /**
     * Begin iteration at the start key.
     *
     * @param start start key (not null)
     * @param inclusive whether the start key itself is in the range
     * @return a builder for the range
     */
    public RangeBuilder start(final MemorySegment start, final boolean inclusive) {
      return new RangeBuilder(forward).start(start, inclusive);
    }

    /**
     * Begin iteration at the start key, including it, as a native-order long for {@link
     * DbiFlags#MDB_INTEGERKEY}.
     *
     * @param start start key
     * @return a builder for the range
     */
    public RangeBuilder startInclusive(final long start) {
      return start(start, true);
    }

    /**
     * Begin iteration just past the start key, excluding it, as a native-order long for {@link
     * DbiFlags#MDB_INTEGERKEY}.
     *
     * @param start start key
     * @return a builder for the range
     */
    public RangeBuilder startExclusive(final long start) {
      return start(start, false);
    }

    /**
     * Begin iteration at the start key, as a native-order long for {@link DbiFlags#MDB_INTEGERKEY}.
     * A range built this way must not also set a {@link MemorySegment} bound.
     *
     * @param start start key
     * @param inclusive whether the start key itself is in the range
     * @return a builder for the range
     */
    public RangeBuilder start(final long start, final boolean inclusive) {
      return new RangeBuilder(forward).start(start, inclusive);
    }

    /**
     * End iteration at the stop key, including it.
     *
     * @param stop stop key (not null)
     * @return a builder for the range
     */
    public RangeBuilder stopInclusive(final MemorySegment stop) {
      return stop(stop, true);
    }

    /**
     * End iteration just before the stop key, excluding it.
     *
     * @param stop stop key (not null)
     * @return a builder for the range
     */
    public RangeBuilder stopExclusive(final MemorySegment stop) {
      return stop(stop, false);
    }

    /**
     * End iteration at the stop key.
     *
     * @param stop stop key (not null)
     * @param inclusive whether the stop key itself is in the range
     * @return a builder for the range
     */
    public RangeBuilder stop(final MemorySegment stop, final boolean inclusive) {
      return new RangeBuilder(forward).stop(stop, inclusive);
    }

    /**
     * End iteration at the stop key, including it, as a native-order long for {@link
     * DbiFlags#MDB_INTEGERKEY}.
     *
     * @param stop stop key
     * @return a builder for the range
     */
    public RangeBuilder stopInclusive(final long stop) {
      return stop(stop, true);
    }

    /**
     * End iteration just before the stop key, excluding it, as a native-order long for {@link
     * DbiFlags#MDB_INTEGERKEY}.
     *
     * @param stop stop key
     * @return a builder for the range
     */
    public RangeBuilder stopExclusive(final long stop) {
      return stop(stop, false);
    }

    /**
     * End iteration at the stop key, as a native-order long for {@link DbiFlags#MDB_INTEGERKEY}. A
     * range built this way must not also set a {@link MemorySegment} bound.
     *
     * @param stop stop key
     * @param inclusive whether the stop key itself is in the range
     * @return a builder for the range
     */
    public RangeBuilder stop(final long stop, final boolean inclusive) {
      return new RangeBuilder(forward).stop(stop, inclusive);
    }

    /**
     * Iterate over every key that starts with the prefix's bytes, as {@link
     * MemorySegmentKeyRange#prefix(MemorySegment)} does, or {@link
     * MemorySegmentKeyRange#prefixBackward(MemorySegment)} if reversed. A prefix range has no
     * separate start or stop key.
     *
     * @param prefix key prefix (not null)
     * @return a builder for the prefix range
     */
    public PrefixBuilder prefix(final MemorySegment prefix) {
      return new PrefixBuilder(requireNonNull(prefix, "prefix"), forward);
    }

    /**
     * Build a range over every key.
     *
     * @return {@link MemorySegmentKeyRange#all()}, or {@link MemorySegmentKeyRange#allBackward()}
     *     if reversed
     */
    public MemorySegmentKeyRange build() {
      return forward ? all() : allBackward();
    }
  }

  /**
   * Builder for a prefix {@link MemorySegmentKeyRange}, from {@link Builder#prefix(MemorySegment)}.
   */
  public static final class PrefixBuilder {

    private final MemorySegment prefix;
    private boolean forward;
    private int addressThreshold = -1;

    private PrefixBuilder(final MemorySegment prefix, final boolean forward) {
      this.prefix = prefix;
      this.forward = forward;
    }

    /**
     * Iterate backwards, in reverse key order.
     *
     * @return this builder
     */
    public PrefixBuilder reverse() {
      return reverse(true);
    }

    /**
     * Choose the direction of iteration.
     *
     * @param reverse true to iterate backwards, false to iterate forwards
     * @return this builder
     */
    public PrefixBuilder reverse(final boolean reverse) {
      forward = !reverse;
      return this;
    }

    /**
     * Set how many entries are tested for the prefix, in a read-only transaction, before the rest
     * of the range is ended by key address instead, overriding the default from {@link
     * SystemProperties#PREFIX_THRESHOLD}.
     *
     * <ul>
     *   <li>0: off for this range; every entry is tested for the prefix.
     *   <li>N &gt; 0: test the first N entries, then end the range by address.
     * </ul>
     *
     * <p>It is ignored for an empty prefix, which every key has. It cannot turn ending by address
     * on where it is off for every range: when the property is 0, or the native library is neither
     * LMDB 0.9.x nor 1.x.
     *
     * @param entries entries to test first, or 0 for off (0 or more)
     * @return this builder
     * @throws IllegalArgumentException if entries is negative
     */
    public PrefixBuilder addressThreshold(final int entries) {
      if (entries < 0) {
        throw new IllegalArgumentException("Address threshold must not be negative: " + entries);
      }
      this.addressThreshold = entries;
      return this;
    }

    /**
     * Build the range.
     *
     * @return {@link MemorySegmentKeyRange#prefix(MemorySegment)} or {@link
     *     MemorySegmentKeyRange#prefixBackward(MemorySegment)} (never null)
     */
    public MemorySegmentKeyRange build() {
      return new MemorySegmentKeyRange(
          forward ? KeyRangeType.FORWARD_PREFIX : KeyRangeType.BACKWARD_PREFIX,
          prefix,
          null,
          addressThreshold);
    }
  }

  /**
   * Builder for a {@link MemorySegmentKeyRange} with a start key, a stop key or both, from {@link
   * MemorySegmentKeyRange#builder()}.
   */
  public static final class RangeBuilder {

    private boolean forward;
    private MemorySegment start;
    private boolean startInclusive;
    private MemorySegment stop;
    private boolean stopInclusive;
    private int addressThreshold = -1;
    private long startLong;
    private boolean startLongSet;
    private long stopLong;
    private boolean stopLongSet;

    private RangeBuilder(final boolean forward) {
      this.forward = forward;
    }

    /**
     * Iterate backwards, from the start key down to the stop key.
     *
     * @return this builder
     */
    public RangeBuilder reverse() {
      return reverse(true);
    }

    /**
     * Choose the direction of iteration.
     *
     * @param reverse true to iterate backwards, false to iterate forwards
     * @return this builder
     */
    public RangeBuilder reverse(final boolean reverse) {
      forward = !reverse;
      return this;
    }

    /**
     * Begin iteration at the start key, including it.
     *
     * @param start start key (not null)
     * @return this builder
     */
    public RangeBuilder startInclusive(final MemorySegment start) {
      return start(start, true);
    }

    /**
     * Begin iteration just past the start key, excluding it.
     *
     * @param start start key (not null)
     * @return this builder
     */
    public RangeBuilder startExclusive(final MemorySegment start) {
      return start(start, false);
    }

    /**
     * Begin iteration at the start key.
     *
     * @param start start key (not null)
     * @param inclusive whether the start key itself is in the range
     * @return this builder
     */
    public RangeBuilder start(final MemorySegment start, final boolean inclusive) {
      this.start = requireNonNull(start, "start");
      this.startInclusive = inclusive;
      return this;
    }

    /**
     * Begin iteration at the start key, including it, as a native-order long for {@link
     * DbiFlags#MDB_INTEGERKEY}.
     *
     * @param start start key
     * @return this builder
     */
    public RangeBuilder startInclusive(final long start) {
      return start(start, true);
    }

    /**
     * Begin iteration just past the start key, excluding it, as a native-order long for {@link
     * DbiFlags#MDB_INTEGERKEY}.
     *
     * @param start start key
     * @return this builder
     */
    public RangeBuilder startExclusive(final long start) {
      return start(start, false);
    }

    /**
     * Begin iteration at the start key, as a native-order long for {@link DbiFlags#MDB_INTEGERKEY}.
     * A range built this way must not also set a {@link MemorySegment} bound.
     *
     * @param start start key
     * @param inclusive whether the start key itself is in the range
     * @return this builder
     */
    public RangeBuilder start(final long start, final boolean inclusive) {
      this.startLong = start;
      this.startLongSet = true;
      this.startInclusive = inclusive;
      return this;
    }

    /**
     * End iteration at the stop key, including it.
     *
     * @param stop stop key (not null)
     * @return this builder
     */
    public RangeBuilder stopInclusive(final MemorySegment stop) {
      return stop(stop, true);
    }

    /**
     * End iteration just before the stop key, excluding it.
     *
     * @param stop stop key (not null)
     * @return this builder
     */
    public RangeBuilder stopExclusive(final MemorySegment stop) {
      return stop(stop, false);
    }

    /**
     * End iteration at the stop key.
     *
     * @param stop stop key (not null)
     * @param inclusive whether the stop key itself is in the range
     * @return this builder
     */
    public RangeBuilder stop(final MemorySegment stop, final boolean inclusive) {
      this.stop = requireNonNull(stop, "stop");
      this.stopInclusive = inclusive;
      return this;
    }

    /**
     * End iteration at the stop key, including it, as a native-order long for {@link
     * DbiFlags#MDB_INTEGERKEY}.
     *
     * @param stop stop key
     * @return this builder
     */
    public RangeBuilder stopInclusive(final long stop) {
      return stop(stop, true);
    }

    /**
     * End iteration just before the stop key, excluding it, as a native-order long for {@link
     * DbiFlags#MDB_INTEGERKEY}.
     *
     * @param stop stop key
     * @return this builder
     */
    public RangeBuilder stopExclusive(final long stop) {
      return stop(stop, false);
    }

    /**
     * End iteration at the stop key, as a native-order long for {@link DbiFlags#MDB_INTEGERKEY}. A
     * range built this way must not also set a {@link MemorySegment} bound.
     *
     * @param stop stop key
     * @param inclusive whether the stop key itself is in the range
     * @return this builder
     */
    public RangeBuilder stop(final long stop, final boolean inclusive) {
      this.stopLong = stop;
      this.stopLongSet = true;
      this.stopInclusive = inclusive;
      return this;
    }

    /**
     * Set how many entries are compared with the stop key, in a read-only transaction, before the
     * rest of the range is ended by key address instead, overriding the default from {@link
     * SystemProperties#RANGE_THRESHOLD}.
     *
     * <ul>
     *   <li>0: off for this range; every entry is compared with the stop key.
     *   <li>N &gt; 0: compare the first N entries, then end the range by address. A caller that
     *       knows a range is long can set 1, so only the first entry is compared.
     * </ul>
     *
     * <p>It is ignored for a range built without a stop key, which runs to the end of the database.
     * Prefix ranges set theirs with {@link PrefixBuilder#addressThreshold(int)}. It cannot turn
     * ending by address on where it is off for every range: when the property is 0, or the native
     * library is neither LMDB 0.9.x nor 1.x.
     *
     * @param entries entries to compare first, or 0 for off (0 or more)
     * @return this builder
     * @throws IllegalArgumentException if entries is negative
     */
    public RangeBuilder addressThreshold(final int entries) {
      if (entries < 0) {
        throw new IllegalArgumentException("Address threshold must not be negative: " + entries);
      }
      this.addressThreshold = entries;
      return this;
    }

    /**
     * Build the range.
     *
     * @return a key range with the matching {@link KeyRangeType} (never null)
     * @throws IllegalArgumentException if both a long bound and a {@link MemorySegment} bound were
     *     set
     */
    public MemorySegmentKeyRange build() {
      if ((startLongSet || stopLongSet) && (start != null || stop != null)) {
        throw new IllegalArgumentException(
            "A range cannot mix a long bound with a MemorySegment bound");
      }
      if (startLongSet || stopLongSet) {
        return new MemorySegmentKeyRange(type(), startLong, stopLong, addressThreshold);
      }
      return new MemorySegmentKeyRange(type(), start, stop, addressThreshold);
    }

    private KeyRangeType type() {
      final boolean hasStart = start != null || startLongSet;
      final boolean hasStop = stop != null || stopLongSet;
      if (!hasStop) {
        if (forward) {
          return startInclusive ? KeyRangeType.FORWARD_AT_LEAST : KeyRangeType.FORWARD_GREATER_THAN;
        }
        return startInclusive ? KeyRangeType.BACKWARD_AT_LEAST : KeyRangeType.BACKWARD_GREATER_THAN;
      }
      if (!hasStart) {
        if (forward) {
          return stopInclusive ? KeyRangeType.FORWARD_AT_MOST : KeyRangeType.FORWARD_LESS_THAN;
        }
        return stopInclusive ? KeyRangeType.BACKWARD_AT_MOST : KeyRangeType.BACKWARD_LESS_THAN;
      }
      if (forward) {
        if (startInclusive) {
          return stopInclusive ? KeyRangeType.FORWARD_CLOSED : KeyRangeType.FORWARD_CLOSED_OPEN;
        }
        return stopInclusive ? KeyRangeType.FORWARD_OPEN_CLOSED : KeyRangeType.FORWARD_OPEN;
      }
      if (startInclusive) {
        return stopInclusive ? KeyRangeType.BACKWARD_CLOSED : KeyRangeType.BACKWARD_CLOSED_OPEN;
      }
      return stopInclusive ? KeyRangeType.BACKWARD_OPEN_CLOSED : KeyRangeType.BACKWARD_OPEN;
    }
  }
}
