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

import static org.lmdbjava.KeyRangeType.BACKWARD_ALL;
import static org.lmdbjava.KeyRangeType.FORWARD_ALL;

/**
 * A {@link KeyRange} whose bounds are native-order {@code long}s, for a {@link LongDbi} opened with
 * {@link DbiFlags#MDB_INTEGERKEY}.
 *
 * <p>Immutable once created.
 */
public final class LongKeyRange extends AbstractKeyRange {

  private static final LongKeyRange BK = new LongKeyRange(BACKWARD_ALL, 0, 0, -1);
  private static final LongKeyRange FW = new LongKeyRange(FORWARD_ALL, 0, 0, -1);
  private final long startLong;
  private final long stopLong;

  LongKeyRange(
      final KeyRangeType type,
      final long startLong,
      final long stopLong,
      final int addressThreshold) {
    super(type, addressThreshold);
    this.startLong = startLong;
    this.stopLong = stopLong;
  }

  /**
   * A range of every key, in key order.
   *
   * @return a key range (never null)
   */
  public static LongKeyRange all() {
    return FW;
  }

  /**
   * A range of every key, in reverse key order.
   *
   * @return a key range (never null)
   */
  public static LongKeyRange allBackward() {
    return BK;
  }

  /**
   * Start key, as a native-order long.
   *
   * @return start key
   */
  long startLong() {
    return startLong;
  }

  /**
   * Stop key, as a native-order long.
   *
   * @return stop key
   */
  long stopLong() {
    return stopLong;
  }

  /**
   * Start building a key range by choosing its bounds and direction, as an alternative to the
   * static factories.
   *
   * @return a new builder (never null)
   */
  public static Builder builder() {
    return new Builder();
  }

  /**
   * Builder for a {@link LongKeyRange} before any key is set, from {@link LongKeyRange#builder()}.
   * Setting a start or stop key returns a {@link RangeBuilder}, and building without either gives
   * {@link LongKeyRange#all()} or {@link LongKeyRange#allBackward()}.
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
     * @param start start key
     * @return a builder for the range
     */
    public RangeBuilder startInclusive(final long start) {
      return start(start, true);
    }

    /**
     * Begin iteration just past the start key, excluding it.
     *
     * @param start start key
     * @return a builder for the range
     */
    public RangeBuilder startExclusive(final long start) {
      return start(start, false);
    }

    /**
     * Begin iteration at the start key.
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
     * @param stop stop key
     * @return a builder for the range
     */
    public RangeBuilder stopInclusive(final long stop) {
      return stop(stop, true);
    }

    /**
     * End iteration just before the stop key, excluding it.
     *
     * @param stop stop key
     * @return a builder for the range
     */
    public RangeBuilder stopExclusive(final long stop) {
      return stop(stop, false);
    }

    /**
     * End iteration at the stop key.
     *
     * @param stop stop key
     * @param inclusive whether the stop key itself is in the range
     * @return a builder for the range
     */
    public RangeBuilder stop(final long stop, final boolean inclusive) {
      return new RangeBuilder(forward).stop(stop, inclusive);
    }

    /**
     * Build a range over every key.
     *
     * @return {@link LongKeyRange#all()}, or {@link LongKeyRange#allBackward()} if reversed
     */
    public LongKeyRange build() {
      return forward ? all() : allBackward();
    }
  }

  /**
   * Builder for a {@link LongKeyRange} with a start key, a stop key or both, from {@link
   * LongKeyRange#builder()}.
   */
  public static final class RangeBuilder {

    private boolean forward;
    private long start;
    private boolean startSet;
    private boolean startInclusive;
    private long stop;
    private boolean stopSet;
    private boolean stopInclusive;
    private int addressThreshold = -1;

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
     * @param start start key
     * @return this builder
     */
    public RangeBuilder startInclusive(final long start) {
      return start(start, true);
    }

    /**
     * Begin iteration just past the start key, excluding it.
     *
     * @param start start key
     * @return this builder
     */
    public RangeBuilder startExclusive(final long start) {
      return start(start, false);
    }

    /**
     * Begin iteration at the start key.
     *
     * @param start start key
     * @param inclusive whether the start key itself is in the range
     * @return this builder
     */
    public RangeBuilder start(final long start, final boolean inclusive) {
      this.start = start;
      this.startSet = true;
      this.startInclusive = inclusive;
      return this;
    }

    /**
     * End iteration at the stop key, including it.
     *
     * @param stop stop key
     * @return this builder
     */
    public RangeBuilder stopInclusive(final long stop) {
      return stop(stop, true);
    }

    /**
     * End iteration just before the stop key, excluding it.
     *
     * @param stop stop key
     * @return this builder
     */
    public RangeBuilder stopExclusive(final long stop) {
      return stop(stop, false);
    }

    /**
     * End iteration at the stop key.
     *
     * @param stop stop key
     * @param inclusive whether the stop key itself is in the range
     * @return this builder
     */
    public RangeBuilder stop(final long stop, final boolean inclusive) {
      this.stop = stop;
      this.stopSet = true;
      this.stopInclusive = inclusive;
      return this;
    }

    /**
     * Set how many entries are compared with the stop key, in a read-only transaction, before the
     * rest of the range is ended by key address instead, overriding the default from {@link
     * SystemProperties#RANGE_THRESHOLD}.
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
     */
    public LongKeyRange build() {
      return new LongKeyRange(type(), start, stop, addressThreshold);
    }

    private KeyRangeType type() {
      if (!stopSet) {
        if (forward) {
          return startInclusive ? KeyRangeType.FORWARD_AT_LEAST : KeyRangeType.FORWARD_GREATER_THAN;
        }
        return startInclusive ? KeyRangeType.BACKWARD_AT_LEAST : KeyRangeType.BACKWARD_GREATER_THAN;
      }
      if (!startSet) {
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
