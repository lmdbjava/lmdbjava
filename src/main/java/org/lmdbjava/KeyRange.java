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

/**
 * Limits the range and direction of keys to iterate.
 *
 * <p>Immutable once created (although the buffers themselves may not be).
 *
 * @param <T> buffer type
 */
public final class KeyRange<T> {

  private static final KeyRange<?> BK = new KeyRange<>(BACKWARD_ALL, null, null);
  private static final KeyRange<?> FW = new KeyRange<>(FORWARD_ALL, null, null);
  private final T start;
  private final T stop;
  private final KeyRangeType type;
  private final int addressThreshold;
  private final long startLong;
  private final long stopLong;
  private final boolean longKeys;

  /**
   * Construct a key range.
   *
   * <p>End user code may find it more expressive to use one of the static methods provided on this
   * class.
   *
   * @param type key type
   * @param start start key (required if applicable for the passed range type)
   * @param stop stop key (required if applicable for the passed range type)
   */
  public KeyRange(final KeyRangeType type, final T start, final T stop) {
    this(type, start, stop, -1);
  }

  KeyRange(final KeyRangeType type, final T start, final T stop, final int addressThreshold) {
    requireNonNull(type, "Key range type is required");
    if (type.isStartKeyRequired()) {
      requireNonNull(start, "Start key is required for this key range type");
    }
    if (type.isStopKeyRequired()) {
      requireNonNull(stop, "Stop key is required for this key range type");
    }
    this.start = start;
    this.stop = stop;
    this.type = type;
    this.addressThreshold = addressThreshold;
    this.startLong = 0;
    this.stopLong = 0;
    this.longKeys = false;
  }

  KeyRange(
      final KeyRangeType type,
      final long startLong,
      final long stopLong,
      final int addressThreshold) {
    this.type = requireNonNull(type, "Key range type is required");
    this.start = null;
    this.stop = null;
    this.addressThreshold = addressThreshold;
    this.startLong = startLong;
    this.stopLong = stopLong;
    this.longKeys = true;
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_ALL} range.
   *
   * @param <T> buffer type
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> all() {
    return (KeyRange<T>) FW;
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_ALL} range.
   *
   * @param <T> buffer type
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> allBackward() {
    return (KeyRange<T>) BK;
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_AT_LEAST} range.
   *
   * @param <T> buffer type
   * @param start start key (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> atLeast(final T start) {
    return new KeyRange<>(KeyRangeType.FORWARD_AT_LEAST, start, null);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_AT_LEAST} range.
   *
   * @param <T> buffer type
   * @param start start key (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> atLeastBackward(final T start) {
    return new KeyRange<>(KeyRangeType.BACKWARD_AT_LEAST, start, null);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_AT_MOST} range.
   *
   * @param <T> buffer type
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> atMost(final T stop) {
    return new KeyRange<>(KeyRangeType.FORWARD_AT_MOST, null, stop);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_AT_MOST} range.
   *
   * @param <T> buffer type
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> atMostBackward(final T stop) {
    return new KeyRange<>(KeyRangeType.BACKWARD_AT_MOST, null, stop);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_CLOSED} range.
   *
   * @param <T> buffer type
   * @param start start key (required)
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> closed(final T start, final T stop) {
    return new KeyRange<>(KeyRangeType.FORWARD_CLOSED, start, stop);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_CLOSED} range.
   *
   * @param <T> buffer type
   * @param start start key (required)
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> closedBackward(final T start, final T stop) {
    return new KeyRange<>(KeyRangeType.BACKWARD_CLOSED, start, stop);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_CLOSED_OPEN} range.
   *
   * @param <T> buffer type
   * @param start start key (required)
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> closedOpen(final T start, final T stop) {
    return new KeyRange<>(KeyRangeType.FORWARD_CLOSED_OPEN, start, stop);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_CLOSED_OPEN} range.
   *
   * @param <T> buffer type
   * @param start start key (required)
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> closedOpenBackward(final T start, final T stop) {
    return new KeyRange<>(KeyRangeType.BACKWARD_CLOSED_OPEN, start, stop);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_GREATER_THAN} range.
   *
   * @param <T> buffer type
   * @param start start key (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> greaterThan(final T start) {
    return new KeyRange<>(KeyRangeType.FORWARD_GREATER_THAN, start, null);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_GREATER_THAN} range.
   *
   * @param <T> buffer type
   * @param start start key (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> greaterThanBackward(final T start) {
    return new KeyRange<>(KeyRangeType.BACKWARD_GREATER_THAN, start, null);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_LESS_THAN} range.
   *
   * @param <T> buffer type
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> lessThan(final T stop) {
    return new KeyRange<>(KeyRangeType.FORWARD_LESS_THAN, null, stop);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_LESS_THAN} range.
   *
   * @param <T> buffer type
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> lessThanBackward(final T stop) {
    return new KeyRange<>(KeyRangeType.BACKWARD_LESS_THAN, null, stop);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_OPEN} range.
   *
   * @param <T> buffer type
   * @param start start key (required)
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> open(final T start, final T stop) {
    return new KeyRange<>(KeyRangeType.FORWARD_OPEN, start, stop);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_OPEN} range.
   *
   * @param <T> buffer type
   * @param start start key (required)
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> openBackward(final T start, final T stop) {
    return new KeyRange<>(KeyRangeType.BACKWARD_OPEN, start, stop);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_OPEN_CLOSED} range.
   *
   * @param <T> buffer type
   * @param start start key (required)
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> openClosed(final T start, final T stop) {
    return new KeyRange<>(KeyRangeType.FORWARD_OPEN_CLOSED, start, stop);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_OPEN_CLOSED} range.
   *
   * @param <T> buffer type
   * @param start start key (required)
   * @param stop stop key (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> openClosedBackward(final T start, final T stop) {
    return new KeyRange<>(KeyRangeType.BACKWARD_OPEN_CLOSED, start, stop);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_PREFIX} range: every key that starts with the prefix's
   * bytes, in key order. The prefix is the range's start key. An empty prefix matches every key.
   *
   * <p>Prefix ranges rely on LMDB's default key order, so are not supported for databases with
   * {@link DbiFlags#MDB_REVERSEKEY}, {@link DbiFlags#MDB_INTEGERKEY} or a native callback
   * comparator.
   *
   * @param <T> buffer type
   * @param prefix key prefix (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> prefix(final T prefix) {
    return new KeyRange<>(KeyRangeType.FORWARD_PREFIX, prefix, null);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_PREFIX} range: every key that starts with the prefix's
   * bytes, in reverse key order. See {@link #prefix(Object)}.
   *
   * @param <T> buffer type
   * @param prefix key prefix (required)
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> prefixBackward(final T prefix) {
    return new KeyRange<>(KeyRangeType.BACKWARD_PREFIX, prefix, null);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_AT_LEAST} range over {@code long} keys.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   *
   * @param <T> buffer type
   * @param start start key
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> atLeastLong(final long start) {
    return new KeyRange<>(KeyRangeType.FORWARD_AT_LEAST, start, 0L, -1);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_AT_LEAST} range over {@code long} keys.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   *
   * @param <T> buffer type
   * @param start start key
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> atLeastBackwardLong(final long start) {
    return new KeyRange<>(KeyRangeType.BACKWARD_AT_LEAST, start, 0L, -1);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_AT_MOST} range over {@code long} keys.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   *
   * @param <T> buffer type
   * @param stop stop key
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> atMostLong(final long stop) {
    return new KeyRange<>(KeyRangeType.FORWARD_AT_MOST, 0L, stop, -1);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_AT_MOST} range over {@code long} keys.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   *
   * @param <T> buffer type
   * @param stop stop key
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> atMostBackwardLong(final long stop) {
    return new KeyRange<>(KeyRangeType.BACKWARD_AT_MOST, 0L, stop, -1);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_CLOSED} range over {@code long} keys.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   *
   * @param <T> buffer type
   * @param start start key
   * @param stop stop key
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> closedLong(final long start, final long stop) {
    return new KeyRange<>(KeyRangeType.FORWARD_CLOSED, start, stop, -1);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_CLOSED} range over {@code long} keys.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   *
   * @param <T> buffer type
   * @param start start key
   * @param stop stop key
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> closedBackwardLong(final long start, final long stop) {
    return new KeyRange<>(KeyRangeType.BACKWARD_CLOSED, start, stop, -1);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_CLOSED_OPEN} range over {@code long} keys.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   *
   * @param <T> buffer type
   * @param start start key
   * @param stop stop key
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> closedOpenLong(final long start, final long stop) {
    return new KeyRange<>(KeyRangeType.FORWARD_CLOSED_OPEN, start, stop, -1);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_CLOSED_OPEN} range over {@code long} keys.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   *
   * @param <T> buffer type
   * @param start start key
   * @param stop stop key
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> closedOpenBackwardLong(final long start, final long stop) {
    return new KeyRange<>(KeyRangeType.BACKWARD_CLOSED_OPEN, start, stop, -1);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_GREATER_THAN} range over {@code long} keys.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   *
   * @param <T> buffer type
   * @param start start key
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> greaterThanLong(final long start) {
    return new KeyRange<>(KeyRangeType.FORWARD_GREATER_THAN, start, 0L, -1);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_GREATER_THAN} range over {@code long} keys.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   *
   * @param <T> buffer type
   * @param start start key
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> greaterThanBackwardLong(final long start) {
    return new KeyRange<>(KeyRangeType.BACKWARD_GREATER_THAN, start, 0L, -1);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_LESS_THAN} range over {@code long} keys.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   *
   * @param <T> buffer type
   * @param stop stop key
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> lessThanLong(final long stop) {
    return new KeyRange<>(KeyRangeType.FORWARD_LESS_THAN, 0L, stop, -1);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_LESS_THAN} range over {@code long} keys.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   *
   * @param <T> buffer type
   * @param stop stop key
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> lessThanBackwardLong(final long stop) {
    return new KeyRange<>(KeyRangeType.BACKWARD_LESS_THAN, 0L, stop, -1);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_OPEN} range over {@code long} keys.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   *
   * @param <T> buffer type
   * @param start start key
   * @param stop stop key
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> openLong(final long start, final long stop) {
    return new KeyRange<>(KeyRangeType.FORWARD_OPEN, start, stop, -1);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_OPEN} range over {@code long} keys.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   *
   * @param <T> buffer type
   * @param start start key
   * @param stop stop key
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> openBackwardLong(final long start, final long stop) {
    return new KeyRange<>(KeyRangeType.BACKWARD_OPEN, start, stop, -1);
  }

  /**
   * Create a {@link KeyRangeType#FORWARD_OPEN_CLOSED} range over {@code long} keys.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   *
   * @param <T> buffer type
   * @param start start key
   * @param stop stop key
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> openClosedLong(final long start, final long stop) {
    return new KeyRange<>(KeyRangeType.FORWARD_OPEN_CLOSED, start, stop, -1);
  }

  /**
   * Create a {@link KeyRangeType#BACKWARD_OPEN_CLOSED} range over {@code long} keys.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   *
   * @param <T> buffer type
   * @param start start key
   * @param stop stop key
   * @return a key range (never null)
   */
  public static <T> KeyRange<T> openClosedBackwardLong(final long start, final long stop) {
    return new KeyRange<>(KeyRangeType.BACKWARD_OPEN_CLOSED, start, stop, -1);
  }

  /**
   * Start key.
   *
   * @return start key, or null if this range {@link #hasLongKeys()}
   */
  public T getStart() {
    return start;
  }

  /**
   * Whether this range's bounds are primitive {@code long} keys rather than buffers, in which case
   * {@link #getStartLong()} and {@link #getStopLong()} hold them and {@link #getStart()} and {@link
   * #getStop()} are null.
   *
   * <p>Such a range may only be used with a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are
   * 8 bytes.
   *
   * @return true if the bounds are long keys
   */
  public boolean hasLongKeys() {
    return longKeys;
  }

  /**
   * Start key of a {@link #hasLongKeys() long} range.
   *
   * @return start key, or 0 if this range has no start key or is not a long range
   */
  public long getStartLong() {
    return startLong;
  }

  /**
   * Stop key of a {@link #hasLongKeys() long} range.
   *
   * @return stop key, or 0 if this range has no stop key or is not a long range
   */
  public long getStopLong() {
    return stopLong;
  }

  /**
   * Stop key.
   *
   * @return stop key, or null if this range {@link #hasLongKeys()}
   */
  public T getStop() {
    return stop;
  }

  /**
   * Key range type.
   *
   * @return type (never null)
   */
  public KeyRangeType getType() {
    return type;
  }

  /**
   * How many entries of this range are compared with its stop key, in a read-only transaction,
   * before the rest is ended by key address, as set by {@link RangeBuilder#addressThreshold(int)}.
   *
   * @return the range's threshold, or -1 if it uses the default from {@link
   *     Env#RANGE_ADDRESS_THRESHOLD_PROP}
   */
  int getAddressThreshold() {
    return addressThreshold;
  }

  /**
   * Start building a key range by choosing its bounds and direction, as an alternative to the
   * static factories. For example {@code KeyRange.builder().startInclusive(a).stopExclusive(b)
   * .build()} is the same as {@link #closedOpen(Object, Object) closedOpen(a, b)}, and adding
   * {@code .reverse()} gives {@link #closedOpenBackward(Object, Object) closedOpenBackward(a, b)}.
   *
   * <p>The start key is where iteration begins and the stop key is where it ends, so in a reversed
   * range the start key is the higher one, as with the backward factories. A bound that is not set
   * is unbounded. The result is an ordinary range whose {@link #getType()} is the matching {@link
   * KeyRangeType}.
   *
   * <p>The range's buffer type is taken from the first key set. If that key's declared type is a
   * subtype of the {@link Dbi}'s buffer type, such as an {@code UnsafeBuffer} for a {@code
   * Dbi<DirectBuffer>}, name the buffer type: {@code
   * KeyRange.builder().<DirectBuffer>startInclusive(key)}.
   *
   * <p>Passing a {@code long} bound instead gives a {@link LongRangeBuilder}, whose own bounds are
   * all {@code long}, so a range cannot mix a long bound with a buffer one.
   *
   * @return a new builder (never null)
   */
  public static Builder builder() {
    return new Builder();
  }

  /**
   * Builder for a {@link KeyRange} before any key is set, from {@link KeyRange#builder()}. Setting
   * a start or stop key returns a {@link RangeBuilder}, setting a prefix returns a {@link
   * PrefixBuilder}, and building without either gives {@link KeyRange#all()} or {@link
   * KeyRange#allBackward()}.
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
     * @param <T> buffer type
     * @param start start key (not null)
     * @return a builder for the range
     */
    public <T> RangeBuilder<T> startInclusive(final T start) {
      return start(start, true);
    }

    /**
     * Begin iteration just past the start key, excluding it.
     *
     * @param <T> buffer type
     * @param start start key (not null)
     * @return a builder for the range
     */
    public <T> RangeBuilder<T> startExclusive(final T start) {
      return start(start, false);
    }

    /**
     * Begin iteration at the start key.
     *
     * @param <T> buffer type
     * @param start start key (not null)
     * @param inclusive whether the start key itself is in the range
     * @return a builder for the range
     */
    public <T> RangeBuilder<T> start(final T start, final boolean inclusive) {
      return new RangeBuilder<T>(forward).start(start, inclusive);
    }

    /**
     * End iteration at the stop key, including it.
     *
     * @param <T> buffer type
     * @param stop stop key (not null)
     * @return a builder for the range
     */
    public <T> RangeBuilder<T> stopInclusive(final T stop) {
      return stop(stop, true);
    }

    /**
     * End iteration just before the stop key, excluding it.
     *
     * @param <T> buffer type
     * @param stop stop key (not null)
     * @return a builder for the range
     */
    public <T> RangeBuilder<T> stopExclusive(final T stop) {
      return stop(stop, false);
    }

    /**
     * End iteration at the stop key.
     *
     * @param <T> buffer type
     * @param stop stop key (not null)
     * @param inclusive whether the stop key itself is in the range
     * @return a builder for the range
     */
    public <T> RangeBuilder<T> stop(final T stop, final boolean inclusive) {
      return new RangeBuilder<T>(forward).stop(stop, inclusive);
    }

    /**
     * Begin iteration at the long start key, including it.
     *
     * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
     *
     * @param start start key
     * @return a builder for the long range
     */
    public LongRangeBuilder startInclusive(final long start) {
      return start(start, true);
    }

    /**
     * Begin iteration just past the long start key, excluding it.
     *
     * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
     *
     * @param start start key
     * @return a builder for the long range
     */
    public LongRangeBuilder startExclusive(final long start) {
      return start(start, false);
    }

    /**
     * Begin iteration at the long start key.
     *
     * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
     *
     * @param start start key
     * @param inclusive whether the start key itself is in the range
     * @return a builder for the long range
     */
    public LongRangeBuilder start(final long start, final boolean inclusive) {
      return new LongRangeBuilder(forward).start(start, inclusive);
    }

    /**
     * End iteration at the long stop key, including it.
     *
     * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
     *
     * @param stop stop key
     * @return a builder for the long range
     */
    public LongRangeBuilder stopInclusive(final long stop) {
      return stop(stop, true);
    }

    /**
     * End iteration just before the long stop key, excluding it.
     *
     * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
     *
     * @param stop stop key
     * @return a builder for the long range
     */
    public LongRangeBuilder stopExclusive(final long stop) {
      return stop(stop, false);
    }

    /**
     * End iteration at the long stop key.
     *
     * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
     *
     * @param stop stop key
     * @param inclusive whether the stop key itself is in the range
     * @return a builder for the long range
     */
    public LongRangeBuilder stop(final long stop, final boolean inclusive) {
      return new LongRangeBuilder(forward).stop(stop, inclusive);
    }

    /**
     * Iterate over every key that starts with the prefix's bytes, as {@link
     * KeyRange#prefix(Object)} does, or {@link KeyRange#prefixBackward(Object)} if reversed. A
     * prefix range has no separate start or stop key.
     *
     * @param <T> buffer type
     * @param prefix key prefix (not null)
     * @return a builder for the prefix range
     */
    public <T> PrefixBuilder<T> prefix(final T prefix) {
      return new PrefixBuilder<>(requireNonNull(prefix, "prefix"), forward);
    }

    /**
     * Build a range over every key.
     *
     * @param <T> buffer type
     * @return {@link KeyRange#all()}, or {@link KeyRange#allBackward()} if reversed
     */
    public <T> KeyRange<T> build() {
      return forward ? all() : allBackward();
    }
  }

  /**
   * Builder for a prefix {@link KeyRange}, from {@link Builder#prefix(Object)}.
   *
   * @param <T> buffer type
   */
  public static final class PrefixBuilder<T> {

    private final T prefix;
    private boolean forward;

    private PrefixBuilder(final T prefix, final boolean forward) {
      this.prefix = prefix;
      this.forward = forward;
    }

    /**
     * Iterate backwards, in reverse key order.
     *
     * @return this builder
     */
    public PrefixBuilder<T> reverse() {
      return reverse(true);
    }

    /**
     * Choose the direction of iteration.
     *
     * @param reverse true to iterate backwards, false to iterate forwards
     * @return this builder
     */
    public PrefixBuilder<T> reverse(final boolean reverse) {
      forward = !reverse;
      return this;
    }

    /**
     * Build the range.
     *
     * @return {@link KeyRange#prefix(Object)} or {@link KeyRange#prefixBackward(Object)} (never
     *     null)
     */
    public KeyRange<T> build() {
      return forward ? KeyRange.prefix(prefix) : KeyRange.prefixBackward(prefix);
    }
  }

  /**
   * Builder for a {@link KeyRange} with a start key, a stop key or both, from {@link
   * KeyRange#builder()}.
   *
   * @param <T> buffer type
   */
  public static final class RangeBuilder<T> {

    private boolean forward;
    private T start;
    private boolean startInclusive;
    private T stop;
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
    public RangeBuilder<T> reverse() {
      return reverse(true);
    }

    /**
     * Choose the direction of iteration.
     *
     * @param reverse true to iterate backwards, false to iterate forwards
     * @return this builder
     */
    public RangeBuilder<T> reverse(final boolean reverse) {
      forward = !reverse;
      return this;
    }

    /**
     * Begin iteration at the start key, including it.
     *
     * @param start start key (not null)
     * @return this builder
     */
    public RangeBuilder<T> startInclusive(final T start) {
      return start(start, true);
    }

    /**
     * Begin iteration just past the start key, excluding it.
     *
     * @param start start key (not null)
     * @return this builder
     */
    public RangeBuilder<T> startExclusive(final T start) {
      return start(start, false);
    }

    /**
     * Begin iteration at the start key.
     *
     * @param start start key (not null)
     * @param inclusive whether the start key itself is in the range
     * @return this builder
     */
    public RangeBuilder<T> start(final T start, final boolean inclusive) {
      this.start = requireNonNull(start, "start");
      this.startInclusive = inclusive;
      return this;
    }

    /**
     * End iteration at the stop key, including it.
     *
     * @param stop stop key (not null)
     * @return this builder
     */
    public RangeBuilder<T> stopInclusive(final T stop) {
      return stop(stop, true);
    }

    /**
     * End iteration just before the stop key, excluding it.
     *
     * @param stop stop key (not null)
     * @return this builder
     */
    public RangeBuilder<T> stopExclusive(final T stop) {
      return stop(stop, false);
    }

    /**
     * End iteration at the stop key.
     *
     * @param stop stop key (not null)
     * @param inclusive whether the stop key itself is in the range
     * @return this builder
     */
    public RangeBuilder<T> stop(final T stop, final boolean inclusive) {
      this.stop = requireNonNull(stop, "stop");
      this.stopInclusive = inclusive;
      return this;
    }

    /**
     * Set how many entries are compared with the stop key, in a read-only transaction, before the
     * rest of the range is ended by key address instead, overriding the default from {@link
     * Env#RANGE_ADDRESS_THRESHOLD_PROP}.
     *
     * <ul>
     *   <li>0: off for this range; every entry is compared with the stop key.
     *   <li>N &gt; 0: compare the first N entries, then end the range by address. A caller that
     *       knows a range is long can set 1, so only the first entry is compared.
     * </ul>
     *
     * <p>It applies only to ranges with a stop key, and is ignored for ranges built without one. It
     * cannot turn ending by address on where it is off for every range: when the property is 0, or
     * the native library is neither LMDB 0.9.x nor 1.x.
     *
     * @param entries entries to compare first, or 0 for off (0 or more)
     * @return this builder
     * @throws IllegalArgumentException if entries is negative
     */
    public RangeBuilder<T> addressThreshold(final int entries) {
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
    public KeyRange<T> build() {
      return new KeyRange<>(
          rangeType(forward, start != null, stop != null, startInclusive, stopInclusive),
          start,
          stop,
          addressThreshold);
    }
  }

  /**
   * Builder for a {@link KeyRange} over primitive {@code long} keys, from the {@code long}
   * overloads of {@link Builder#startInclusive(long)} and friends. Such a range may only be used
   * with a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
   */
  public static final class LongRangeBuilder {

    private boolean forward;
    private long start;
    private boolean hasStart;
    private boolean startInclusive;
    private long stop;
    private boolean hasStop;
    private boolean stopInclusive;
    private int addressThreshold = -1;

    private LongRangeBuilder(final boolean forward) {
      this.forward = forward;
    }

    /**
     * Iterate backwards, from the start key down to the stop key.
     *
     * @return this builder
     */
    public LongRangeBuilder reverse() {
      return reverse(true);
    }

    /**
     * Choose the direction of iteration.
     *
     * @param reverse true to iterate backwards, false to iterate forwards
     * @return this builder
     */
    public LongRangeBuilder reverse(final boolean reverse) {
      forward = !reverse;
      return this;
    }

    /**
     * Begin iteration at the start key, including it.
     *
     * @param start start key
     * @return this builder
     */
    public LongRangeBuilder startInclusive(final long start) {
      return start(start, true);
    }

    /**
     * Begin iteration just past the start key, excluding it.
     *
     * @param start start key
     * @return this builder
     */
    public LongRangeBuilder startExclusive(final long start) {
      return start(start, false);
    }

    /**
     * Begin iteration at the start key.
     *
     * @param start start key
     * @param inclusive whether the start key itself is in the range
     * @return this builder
     */
    public LongRangeBuilder start(final long start, final boolean inclusive) {
      this.start = start;
      this.hasStart = true;
      this.startInclusive = inclusive;
      return this;
    }

    /**
     * End iteration at the stop key, including it.
     *
     * @param stop stop key
     * @return this builder
     */
    public LongRangeBuilder stopInclusive(final long stop) {
      return stop(stop, true);
    }

    /**
     * End iteration just before the stop key, excluding it.
     *
     * @param stop stop key
     * @return this builder
     */
    public LongRangeBuilder stopExclusive(final long stop) {
      return stop(stop, false);
    }

    /**
     * End iteration at the stop key.
     *
     * @param stop stop key
     * @param inclusive whether the stop key itself is in the range
     * @return this builder
     */
    public LongRangeBuilder stop(final long stop, final boolean inclusive) {
      this.stop = stop;
      this.hasStop = true;
      this.stopInclusive = inclusive;
      return this;
    }

    /**
     * Set how many entries are compared with the stop key, in a read-only transaction, before the
     * rest of the range is ended by key address instead, as {@link
     * RangeBuilder#addressThreshold(int)} does.
     *
     * @param entries entries to compare first, or 0 for off (0 or more)
     * @return this builder
     * @throws IllegalArgumentException if entries is negative
     */
    public LongRangeBuilder addressThreshold(final int entries) {
      if (entries < 0) {
        throw new IllegalArgumentException("Address threshold must not be negative: " + entries);
      }
      this.addressThreshold = entries;
      return this;
    }

    /**
     * Build the range.
     *
     * @param <T> buffer type of the database the range will be used with
     * @return a long key range with the matching {@link KeyRangeType} (never null)
     */
    public <T> KeyRange<T> build() {
      return new KeyRange<>(
          rangeType(forward, hasStart, hasStop, startInclusive, stopInclusive),
          start,
          stop,
          addressThreshold);
    }
  }

  private static KeyRangeType rangeType(
      final boolean forward,
      final boolean hasStart,
      final boolean hasStop,
      final boolean startInclusive,
      final boolean stopInclusive) {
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
