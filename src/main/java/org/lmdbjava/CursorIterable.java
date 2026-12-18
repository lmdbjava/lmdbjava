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

import static org.lmdbjava.GetOp.MDB_SET_RANGE;
import static org.lmdbjava.Library.LIB;
import static org.lmdbjava.SeekOp.MDB_NEXT_NODUP;
import static org.lmdbjava.SeekOp.MDB_PREV_NODUP;

import java.util.Comparator;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import jnr.ffi.Pointer;

/**
 * {@link Iterable} that creates a single {@link Iterator} that will iterate over a {@link Cursor}
 * as specified by a {@link KeyRange}.
 *
 * <p>An instance will create and close its own cursor.
 *
 * @param <T> buffer type
 */
public final class CursorIterable<T> implements Iterable<CursorIterable.KeyVal<T>>, AutoCloseable {

  private final RangeComparator rangeComparator;
  private final Cursor<T> cursor;
  private final KeyVal<T> entry;
  private boolean iteratorReturned;
  private final KeyRange<T> range;
  private final BufferProxy<T> proxy;

  /**
   * Entries compared with the stop key before the rest of a range is ended by key address, or 0 to
   * always compare. See {@link Env#RANGE_THRESHOLD_PROP}.
   */
  static final int ADDRESS_THRESHOLD;

  /**
   * As {@link #ADDRESS_THRESHOLD}, for entries of a prefix range tested for the prefix. See {@link
   * Env#PREFIX_THRESHOLD_PROP}.
   */
  static final int PREFIX_THRESHOLD;

  /** Why either threshold property was rejected, or null if both were valid. */
  private static final IllegalArgumentException THRESHOLD_ERROR;

  static {
    int range = 0;
    int prefix = 0;
    IllegalArgumentException error = null;
    try {
      range = threshold(Env.RANGE_THRESHOLD_PROP, 32);
      prefix = threshold(Env.PREFIX_THRESHOLD_PROP, 128);
    } catch (final IllegalArgumentException e) {
      error = e;
    }
    ADDRESS_THRESHOLD = range;
    PREFIX_THRESHOLD = prefix;
    THRESHOLD_ERROR = error;
  }

  /**
   * In a read-only transaction LMDB returns keys at fixed addresses, so the end of a long range is
   * found once, by positioning this second cursor on the first entry the range's stop test rejects,
   * and each entry is then recognised by its key's address. The cursor must stay open and
   * positioned there until this iterable is closed: with LMDB 1.x encryption or MDB_REMAP_CHUNKS,
   * pages come from a reference-counted cache, and a page keeps its address only while a cursor
   * holds it. Null until the range's threshold (its own, or {@link #ADDRESS_THRESHOLD} or {@link
   * #PREFIX_THRESHOLD}) is reached, and for good if the search for that entry fails or the iterable
   * is closed.
   */
  private Cursor<T> stopCursor;

  private final Txn<T> txn;
  private final Dbi<T> dbi;
  private final Comparator<T> comparator;

  CursorIterable(
      final Txn<T> txn,
      final Dbi<T> dbi,
      final KeyRange<T> range,
      final Comparator<T> comparator,
      final BufferProxy<T> proxy) {
    if (THRESHOLD_ERROR != null) {
      throw new IllegalArgumentException(THRESHOLD_ERROR.getMessage(), THRESHOLD_ERROR);
    }
    this.cursor = dbi.openCursor(txn);
    this.range = range;
    this.proxy = proxy;
    this.txn = txn;
    this.dbi = dbi;
    this.comparator = comparator;
    this.entry = new KeyVal<>();

    try {
      this.rangeComparator = rangeComparator(cursor);
    } catch (final RuntimeException | Error e) {
      cursor.close();
      throw e;
    }
  }

  private RangeComparator rangeComparator(final Cursor<T> c) {
    if (comparator != null) {
      // User supplied Java-side comparator so use that
      return new JavaRangeComparator<>(range, comparator, c);
    }
    // No Java-side comparator, so call down to LMDB to do the comparison
    return new LmdbRangeComparator<>(txn, dbi, c, range, proxy);
  }

  /**
   * Reads a threshold property. Ending a range by key address relies on a read-only transaction
   * keeping its keys at fixed addresses, which LMDB 0.9.x and 1.x do, so it is off with any other
   * native library version until that has been verified.
   */
  private static int threshold(final String property, final int unset) {
    final int threshold = parseThreshold(property, System.getProperty(property), unset);
    final Meta.Version v = Meta.version();
    return v.major == 0 && v.minor == 9 || v.major == 1 ? threshold : 0;
  }

  static int parseThreshold(final String property, final String value, final int unset) {
    if (value == null) {
      return unset;
    }
    final int threshold;
    try {
      threshold = Integer.parseInt(value.trim());
    } catch (final NumberFormatException e) {
      throw new IllegalArgumentException(property + " must be a whole number: " + value, e);
    }
    if (threshold < 0) {
      throw new IllegalArgumentException(property + " must not be negative: " + value);
    }
    return threshold;
  }

  @Override
  public void close() {
    RuntimeException failure = null;
    final Cursor<T> stop = stopCursor;
    stopCursor = null;
    if (stop != null) {
      try {
        stop.close();
      } catch (final RuntimeException e) {
        failure = e;
      }
    }
    try {
      closeCursorAndComparator();
    } catch (final RuntimeException e) {
      if (failure == null) {
        failure = e;
      } else {
        failure.addSuppressed(e);
      }
    }
    if (failure != null) {
      throw failure;
    }
  }

  private void closeCursorAndComparator() {
    cursor.close();
    try {
      rangeComparator.close();
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Obtain an iterator.
   *
   * <p>As iteration of the returned iterator will cause movement of the underlying LMDB cursor, an
   * {@link IllegalStateException} is thrown if an attempt is made to obtain the iterator more than
   * once. For advanced cursor control (such as being able to iterate over the same data multiple
   * times etc) please instead refer to {@link Dbi#openCursor(org.lmdbjava.Txn)}.
   *
   * @return an iterator
   */
  @Override
  public Iterator<KeyVal<T>> iterator() {
    if (iteratorReturned) {
      throw new IllegalStateException("Iterator can only be returned once");
    }
    iteratorReturned = true;

    return new RangeIterator();
  }

  private final class RangeIterator implements Iterator<KeyVal<T>> {
    private final KeyRangeType type = range.type();
    private final boolean forward = type.isDirectionForward();
    private final boolean prefixRange = type.isPrefix();
    // Comparisons left before the stop is found by address, or 0 if it never is
    private int comparisonsLeft = initialComparisons();
    // Key address of the first entry the stop test rejects, or 0 if there is none; set with
    // stopCursor
    private long stopAddress;
    private boolean positioned;
    private boolean pending;
    private boolean exhausted;
    private boolean removable;

    @Override
    public boolean hasNext() {
      if (!pending && !exhausted) {
        removable = false;
        final boolean found = positioned ? step() : position();
        positioned = true;
        pending = found && withinStop();
        exhausted = !pending;
      }
      return pending;
    }

    @Override
    public KeyVal<T> next() {
      // Test pending here, not through hasNext(): in a hasNext()/next() loop this branch is never
      // taken, so C2 leaves the cursor step out of next() and next() stays small enough to inline.
      if (!pending && !hasNext()) {
        throw new NoSuchElementException();
      }
      pending = false;
      removable = true;
      entry.setK(cursor.key());
      entry.setV(cursor.val());
      return entry;
    }

    /**
     * Deletes the entry last returned by {@link #next()}.
     *
     * @throws IllegalStateException if {@link #next()} has not been called since the last remove,
     *     or {@link #hasNext()} has since moved the cursor past that entry
     */
    @Override
    public void remove() {
      if (!removable) {
        throw new IllegalStateException("remove() must follow next() without hasNext()");
      }
      removable = false;
      cursor.delete(PutFlagSet.empty());
    }

    private boolean step() {
      return forward ? cursor.next() : cursor.prev();
    }

    private boolean position() {
      if (!type.isStartKeyRequired()) {
        return forward ? cursor.first() : cursor.last();
      }
      if (prefixRange) {
        return positionPrefix();
      }
      return forward ? positionForward() : positionBackward();
    }

    /**
     * Moves to the first key with the prefix in iteration order, or to a key without it if there is
     * none, which {@link #withinStop()} then rejects.
     */
    private boolean positionPrefix() {
      final T prefix = range.start();
      if (proxy.isEmpty(prefix)) {
        return forward ? cursor.first() : cursor.last();
      }
      if (forward) {
        // The prefix itself sorts before every key that starts with it.
        return cursor.get(prefix, MDB_SET_RANGE);
      }
      // Seek to the first key after every key with the prefix, then step back onto the last one.
      // The successor may be a per-thread scratch buffer, so it is used straight away.
      final T successor = proxy.prefixSuccessor(prefix);
      if (successor != null && cursor.get(successor, MDB_SET_RANGE)) {
        return cursor.prev();
      }
      return cursor.last();
    }

    private boolean positionForward() {
      boolean found = cursor.get(range.start(), MDB_SET_RANGE);
      if (!type.isStartKeyInclusive()) {
        // A Java comparator may treat several LMDB keys as equal to the start key, so skip
        // whole keys until one compares after it
        while (found && rangeComparator.compareToStartKey() == 0) {
          found = cursor.seek(MDB_NEXT_NODUP);
        }
      }
      return found;
    }

    private boolean positionBackward() {
      boolean found = cursor.get(range.start(), MDB_SET_RANGE);
      if (!found) {
        found = cursor.last();
      } else if (type.isStartKeyInclusive()) {
        // Move to the last duplicate of the last key equal to the start key, see issue 267
        if (rangeComparator.compareToStartKey() == 0) {
          while (found && rangeComparator.compareToStartKey() == 0) {
            found = cursor.seek(MDB_NEXT_NODUP);
          }
          found = found ? cursor.prev() : cursor.last();
        }
      }
      final int excluded = type.isStartKeyInclusive() ? 1 : 0;
      while (found && rangeComparator.compareToStartKey() >= excluded) {
        found = cursor.seek(MDB_PREV_NODUP);
      }
      return found;
    }

    /**
     * Find the key address of the first entry, in iteration order, that the range's stop test
     * rejects, or 0 if there is none, and keep the second cursor that found it positioned there as
     * {@link #stopCursor}. If the search fails its cursor is closed and {@link #stopCursor} stays
     * null, so the rest of the range is compared with the stop key as before.
     */
    private long findStopAddress() {
      final Cursor<T> c = dbi.openCursor(txn);
      final long address;
      try {
        final boolean found = prefixRange ? seekPrefixStop(c) : seekStop(c);
        address = found ? c.keyVal().keyAddress() : 0;
      } catch (final RuntimeException | Error e) {
        c.close();
        throw e;
      } catch (final Exception e) {
        c.close();
        throw new IllegalStateException(e);
      }
      stopCursor = c;
      return address;
    }

    /**
     * Moves {@code c} to the first entry, in iteration order, that the stop key rejects.
     *
     * @return false if there is none
     */
    private boolean seekStop(final Cursor<T> c) throws Exception {
      try (RangeComparator cmp = rangeComparator(c)) {
        // Start at the first key >= stop, or the last key going backward if there is none, then
        // step over every key that the stop test still accepts. This is the same test as
        // withinStopByComparison(), so keys the comparator finds equal to the stop key are handled
        // as they would be by comparison. Duplicates share a key address, so keys are stepped, not
        // values.
        boolean found = c.get(range.stop(), MDB_SET_RANGE);
        if (!forward && !found) {
          found = c.last();
        }
        while (found && stopAccepts(cmp.compareToStopKey())) {
          found = c.seek(forward ? MDB_NEXT_NODUP : MDB_PREV_NODUP);
        }
        if (type.isStopKeyInclusive()) {
          return found;
        }
        // Keys the comparator finds equal to an exclusive stop key may lie on the other side of
        // where the search began, so step back over every one the stop test also rejects
        boolean back = found ? c.seek(forward ? MDB_PREV_NODUP : MDB_NEXT_NODUP) : lastInOrder(c);
        while (back && !stopAccepts(cmp.compareToStopKey())) {
          back = c.seek(forward ? MDB_PREV_NODUP : MDB_NEXT_NODUP);
        }
        if (back) {
          return c.seek(forward ? MDB_NEXT_NODUP : MDB_PREV_NODUP);
        }
        return forward ? c.first() : c.last();
      }
    }

    /** Moves {@code c} to the last entry in iteration order. */
    private boolean lastInOrder(final Cursor<T> c) {
      return forward ? c.last() : c.first();
    }

    /**
     * Moves {@code c} to the first entry, in iteration order, whose key does not start with the
     * prefix.
     *
     * @return false if there is none
     */
    private boolean seekPrefixStop(final Cursor<T> c) {
      final T prefix = range.start();
      boolean found;
      if (forward) {
        // Every key with the prefix sorts before its successor. With no successor (every byte is
        // 0xFF), no key after the prefix's keys can lack it.
        final T successor = proxy.prefixSuccessor(prefix);
        found = successor != null && c.get(successor, MDB_SET_RANGE);
      } else {
        // The prefix sorts at or before every key that starts with it, so the key before the first
        // key at or after the prefix is the last one before them all.
        found = c.get(prefix, MDB_SET_RANGE) ? c.prev() : c.last();
      }
      // In LMDB's default key order, which prefix ranges require, the cursor is now past the
      // prefix's keys. Step over any that still have it, with the test withinStopByComparison()
      // uses, so the range ends exactly where testing every key would end it. In another order,
      // set by a callback comparator that Dbi#iterate cannot detect, neither holds. Duplicates
      // share a key address, so keys are stepped.
      while (found && proxy.containsPrefix(c.key(), prefix)) {
        found = c.seek(forward ? MDB_NEXT_NODUP : MDB_PREV_NODUP);
      }
      return found;
    }

    /**
     * The range's own threshold, or the property's, or 0 if the stop is never found by address:
     * when the property is 0, the transaction can write or the range has no end.
     */
    private int initialComparisons() {
      final int property = prefixRange ? PREFIX_THRESHOLD : ADDRESS_THRESHOLD;
      if (property == 0 || !txn.isReadOnly() || !hasEnd()) {
        return 0;
      }
      final int own = range.getAddressThreshold();
      return own < 0 ? property : own;
    }

    /** Whether the range ends before the database does: it has a nonempty stop key or prefix. */
    private boolean hasEnd() {
      if (type.isStopKeyRequired()) {
        // LMDB cannot seek an empty key, and no key is empty
        return !proxy.isEmpty(range.stop());
      }
      return prefixRange && !proxy.isEmpty(range.start());
    }

    /** Whether a key that compares to the stop key as {@code c} is within the range. */
    private boolean stopAccepts(final int c) {
      if (forward) {
        return type.isStopKeyInclusive() ? c <= 0 : c < 0;
      }
      return type.isStopKeyInclusive() ? c >= 0 : c > 0;
    }

    /** Short ranges are compared throughout; long ones switch to comparing addresses. */
    private boolean withinStop() {
      if (stopCursor != null) {
        // Map addresses are never 0, so with no entry past the stop key every entry is within it
        return cursor.keyVal().keyAddress() != stopAddress;
      }
      final boolean within = withinStopByComparison();
      if (comparisonsLeft > 0 && within) {
        countComparison();
      }
      return within;
    }

    /** Kept out of {@link #withinStop()} so that stays small enough to inline. */
    private void countComparison() {
      if (--comparisonsLeft == 0) {
        // The current entry is within the range. Mark it pending first, so that if the search
        // fails and the caller carries on, the entry is still returned rather than stepped past.
        pending = true;
        stopAddress = findStopAddress();
      }
    }

    private boolean withinStopByComparison() {
      if (!type.isStopKeyRequired()) {
        // Prefix ranges have no stop key: they end at the first key without the prefix.
        return !prefixRange || proxy.containsPrefix(cursor.key(), range.start());
      }
      final int c = rangeComparator.compareToStopKey();
      if (forward) {
        return type.isStopKeyInclusive() ? c <= 0 : c < 0;
      }
      return type.isStopKeyInclusive() ? c >= 0 : c > 0;
    }
  }

  public static final class KeyVal<T> {

    private T k;
    private T v;

    /** Explicitly-defined default constructor to avoid warnings. */
    public KeyVal() {}

    /**
     * The key.
     *
     * @return key
     */
    public T key() {
      return k;
    }

    /**
     * The value.
     *
     * @return value
     */
    public T val() {
      return v;
    }

    void setK(final T key) {
      this.k = key;
    }

    void setV(final T val) {
      this.v = val;
    }
  }

  private static final class JavaRangeComparator<T> implements RangeComparator {

    private final Comparator<T> comparator;
    private final Cursor<T> cursor;
    private final T start;
    private final T stop;

    JavaRangeComparator(
        final KeyRange<T> range, final Comparator<T> comparator, final Cursor<T> cursor) {
      this.comparator = comparator;
      this.cursor = cursor;
      this.start = range.start();
      this.stop = range.stop();
    }

    @Override
    public int compareToStartKey() {
      return comparator.compare(cursor.key(), start);
    }

    @Override
    public int compareToStopKey() {
      return comparator.compare(cursor.key(), stop);
    }

    @Override
    public void close() throws Exception {
      // Nothing to close
    }
  }

  /**
   * Calls down to mdb_cmp to make use of the comparator that LMDB uses for insertion order. Has a
   * very slight overhead as compared to {@link JavaRangeComparator}.
   */
  private static class LmdbRangeComparator<T> implements RangeComparator {

    private final long txnPointer;
    private final int dbiHandle;
    private final Pointer cursorKeyPointer;
    private final Key<T> startKey;
    private final Key<T> stopKey;
    private final Pointer startKeyPointer;
    private final Pointer stopKeyPointer;

    public LmdbRangeComparator(
        final Txn<T> txn,
        final Dbi<T> dbi,
        final Cursor<T> cursor,
        final KeyRange<T> range,
        final BufferProxy<T> proxy) {
      txnPointer = Objects.requireNonNull(txn).pointer();
      dbiHandle = Objects.requireNonNull(dbi).handle();
      cursorKeyPointer = Objects.requireNonNull(cursor).keyVal().pointerKey();
      // Allocate buffers for use with the start/stop keys if required.
      // Saves us copying bytes on each comparison
      Objects.requireNonNull(range);
      // A prefix range's start key is the prefix, which is matched in Java, not with mdb_cmp.
      startKey = range.type().isPrefix() ? null : createKey(range.start(), proxy);
      stopKey = createKey(range.stop(), proxy);
      startKeyPointer = startKey != null ? startKey.pointer() : null;
      stopKeyPointer = stopKey != null ? stopKey.pointer() : null;
    }

    @Override
    public int compareToStartKey() {
      return LIB.mdb_cmp(txnPointer, dbiHandle, cursorKeyPointer, startKeyPointer);
    }

    @Override
    public int compareToStopKey() {
      return LIB.mdb_cmp(txnPointer, dbiHandle, cursorKeyPointer, stopKeyPointer);
    }

    @Override
    public void close() {
      if (startKey != null) {
        startKey.close();
      }
      if (stopKey != null) {
        stopKey.close();
      }
    }

    private Key<T> createKey(final T keyBuffer, final BufferProxy<T> proxy) {
      if (keyBuffer != null) {
        final Key<T> key = proxy.key();
        key.keyIn(keyBuffer);
        return key;
      } else {
        return null;
      }
    }
  }
}
