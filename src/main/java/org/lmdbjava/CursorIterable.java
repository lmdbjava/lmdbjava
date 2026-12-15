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
   * always compare. See {@link Env#RANGE_ADDRESS_THRESHOLD_PROP}.
   */
  static final int ADDRESS_THRESHOLD;

  /** Why {@link Env#RANGE_ADDRESS_THRESHOLD_PROP} was rejected, or null if it was valid. */
  private static final IllegalArgumentException ADDRESS_THRESHOLD_ERROR;

  static {
    int threshold = 0;
    IllegalArgumentException error = null;
    try {
      threshold = addressThreshold();
    } catch (final IllegalArgumentException e) {
      error = e;
    }
    ADDRESS_THRESHOLD = threshold;
    ADDRESS_THRESHOLD_ERROR = error;
  }

  /**
   * In a read-only transaction LMDB returns keys at fixed addresses, so the end of a long range is
   * found once, by positioning this second cursor on the first entry the range's stop test rejects,
   * and each entry is then recognised by its key's address. The cursor must stay open and
   * positioned there until this iterable is closed: with LMDB 1.x encryption or MDB_REMAP_CHUNKS,
   * pages come from a reference-counted cache, and a page keeps its address only while a cursor
   * holds it. Null until the range's threshold (its own, or {@link #ADDRESS_THRESHOLD}) is reached,
   * and for good if the search for that entry fails or the iterable is closed.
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
    if (ADDRESS_THRESHOLD_ERROR != null) {
      throw new IllegalArgumentException(
          ADDRESS_THRESHOLD_ERROR.getMessage(), ADDRESS_THRESHOLD_ERROR);
    }
    this.cursor = dbi.openCursor(txn);
    this.range = range;
    this.proxy = proxy;
    this.txn = txn;
    this.dbi = dbi;
    this.comparator = comparator;
    this.entry = new KeyVal<>(cursor);

    try {
      this.rangeComparator = rangeComparator(cursor);
    } catch (final RuntimeException | Error e) {
      cursor.close();
      throw e;
    }
  }

  /** Off-heap memory holding {@code value} as a {@link DbiFlags#MDB_INTEGERKEY} key. */
  private static <T> Key<T> longKey(final long value, final BufferProxy<T> proxy) {
    final Key<T> key = proxy.key();
    key.keyIn(value);
    return key;
  }

  private RangeComparator rangeComparator(final Cursor<T> c) {
    if (comparator != null) {
      if (range.hasLongKeys() && dbi.hasDefaultComparator()) {
        // The default MDB_INTEGERKEY comparator is unsigned long order, so compare the keys as
        // longs and skip materialising a buffer from the MDB_val on every comparison
        return new LongRangeComparator(range, c);
      }
      // User supplied Java-side comparator so use that
      return new JavaRangeComparator<>(range, comparator, c, proxy);
    }
    // No Java-side comparator, so call down to LMDB to do the comparison
    return new LmdbRangeComparator<>(txn, dbi, c, range, proxy);
  }

  /**
   * Reads {@link Env#RANGE_ADDRESS_THRESHOLD_PROP}. Ending a range by key address relies on a
   * read-only transaction keeping its keys at fixed addresses, which LMDB 0.9.x and 1.x do, so it
   * is off with any other native library version until that has been verified.
   */
  private static int addressThreshold() {
    final int threshold =
        parseAddressThreshold(System.getProperty(Env.RANGE_ADDRESS_THRESHOLD_PROP));
    final Meta.Version v = Meta.version();
    return v.major == 0 && v.minor == 9 || v.major == 1 ? threshold : 0;
  }

  static int parseAddressThreshold(final String value) {
    if (value == null) {
      return 32;
    }
    final int threshold;
    try {
      threshold = Integer.parseInt(value.trim());
    } catch (final NumberFormatException e) {
      throw new IllegalArgumentException(
          Env.RANGE_ADDRESS_THRESHOLD_PROP + " must be a whole number: " + value, e);
    }
    if (threshold < 0) {
      throw new IllegalArgumentException(
          Env.RANGE_ADDRESS_THRESHOLD_PROP + " must not be negative: " + value);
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
    private final KeyRangeType type = range.getType();
    private final boolean forward = type.isDirectionForward();
    private final boolean prefixRange = type.isPrefix();
    private final boolean longKeys = range.hasLongKeys();
    // Comparisons left before the stop is found by address; 0 if it never is, because the property
    // or the range's own threshold is 0, the transaction can write or the range has no stop key
    private int comparisonsLeft =
        ADDRESS_THRESHOLD > 0 && txn.isReadOnly() && type.isStopKeyRequired()
            ? range.getAddressThreshold() < 0 ? ADDRESS_THRESHOLD : range.getAddressThreshold()
            : 0;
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
      cursor.delete(PutFlags.EMPTY);
    }

    private boolean step() {
      return forward ? cursor.next() : cursor.prev();
    }

    private boolean position() {
      final boolean found = seekToFirst();
      if (found && longKeys) {
        // An MDB_INTEGERKEY database may hold 4 byte keys, which an 8 byte bound cannot be
        // meaningfully compared with, so fail loudly rather than return the wrong entries
        cursor.keyAsLong();
      }
      return found;
    }

    private boolean seekToFirst() {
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
      final T prefix = range.getStart();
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

    /** Seek to the first key at or after the range's start key, whichever form it holds. */
    private boolean seekToStart(final Cursor<T> c) {
      return longKeys
          ? c.get(range.getStartLong(), MDB_SET_RANGE)
          : c.get(range.getStart(), MDB_SET_RANGE);
    }

    /** Seek to the first key at or after the range's stop key, whichever form it holds. */
    private boolean seekToStop(final Cursor<T> c) {
      return longKeys
          ? c.get(range.getStopLong(), MDB_SET_RANGE)
          : c.get(range.getStop(), MDB_SET_RANGE);
    }

    private boolean positionForward() {
      boolean found = seekToStart(cursor);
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
      boolean found = seekToStart(cursor);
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
      try (RangeComparator cmp = rangeComparator(c)) {
        // Start at the first key >= stop, or the last key going backward if there is none, then
        // step over every key that the stop test still accepts. This is the same test as
        // withinStopByComparison(), so keys the comparator finds equal to the stop key are handled
        // as they would be by comparison. Duplicates share a key address, so keys are stepped, not
        // values.
        boolean found = seekToStop(c);
        if (!forward && !found) {
          found = c.last();
        }
        while (found && stopAccepts(cmp.compareToStopKey())) {
          found = c.seek(forward ? MDB_NEXT_NODUP : MDB_PREV_NODUP);
        }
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
        return !prefixRange || proxy.containsPrefix(cursor.key(), range.getStart());
      }
      final int c = rangeComparator.compareToStopKey();
      if (forward) {
        return type.isStopKeyInclusive() ? c <= 0 : c < 0;
      }
      return type.isStopKeyInclusive() ? c >= 0 : c > 0;
    }
  }

  /**
   * The key and value of the entry an iteration is currently on.
   *
   * <p>The same instance is returned for every entry, so its key and value change as the iteration
   * advances and must be consumed before calling {@link Iterator#next()} again.
   *
   * @param <T> buffer type
   */
  public static final class KeyVal<T> {

    private T k;
    private T v;
    // Null only when built with the deprecated public constructor, which has no cursor to read
    private final Cursor<T> cursor;

    /**
     * Create an empty holder.
     *
     * @deprecated A {@link KeyVal} is only meaningful while an iteration holds it, so one built
     *     here has no key or value and cannot serve {@link #keyAsLong()}. {@link Dbi#iterate(Txn,
     *     KeyRange)} supplies them instead.
     */
    @Deprecated
    public KeyVal() {
      this.cursor = null;
    }

    KeyVal(final Cursor<T> cursor) {
      this.cursor = cursor;
    }

    /**
     * The key.
     *
     * @return key
     */
    public T key() {
      return k;
    }

    /**
     * The key as a primitive long, for a {@link DbiFlags#MDB_INTEGERKEY} database, read without
     * going through a buffer. Only read when called, so an iteration that does not want long keys
     * pays nothing.
     *
     * <p>Like {@link #key()}, this reflects the entry the iteration is currently on.
     *
     * @return key as a long
     * @throws IllegalStateException if the database does not have {@link DbiFlags#MDB_INTEGERKEY},
     *     the key is not 8 bytes, or this holder was built with the deprecated {@link #KeyVal()}
     */
    public long keyAsLong() {
      if (cursor == null) {
        throw new IllegalStateException(
            "This KeyVal was not supplied by an iteration, so it has no key to read");
      }
      return cursor.keyAsLong();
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

  /**
   * Compares a {@link DbiFlags#MDB_INTEGERKEY} database's keys with a long range's bounds without
   * materialising a buffer, which is what the default comparator for such a database would do
   * anyway. Only correct where that default comparator is in use, as a user's own comparator may
   * order keys differently.
   */
  private static final class LongRangeComparator implements RangeComparator {

    private final org.lmdbjava.KeyVal<?> keyVal;
    private final long start;
    private final long stop;

    LongRangeComparator(final KeyRange<?> range, final Cursor<?> cursor) {
      this.keyVal = cursor.keyVal();
      this.start = range.getStartLong();
      this.stop = range.getStopLong();
    }

    @Override
    public int compareToStartKey() {
      return Long.compareUnsigned(keyVal.keyOutLong(), start);
    }

    @Override
    public int compareToStopKey() {
      return Long.compareUnsigned(keyVal.keyOutLong(), stop);
    }

    @Override
    public void close() {
      // Nothing to close
    }
  }

  private static final class JavaRangeComparator<T> implements RangeComparator {

    private final Comparator<T> comparator;
    private final Cursor<T> cursor;
    private final T start;
    private final T stop;
    // Non-null only for a long range, whose bounds are materialised once into buffers the Java
    // comparator can read, so its ordering is kept rather than replaced by unsigned long order
    private final Key<T> startKey;
    private final Key<T> stopKey;

    JavaRangeComparator(
        final KeyRange<T> range,
        final Comparator<T> comparator,
        final Cursor<T> cursor,
        final BufferProxy<T> proxy) {
      this.comparator = comparator;
      this.cursor = cursor;
      if (range.hasLongKeys()) {
        final KeyRangeType type = range.getType();
        startKey = type.isStartKeyRequired() ? longKey(range.getStartLong(), proxy) : null;
        stopKey = type.isStopKeyRequired() ? longKey(range.getStopLong(), proxy) : null;
        this.start = startKey == null ? null : startKey.buffer();
        this.stop = stopKey == null ? null : stopKey.buffer();
      } else {
        startKey = null;
        stopKey = null;
        this.start = range.getStart();
        this.stop = range.getStop();
      }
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
      if (startKey != null) {
        startKey.close();
      }
      if (stopKey != null) {
        stopKey.close();
      }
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
      final KeyRangeType type = range.getType();
      if (range.hasLongKeys()) {
        startKey = type.isStartKeyRequired() ? longKey(range.getStartLong(), proxy) : null;
        stopKey = type.isStopKeyRequired() ? longKey(range.getStopLong(), proxy) : null;
      } else {
        // A prefix range's start key is the prefix, which is matched in Java, not with mdb_cmp.
        startKey = type.isPrefix() ? null : createKey(range.getStart(), proxy);
        stopKey = createKey(range.getStop(), proxy);
      }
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
