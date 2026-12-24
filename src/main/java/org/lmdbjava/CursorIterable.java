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

import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.lang.ref.Reference.reachabilityFence;
import static org.lmdbjava.Dbi.KeyNotFoundException.MDB_NOTFOUND;
import static org.lmdbjava.Env.SHOULD_CHECK;
import static org.lmdbjava.Library.LIB;
import static org.lmdbjava.ResultCodeMapper.checkRc;
import static org.lmdbjava.SeekOp.MDB_NEXT_NODUP;
import static org.lmdbjava.SeekOp.MDB_PREV_NODUP;
import static org.lmdbjava.Segments.STRUCT_FIELD_OFFSET_DATA;
import static org.lmdbjava.Segments.STRUCT_FIELD_OFFSET_SIZE;

import java.lang.foreign.MemorySegment;
import java.util.Comparator;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;

/// [Iterable] that creates a single [Iterator] that will iterate over a [Cursor] as specified by a
/// [KeyRange].
///
/// An instance will create and close its own cursor.
public final class CursorIterable implements Iterable<CursorIterable.KeyVal>, AutoCloseable {

  private static final int FIRST = SeekOp.MDB_FIRST.code();
  private static final int LAST = SeekOp.MDB_LAST.code();
  private static final int NEXT = SeekOp.MDB_NEXT.code();
  private static final int PREV = SeekOp.MDB_PREV.code();
  private static final int NEXT_NODUP = MDB_NEXT_NODUP.code();
  private static final int PREV_NODUP = MDB_PREV_NODUP.code();
  private static final int SET_RANGE = GetOp.MDB_SET_RANGE.code();

  /// Entries compared with the stop key before the rest of a range is ended by key address, or 0 to
  /// always compare. See [SystemProperties#RANGE_THRESHOLD].
  static final int ADDRESS_THRESHOLD;

  /// As [#ADDRESS_THRESHOLD], for entries of a prefix range tested for the prefix. See
  /// [SystemProperties#PREFIX_THRESHOLD].
  static final int PREFIX_THRESHOLD;

  /// Why either threshold property was rejected, or null if both were valid.
  private static final IllegalArgumentException THRESHOLD_ERROR;

  static {
    int range = 0;
    int prefix = 0;
    IllegalArgumentException error = null;
    try {
      range = threshold(SystemProperties.RANGE_THRESHOLD, 32);
      prefix = threshold(SystemProperties.PREFIX_THRESHOLD, 128);
    } catch (final IllegalArgumentException e) {
      error = e;
    }
    ADDRESS_THRESHOLD = range;
    PREFIX_THRESHOLD = prefix;
    THRESHOLD_ERROR = error;
  }

  private final RangeComparator rangeComparator;
  private final Cursor cursor;
  private final KeyVal entry;
  private boolean iteratorReturned;
  private final KeyRange range;
  private final Txn txn;
  private final Dbi dbi;
  private final Comparator<MemorySegment> comparator;

  /// In a read-only transaction LMDB returns keys at fixed addresses, so the end of a long range is
  /// found once, by positioning this second cursor on the first entry the range's stop test
  /// rejects, and each entry is then recognised by its key's address. The cursor must stay open and
  /// positioned there until this iterable is closed: with LMDB 1.x encryption or MDB_REMAP_CHUNKS,
  /// pages come from a reference-counted cache, and a page keeps its address only while a cursor
  /// holds it. Null until the range's threshold (its own, or [#ADDRESS_THRESHOLD] or
  /// [#PREFIX_THRESHOLD]) is reached, and for good if the search for that entry fails or the
  /// iterable is closed.
  private Cursor stopCursor;

  CursorIterable(
      final Txn txn,
      final Dbi dbi,
      final KeyRange range,
      final Comparator<MemorySegment> comparator) {
    if (THRESHOLD_ERROR != null) {
      throw new IllegalArgumentException(THRESHOLD_ERROR.getMessage(), THRESHOLD_ERROR);
    }
    this.cursor = dbi.openCursor(txn);
    this.range = range;
    this.txn = txn;
    this.dbi = dbi;
    this.comparator = comparator;
    this.entry = new KeyVal(txn, cursor);

    try {
      this.rangeComparator = rangeComparator(cursor, entry);
    } catch (final RuntimeException | Error e) {
      cursor.close();
      throw e;
    }
  }

  private RangeComparator rangeComparator(final Cursor c, final KeyVal kv) {
    if (comparator != null) {
      // User supplied Java-side comparator so use that
      return new JavaRangeComparator(range, comparator, kv);
    }
    // No Java-side comparator, so call down to LMDB to do the comparison
    return new LmdbRangeComparator(txn, dbi, c, range);
  }

  /// Reads a threshold property. Ending a range by key address relies on a read-only transaction
  /// keeping its keys at fixed addresses, which LMDB 0.9.x and 1.x do, so it is off with any other
  /// native library version until that has been verified.
  private static int threshold(final String property, final int unset) {
    final int threshold = parseThreshold(property, System.getProperty(property), unset);
    final Meta.Version v = Meta.version();
    return v.major() == 0 && v.minor() == 9 || v.major() == 1 ? threshold : 0;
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
    final Cursor stop = stopCursor;
    stopCursor = null;
    if (stop != null) {
      try {
        stop.close();
      } catch (final RuntimeException e) {
        failure = e;
      }
    }
    try {
      cursor.close();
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

  /// Obtain an iterator.
  ///
  /// As iteration of the returned iterator will cause movement of the underlying LMDB cursor, an
  /// [IllegalStateException] is thrown if an attempt is made to obtain the iterator more than once.
  /// For advanced cursor control (such as being able to iterate over the same data multiple times
  /// etc) please instead refer to [Dbi#openCursor(org.lmdbjava.Txn)].
  ///
  /// @return an iterator
  @Override
  public Iterator<KeyVal> iterator() {
    if (iteratorReturned) {
      throw new IllegalStateException("Iterator can only be returned once");
    }
    iteratorReturned = true;

    return new RangeIterator();
  }

  private final class RangeIterator implements Iterator<KeyVal> {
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
    // Moves the native cursor itself, as C2 reloads fields after every native call and a chain
    // of them through Cursor costs more than LMDB's own step.
    private final long ptrCursor = cursor.pointer();
    private final MemorySegment ptrKey = cursor.keyVal().pointerKey();
    private final MemorySegment ptrVal = cursor.keyVal().pointerVal();
    // Read once, as a KeyVal's MDB_vals never move.
    private final long ptrKeyAddress = ptrKey.address();
    private final long ptrValAddress = ptrVal.address();
    // Prefix ranges test the bytes LMDB actually stores, not whatever order a Java-side iterator
    // comparator may impose, so this is always the true byte comparator, never `comparator`: a
    // database can keep its default key order (as prefix ranges require) while still using an
    // arbitrary iteratorComparator for range checks.
    private final Comparator<MemorySegment> lexicographicComparator =
        KeyComparators.DEFAULT_LEXICOGRAPHIC;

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
    public KeyVal next() {
      // Test pending here, not through hasNext(): in a hasNext()/next() loop this branch is never
      // taken, so C2 leaves the cursor step out of next() and next() stays small enough to inline.
      if (!pending && !hasNext()) {
        throw new NoSuchElementException();
      }
      pending = false;
      removable = true;
      return entry;
    }

    /// Deletes the entry last returned by [#next()].
    ///
    /// @throws IllegalStateException if [#next()] has not been called since the last remove, or
    ///   [#hasNext()] has since moved the cursor past that entry
    @Override
    public void remove() {
      if (!removable) {
        throw new IllegalStateException("remove() must follow next() without hasNext()");
      }
      removable = false;
      cursor.delete(PutFlagSet.empty());
    }

    private boolean step() {
      return forward ? seek(NEXT) : seek(PREV);
    }

    private boolean moveFirst() {
      return seek(FIRST);
    }

    private boolean moveLast() {
      return seek(LAST);
    }

    private boolean movePrev() {
      return seek(PREV);
    }

    private boolean seek(final int op) {
      if (SHOULD_CHECK) {
        cursor.checkUsable();
      }
      final int rc = LIB.mdb_cursor_get(ptrCursor, ptrKeyAddress, ptrValAddress, op);
      reachabilityFence(cursor);
      return found(rc);
    }

    private boolean seekRange(final MemorySegment key) {
      if (SHOULD_CHECK) {
        cursor.checkUsable();
      }
      cursor.keyVal().keyIn(key);
      final boolean found =
          found(LIB.mdb_cursor_get(ptrCursor, ptrKeyAddress, ptrValAddress, SET_RANGE));
      // The cursor holds the scratch buffer a heap key is copied into.
      reachabilityFence(cursor);
      reachabilityFence(key);
      return found;
    }

    private boolean position() {
      if (!type.isStartKeyRequired()) {
        return forward ? moveFirst() : moveLast();
      }
      if (prefixRange) {
        return positionPrefix();
      }
      return forward ? positionForward() : positionBackward();
    }

    /// Moves to the first key with the prefix in iteration order, or to a key without it if there
    /// is none, which [#withinStop()] then rejects.
    private boolean positionPrefix() {
      final MemorySegment prefix = range.start();
      if (prefix.byteSize() == 0) {
        return forward ? moveFirst() : moveLast();
      }
      if (forward) {
        // The prefix itself sorts before every key that starts with it.
        return seekRange(prefix);
      }
      // Seek to the first key after every key with the prefix, then step back onto the last one.
      final MemorySegment successor = Segments.prefixSuccessor(prefix);
      if (successor != null && seekRange(successor)) {
        return movePrev();
      }
      return moveLast();
    }

    private boolean positionForward() {
      boolean found = seekRange(range.start());
      if (!type.isStartKeyInclusive()) {
        // A Java comparator may treat several LMDB keys as equal to the start key, so skip
        // whole keys until one compares after it
        while (found && rangeComparator.compareToStartKey() == 0) {
          found = seek(NEXT_NODUP);
        }
      }
      return found;
    }

    private boolean positionBackward() {
      boolean found = seekRange(range.start());
      if (!found) {
        found = moveLast();
      } else if (type.isStartKeyInclusive()) {
        // Move to the last duplicate of the last key equal to the start key, see issue 267
        if (rangeComparator.compareToStartKey() == 0) {
          while (found && rangeComparator.compareToStartKey() == 0) {
            found = seek(NEXT_NODUP);
          }
          found = found ? movePrev() : moveLast();
        }
      }
      final int excluded = type.isStartKeyInclusive() ? 1 : 0;
      while (found && rangeComparator.compareToStartKey() >= excluded) {
        found = seek(PREV_NODUP);
      }
      return found;
    }

    private boolean found(final int rc) {
      if (rc == MDB_NOTFOUND) {
        return false;
      }
      checkRc(rc);
      return true;
    }

    /// Find the key address of the first entry, in iteration order, that the range's stop test
    /// rejects, or 0 if there is none, and keep the second cursor that found it positioned there as
    /// [#stopCursor]. If the search fails its cursor is closed and [#stopCursor] stays null, so the
    /// rest of the range is compared with the stop key as before.
    private long findStopAddress() {
      final Cursor c = dbi.openCursor(txn);
      final long address;
      try {
        final boolean found = prefixRange ? seekPrefixStop(c) : seekStop(c);
        address = found ? c.keyVal().keyAddress() : 0;
      } catch (final RuntimeException | Error e) {
        c.close();
        throw e;
      }
      stopCursor = c;
      return address;
    }

    /// Moves `c` to the first entry, in iteration order, that the stop key rejects.
    ///
    /// @return false if there is none
    private boolean seekStop(final Cursor c) {
      final RangeComparator cmp = rangeComparator(c, new KeyVal(txn, c));
      // Start at the first key >= stop, or the last key going backward if there is none, then
      // step over every key that the stop test still accepts. This is the same test as
      // withinStopByComparison(), so keys the comparator finds equal to the stop key are handled
      // as they would be by comparison. Duplicates share a key address, so keys are stepped, not
      // values.
      boolean found = c.get(range.stop(), GetOp.MDB_SET_RANGE);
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

    /// Moves `c` to the last entry in iteration order.
    private boolean lastInOrder(final Cursor c) {
      return forward ? c.last() : c.first();
    }

    /// Moves `c` to the first entry, in iteration order, whose key does not start with the prefix.
    ///
    /// @return false if there is none
    private boolean seekPrefixStop(final Cursor c) {
      final MemorySegment prefix = range.start();
      boolean found;
      if (forward) {
        // Every key with the prefix sorts before its successor. With no successor (every byte is
        // 0xFF), no key after the prefix's keys can lack it.
        final MemorySegment successor = Segments.prefixSuccessor(prefix);
        found = successor != null && c.get(successor, GetOp.MDB_SET_RANGE);
      } else {
        // The prefix sorts at or before every key that starts with it, so the key before the first
        // key at or after the prefix is the last one before them all.
        found = c.get(prefix, GetOp.MDB_SET_RANGE) ? c.prev() : c.last();
      }
      // In LMDB's default key order, which prefix ranges require, the cursor is now past the
      // prefix's keys. Step over any that still have it, with the test withinStopByComparison()
      // uses, so the range ends exactly where testing every key would end it. In another order,
      // set by a callback comparator a later Dbi set, which Dbi#iterate cannot detect, neither
      // holds. Duplicates
      // share a key address, so keys are stepped.
      while (found && Segments.containsPrefix(c.key(), prefix, lexicographicComparator)) {
        found = c.seek(forward ? MDB_NEXT_NODUP : MDB_PREV_NODUP);
      }
      return found;
    }

    /// The range's own threshold, or the property's, or 0 if the stop is never found by address:
    /// when the property is 0, the transaction can write or the range has no end.
    private int initialComparisons() {
      final int property = prefixRange ? PREFIX_THRESHOLD : ADDRESS_THRESHOLD;
      if (property == 0 || !txn.isReadOnly() || !hasEnd()) {
        return 0;
      }
      final int own = range.getAddressThreshold();
      return own < 0 ? property : own;
    }

    /// Whether the range ends before the database does: it has a stop key or a nonempty prefix.
    private boolean hasEnd() {
      if (type.isStopKeyRequired()) {
        // LMDB cannot seek an empty key, and no key is empty
        return range.stop().byteSize() != 0;
      }
      return prefixRange && range.start().byteSize() != 0;
    }

    /// Whether a key that compares to the stop key as `c` is within the range.
    private boolean stopAccepts(final int c) {
      if (forward) {
        return type.isStopKeyInclusive() ? c <= 0 : c < 0;
      }
      return type.isStopKeyInclusive() ? c >= 0 : c > 0;
    }

    /// Short ranges are compared throughout; long ones switch to comparing addresses.
    private boolean withinStop() {
      if (stopCursor != null) {
        // Map addresses are never 0, so with no entry past the stop key every entry is within it
        return ptrKey.get(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_DATA) != stopAddress;
      }
      final boolean within = withinStopByComparison();
      if (comparisonsLeft > 0 && within) {
        countComparison();
      }
      return within;
    }

    /// Kept out of [#withinStop()] so that stays small enough to inline.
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
        return !prefixRange
            || Segments.startsWithInPlace(entry.ptrKey, range.start(), lexicographicComparator);
      }
      return stopAccepts(rangeComparator.compareToStopKey());
    }
  }

  /// The entry an iteration is on. The iterator returns the same instance each time, so its key and
  /// value are only those of the current entry until the next call to `next()`.
  public static final class KeyVal {

    private final Cursor cursor;
    private final MemorySegment ptrKey;
    private final MemorySegment ptrVal;
    private final Txn txn;

    KeyVal(final Txn txn, final Cursor cursor) {
      this.cursor = cursor;
      this.ptrKey = cursor.keyVal().pointerKey();
      this.ptrVal = cursor.keyVal().pointerVal();
      this.txn = txn;
    }

    /// The key.
    ///
    /// @return key
    public MemorySegment key() {
      if (SHOULD_CHECK) {
        cursor.checkNotClosed();
      }
      return Segments.out(ptrKey, txn.scope());
    }

    /// The value.
    ///
    /// @return value
    public MemorySegment val() {
      if (SHOULD_CHECK) {
        cursor.checkNotClosed();
      }
      return Segments.out(ptrVal, txn.scope());
    }
  }

  /// A java-side range comparator for comparing keys during iteration.
  private static final class JavaRangeComparator implements RangeComparator {

    private final Comparator<MemorySegment> comparator;
    private final KeyVal entry;
    private final MemorySegment start;
    private final MemorySegment stop;

    JavaRangeComparator(
        final KeyRange range, final Comparator<MemorySegment> comparator, final KeyVal entry) {
      this.comparator = Objects.requireNonNull(comparator);
      this.entry = entry;
      this.start = range.start();
      this.stop = range.stop();
    }

    @Override
    public int compareToStartKey() {
      return compare(start);
    }

    @Override
    public int compareToStopKey() {
      return compare(stop);
    }

    private int compare(final MemorySegment other) {
      final long address = entry.ptrKey.get(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_DATA);
      final long size = entry.ptrKey.get(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_SIZE);
      // This will protect o1 if the comparator is untrusted
      return Segments.compareRaw(comparator, Segments.ALL, address, size, other);
    }
  }

  /// Calls down to mdb_cmp to make use of the comparator that LMDB uses for insertion order. Has a
  /// very slight overhead as compared to [JavaRangeComparator].
  private static class LmdbRangeComparator implements RangeComparator {

    private final long txnPointer;
    private final int dbiPointer;
    // The segments are kept so that the memory behind the addresses stays reachable.
    private final MemorySegment cursorKeyPointer;
    private final long cursorKeyAddress;
    private final Key startKey;
    private final Key stopKey;
    private final MemorySegment startKeyPointer;
    private final long startKeyAddress;
    private final MemorySegment stopKeyPointer;
    private final long stopKeyAddress;

    public LmdbRangeComparator(
        final Txn txn, final Dbi dbi, final Cursor cursor, final KeyRange range) {
      txnPointer = Objects.requireNonNull(txn).pointer();
      dbiPointer = Objects.requireNonNull(dbi).pointer();
      cursorKeyPointer = Objects.requireNonNull(cursor).keyVal().pointerKey();
      // Allocate buffers for use with the start/stop keys if required.
      // Saves us copying bytes on each comparison
      Objects.requireNonNull(range);
      // A prefix range's start key is the prefix, which is matched in Java, not with mdb_cmp.
      startKey = range.type().isPrefix() ? null : createKey(range.start());
      stopKey = createKey(range.stop());
      startKeyPointer = startKey != null ? startKey.pointer() : null;
      stopKeyPointer = stopKey != null ? stopKey.pointer() : null;
      cursorKeyAddress = cursorKeyPointer.address();
      startKeyAddress = startKeyPointer != null ? startKeyPointer.address() : 0;
      stopKeyAddress = stopKeyPointer != null ? stopKeyPointer.address() : 0;
    }

    @Override
    public int compareToStartKey() {
      final int c = LIB.mdb_cmp(txnPointer, dbiPointer, cursorKeyAddress, startKeyAddress);
      reachabilityFence(this);
      return c;
    }

    @Override
    public int compareToStopKey() {
      final int c = LIB.mdb_cmp(txnPointer, dbiPointer, cursorKeyAddress, stopKeyAddress);
      reachabilityFence(this);
      return c;
    }

    private Key createKey(final MemorySegment keyBuffer) {
      if (keyBuffer != null) {
        final Key key = new Key();
        key.keyIn(keyBuffer);
        return key;
      } else {
        return null;
      }
    }
  }
}
