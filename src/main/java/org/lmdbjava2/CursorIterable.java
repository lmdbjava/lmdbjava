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
package org.lmdbjava2;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static org.lmdbjava2.GetOp.MDB_SET_RANGE;
import static org.lmdbjava2.SeekOp.MDB_NEXT_NODUP;
import static org.lmdbjava2.SeekOp.MDB_PREV_NODUP;
import static org.lmdbjava2.internal.Library.MV_DATA;
import static org.lmdbjava2.internal.Library.MV_SIZE;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.ref.Reference;
import java.util.Comparator;
import java.util.Iterator;
import java.util.NoSuchElementException;
import org.lmdbjava2.internal.Library;
import org.lmdbjava2.internal.Raw;
import org.lmdbjava2.internal.SlotPool;

/**
 * {@link Iterable} that creates a single {@link Iterator} over a {@link Cursor}, as a {@link
 * KeyRange} specifies.
 *
 * <p>An instance opens and closes its own cursor, so it must be closed.
 */
public final class CursorIterable implements Iterable<CursorIterable.KeyVal>, AutoCloseable {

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

  private final RangeComparator rangeComparator;
  private final Cursor cursor;
  private final KeyVal entry;
  private boolean iteratorReturned;
  private final KeyRange range;
  private final Txn txn;
  private final Dbi dbi;
  private final Comparator<MemorySegment> comparator;

  /**
   * In a read-only transaction LMDB returns keys at fixed addresses, so the end of a long range is
   * found once, by positioning this second cursor on the first entry the range's stop test rejects,
   * and each entry is then recognised by its key's address. The cursor must stay open and
   * positioned there until this iterable is closed: with LMDB 1.x encryption or MDB_REMAP_CHUNKS,
   * pages come from a reference-counted cache, and a page keeps its address only while a cursor
   * holds it. Null until the range's threshold (its own, or {@link #ADDRESS_THRESHOLD}) is reached,
   * and for good if the search for that entry fails or the iterable is closed.
   */
  private Cursor stopCursor;

  CursorIterable(
      final Txn txn,
      final Dbi dbi,
      final KeyRange range,
      final Comparator<MemorySegment> comparator) {
    if (ADDRESS_THRESHOLD_ERROR != null) {
      throw new IllegalArgumentException(
          ADDRESS_THRESHOLD_ERROR.getMessage(), ADDRESS_THRESHOLD_ERROR);
    }
    this.cursor = dbi.openCursor(txn);
    this.range = range;
    this.txn = txn;
    this.dbi = dbi;
    this.comparator = comparator;
    this.entry = new KeyVal();
    try {
      this.rangeComparator = rangeComparator(cursor);
    } catch (final RuntimeException | Error e) {
      cursor.close();
      throw e;
    }
  }

  private RangeComparator rangeComparator(final Cursor c) {
    if (comparator != null) {
      return new JavaRangeComparator(range, comparator, c);
    }
    // No Java comparator, so LMDB compares the keys
    return new LmdbRangeComparator(txn, dbi, c, range);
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
    rangeComparator.close();
  }

  /**
   * Returns the iterator, once.
   *
   * <p>Iterating moves the cursor, so an {@link IllegalStateException} is thrown if the iterator is
   * requested more than once. For more control, such as iterating the same data several times, use
   * {@link Dbi#openCursor(Txn)}.
   *
   * @return the iterator
   */
  @Override
  public Iterator<KeyVal> iterator() {
    if (iteratorReturned) {
      throw new IllegalStateException("Iterator can only be returned once");
    }
    iteratorReturned = true;
    return new RangeIterator();
  }

  private final class RangeIterator implements Iterator<KeyVal> {
    private final KeyRangeType type = range.getType();
    private final boolean forward = type.isDirectionForward();
    private final boolean prefixRange = type.isPrefix();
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
    public KeyVal next() {
      // Test pending here, not through hasNext(): in a hasNext()/next() loop this branch is never
      // taken, so C2 leaves the cursor step out of next() and next() stays small enough to inline.
      if (!pending && !hasNext()) {
        throw new NoSuchElementException();
      }
      pending = false;
      removable = true;
      entry.set(cursor.keySlot(), cursor.valSlot());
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
      cursor.delete(PutFlagSet.EMPTY);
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
      final MemorySegment prefix = range.getStart();
      if (prefix.byteSize() == 0) {
        return forward ? cursor.first() : cursor.last();
      }
      if (forward) {
        // The prefix itself sorts before every key that starts with it.
        return cursor.get(prefix, MDB_SET_RANGE);
      }
      // Seek to the first key after every key with the prefix, then step back onto the last one.
      // The successor is per-thread scratch memory, so it is used straight away.
      final MemorySegment successor = KeyComparators.prefixSuccessor(prefix);
      if (successor != null && cursor.get(successor, MDB_SET_RANGE)) {
        return cursor.prev();
      }
      return cursor.last();
    }

    private boolean positionForward() {
      boolean found = cursor.get(range.getStart(), MDB_SET_RANGE);
      if (!type.isStartKeyInclusive()) {
        while (found && rangeComparator.compareToStartKey() == 0) {
          found = cursor.next();
        }
      }
      return found;
    }

    private boolean positionBackward() {
      boolean found = cursor.get(range.getStart(), MDB_SET_RANGE);
      if (!found) {
        found = cursor.last();
      } else if (type.isStartKeyInclusive()) {
        // Move to the last duplicate of the start key, see issue 267
        while (found && rangeComparator.compareToStartKey() == 0) {
          found = cursor.next();
        }
        found = found ? cursor.prev() : cursor.last();
      }
      final int excluded = type.isStartKeyInclusive() ? 1 : 0;
      while (found && rangeComparator.compareToStartKey() >= excluded) {
        found = cursor.prev();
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
      final Cursor c = dbi.openCursor(txn);
      final long address;
      try (RangeComparator cmp = rangeComparator(c)) {
        // Start at the first key >= stop, or the last key going backward if there is none, then
        // step over every key that the stop test still accepts. This is the same test as
        // withinStopByComparison(), so keys the comparator finds equal to the stop key are handled
        // as they would be by comparison. Duplicates share a key address, so keys are stepped, not
        // values.
        boolean found = c.get(range.getStop(), MDB_SET_RANGE);
        if (!forward && !found) {
          found = c.last();
        }
        while (found && stopAccepts(cmp.compareToStopKey())) {
          found = c.seek(forward ? MDB_NEXT_NODUP : MDB_PREV_NODUP);
        }
        address = found ? c.keyAddress() : 0;
      } catch (final RuntimeException | Error e) {
        c.close();
        throw e;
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
        return cursor.keyAddress() != stopAddress;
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
        return !prefixRange || KeyComparators.containsPrefix(cursor.key(), range.getStart());
      }
      final int c = rangeComparator.compareToStopKey();
      if (forward) {
        return type.isStopKeyInclusive() ? c <= 0 : c < 0;
      }
      return type.isStopKeyInclusive() ? c >= 0 : c > 0;
    }
  }

  /**
   * An entry: the same holder is returned for every entry, with its key and value updated, so copy
   * a key or value needed after the iterator moves on. It holds the addresses and sizes LMDB
   * returned, not segments: {@link #key()} and {@link #val()} create a segment on each call, and
   * the other accessors read without one.
   */
  public static final class KeyVal implements Entry {

    private long keyAddress;
    private long keySize;
    private long valAddress;
    private long valSize;

    /** Creates an empty holder. */
    public KeyVal() {}

    /**
     * Returns the key, in the memory map. Each call creates a segment, which the JIT removes only
     * if it does not escape: in a hot loop, {@link #keySize()}, {@link #key(ValueLayout.OfInt,
     * long)} and the like read the key without one.
     *
     * @return key
     */
    public MemorySegment key() {
      return Library.segment(keyAddress, keySize);
    }

    /**
     * Returns the value, in the memory map. Each call creates a segment, which the JIT removes only
     * if it does not escape: in a hot loop, {@link #valSize()}, {@link #val(ValueLayout.OfInt,
     * long)} and the like read the value without one.
     *
     * @return value
     */
    public MemorySegment val() {
      return Library.segment(valAddress, valSize);
    }

    /**
     * Returns the size of the current key, without creating a segment.
     *
     * @return size in bytes
     */
    public long keySize() {
      return keySize;
    }

    /**
     * Reads a byte from the current key, without creating a segment.
     *
     * @param layout layout of the byte
     * @param offset offset in the key
     * @return the byte
     */
    public byte key(final ValueLayout.OfByte layout, final long offset) {
      return Raw.get(layout, keyAddress, keySize, offset);
    }

    /**
     * Reads a short from the current key, without creating a segment. The layout gives the byte
     * order and alignment: use an <code>_UNALIGNED</code> layout unless the address is known to be
     * aligned.
     *
     * @param layout layout of the short
     * @param offset offset in the key
     * @return the short
     */
    public short key(final ValueLayout.OfShort layout, final long offset) {
      return Raw.get(layout, keyAddress, keySize, offset);
    }

    /**
     * Reads a int from the current key, without creating a segment. The layout gives the byte order
     * and alignment: use an <code>_UNALIGNED</code> layout unless the address is known to be
     * aligned.
     *
     * @param layout layout of the int
     * @param offset offset in the key
     * @return the int
     */
    public int key(final ValueLayout.OfInt layout, final long offset) {
      return Raw.get(layout, keyAddress, keySize, offset);
    }

    /**
     * Reads a long from the current key, without creating a segment. The layout gives the byte
     * order and alignment: use an <code>_UNALIGNED</code> layout unless the address is known to be
     * aligned.
     *
     * @param layout layout of the long
     * @param offset offset in the key
     * @return the long
     */
    public long key(final ValueLayout.OfLong layout, final long offset) {
      return Raw.get(layout, keyAddress, keySize, offset);
    }

    /**
     * Copies the current key into a segment, without creating one for it.
     *
     * @param dst destination, with room for {@link #keySize()} bytes from <code>dstOffset</code>
     * @param dstOffset offset in the destination
     */
    public void copyKey(final MemorySegment dst, final long dstOffset) {
      Raw.copy(keyAddress, keySize, dst, dstOffset);
    }

    /**
     * Copies the current key into an array, without creating a segment for it.
     *
     * @param dst destination, with room for {@link #keySize()} bytes from <code>dstOffset</code>
     * @param dstOffset offset in the destination
     */
    public void copyKey(final byte[] dst, final int dstOffset) {
      Raw.copy(keyAddress, keySize, dst, dstOffset);
    }

    /**
     * Returns the size of the current value, without creating a segment.
     *
     * @return size in bytes
     */
    public long valSize() {
      return valSize;
    }

    /**
     * Reads a byte from the current value, without creating a segment.
     *
     * @param layout layout of the byte
     * @param offset offset in the value
     * @return the byte
     */
    public byte val(final ValueLayout.OfByte layout, final long offset) {
      return Raw.get(layout, valAddress, valSize, offset);
    }

    /**
     * Reads a short from the current value, without creating a segment. The layout gives the byte
     * order and alignment: use an <code>_UNALIGNED</code> layout unless the address is known to be
     * aligned.
     *
     * @param layout layout of the short
     * @param offset offset in the value
     * @return the short
     */
    public short val(final ValueLayout.OfShort layout, final long offset) {
      return Raw.get(layout, valAddress, valSize, offset);
    }

    /**
     * Reads a int from the current value, without creating a segment. The layout gives the byte
     * order and alignment: use an <code>_UNALIGNED</code> layout unless the address is known to be
     * aligned.
     *
     * @param layout layout of the int
     * @param offset offset in the value
     * @return the int
     */
    public int val(final ValueLayout.OfInt layout, final long offset) {
      return Raw.get(layout, valAddress, valSize, offset);
    }

    /**
     * Reads a long from the current value, without creating a segment. The layout gives the byte
     * order and alignment: use an <code>_UNALIGNED</code> layout unless the address is known to be
     * aligned.
     *
     * @param layout layout of the long
     * @param offset offset in the value
     * @return the long
     */
    public long val(final ValueLayout.OfLong layout, final long offset) {
      return Raw.get(layout, valAddress, valSize, offset);
    }

    /**
     * Copies the current value into a segment, without creating one for it.
     *
     * @param dst destination, with room for {@link #valSize()} bytes from <code>dstOffset</code>
     * @param dstOffset offset in the destination
     */
    public void copyVal(final MemorySegment dst, final long dstOffset) {
      Raw.copy(valAddress, valSize, dst, dstOffset);
    }

    /**
     * Copies the current value into an array, without creating a segment for it.
     *
     * @param dst destination, with room for {@link #valSize()} bytes from <code>dstOffset</code>
     * @param dstOffset offset in the destination
     */
    public void copyVal(final byte[] dst, final int dstOffset) {
      Raw.copy(valAddress, valSize, dst, dstOffset);
    }

    void set(final MemorySegment keySlot, final MemorySegment valSlot) {
      keyAddress = keySlot.get(JAVA_LONG, MV_DATA);
      keySize = keySlot.get(JAVA_LONG, MV_SIZE);
      valAddress = valSlot.get(JAVA_LONG, MV_DATA);
      valSize = valSlot.get(JAVA_LONG, MV_SIZE);
    }
  }

  private static final class JavaRangeComparator implements RangeComparator {

    private final Comparator<MemorySegment> comparator;
    private final Cursor cursor;
    private final MemorySegment start;
    private final MemorySegment stop;

    JavaRangeComparator(
        final KeyRange range, final Comparator<MemorySegment> comparator, final Cursor cursor) {
      this.comparator = comparator;
      this.cursor = cursor;
      this.start = range.getStart();
      this.stop = range.getStop();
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
    public void close() {
      // Nothing to close
    }
  }

  /**
   * Compares with <code>mdb_cmp</code>, so with the comparator LMDB uses for the database's order.
   * The start and stop keys are written once into the <code>MDB_val</code>s of a slot block
   * borrowed from the environment's pool, and the cursor's key slot is passed as it is, so no
   * comparison copies a key.
   */
  private static final class LmdbRangeComparator implements RangeComparator {

    private final Env env;
    private final long txnPointer;
    private final int dbiHandle;
    private final boolean critical;
    private final MemorySegment cursorKey;
    private final SlotPool.Block block;
    private final MemorySegment startKey;
    private final MemorySegment stopKey;
    // Keeps the range's keys reachable while their addresses are in the block
    private final KeyRange range;
    private boolean closed;

    LmdbRangeComparator(final Txn txn, final Dbi dbi, final Cursor cursor, final KeyRange range) {
      this.env = txn.env();
      this.txnPointer = txn.pointer();
      this.dbiHandle = dbi.handle();
      this.critical = dbi.critical();
      this.cursorKey = cursor.keySlot();
      this.range = range;
      this.block = env.slots().take();
      try {
        // A prefix range's start key is the prefix, which is matched in Java, not with mdb_cmp.
        this.startKey = range.getType().isPrefix() ? null : val(block.key, range.getStart());
        this.stopKey = val(block.val, range.getStop());
      } catch (final RuntimeException | Error e) {
        env.slots().give(block);
        throw e;
      }
    }

    private static MemorySegment val(final MemorySegment slot, final MemorySegment key) {
      if (key == null) {
        return null;
      }
      slot.set(JAVA_LONG, MV_SIZE, key.byteSize());
      slot.set(ADDRESS, MV_DATA, key);
      return slot;
    }

    @Override
    public int compareToStartKey() {
      return compare(startKey);
    }

    @Override
    public int compareToStopKey() {
      return compare(stopKey);
    }

    private int compare(final MemorySegment key) {
      // Critical unless the database has a callback comparator, which mdb_cmp would call
      final int c =
          critical
              ? Library.mdb_cmp_critical(txnPointer, dbiHandle, cursorKey, key)
              : Library.mdb_cmp(txnPointer, dbiHandle, cursorKey, key);
      Reference.reachabilityFence(range);
      return c;
    }

    @Override
    public void close() {
      if (!closed) {
        closed = true;
        env.slots().give(block);
      }
    }
  }
}
