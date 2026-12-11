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

import static org.lmdbjava.Dbi.KeyNotFoundException.MDB_NOTFOUND;
import static org.lmdbjava.Env.SHOULD_CHECK;
import static org.lmdbjava.Library.LIB;
import static org.lmdbjava.ResultCodeMapper.checkRc;

import java.lang.foreign.MemorySegment;
import java.util.Comparator;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;

/**
 * {@link Iterable} that creates a single {@link Iterator} that will iterate over a {@link Cursor}
 * as specified by a {@link KeyRange}.
 *
 * <p>An instance will create and close its own cursor.
 */
public final class CursorIterable implements Iterable<CursorIterable.KeyVal>, AutoCloseable {

  private static final int FIRST = SeekOp.MDB_FIRST.getCode();
  private static final int LAST = SeekOp.MDB_LAST.getCode();
  private static final int NEXT = SeekOp.MDB_NEXT.getCode();
  private static final int PREV = SeekOp.MDB_PREV.getCode();
  private static final int SET_RANGE = GetOp.MDB_SET_RANGE.getCode();

  private final RangeComparator rangeComparator;
  private final Cursor cursor;
  private final KeyVal entry;
  private boolean iteratorReturned;
  private final KeyRange range;

  CursorIterable(
      final Txn txn,
      final Dbi dbi,
      final KeyRange range,
      final Comparator<MemorySegment> comparator) {
    this.cursor = dbi.openCursor(txn);
    this.range = range;
    this.entry = new KeyVal(txn, cursor.keyVal().pointerKey(), cursor.keyVal().pointerVal());

    try {
      if (comparator != null) {
        // User supplied Java-side comparator so use that
        this.rangeComparator = new JavaRangeComparator(range, comparator, entry);
      } else {
        // No Java-side comparator, so call down to LMDB to do the comparison
        this.rangeComparator = new LmdbRangeComparator(txn, dbi, cursor, range);
      }
    } catch (final RuntimeException | Error e) {
      cursor.close();
      throw e;
    }
  }

  @Override
  public void close() {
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
    private boolean positioned;
    private boolean pending;
    private boolean exhausted;
    private boolean removable;
    // Moves the native cursor itself, as C2 reloads fields after every native call and a chain
    // of them through Cursor costs more than LMDB's own step.
    private final MemorySegment ptrCursor = cursor.pointer();
    private final MemorySegment ptrKey = cursor.keyVal().pointerKey();
    private final MemorySegment ptrVal = cursor.keyVal().pointerVal();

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
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      pending = false;
      removable = true;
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
      return forward ? seek(NEXT) : seek(PREV);
    }

    private boolean moveFirst() {
      return seek(FIRST);
    }

    private boolean moveLast() {
      return seek(LAST);
    }

    private boolean moveNext() {
      return seek(NEXT);
    }

    private boolean movePrev() {
      return seek(PREV);
    }

    private boolean seek(final int op) {
      if (SHOULD_CHECK) {
        cursor.checkUsable();
      }
      return found(LIB.mdb_cursor_get(ptrCursor, ptrKey, ptrVal, op));
    }

    private boolean seekRange(final MemorySegment key) {
      if (SHOULD_CHECK) {
        cursor.checkUsable();
      }
      cursor.keyVal().keyIn(key);
      final boolean found = found(LIB.mdb_cursor_get(ptrCursor, ptrKey, ptrVal, SET_RANGE));
      // The cursor holds the scratch buffer a heap key is copied into.
      ReferenceUtil.reachabilityFence0(cursor);
      ReferenceUtil.reachabilityFence0(key);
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

    /**
     * Moves to the first key with the prefix in iteration order, or to a key without it if there is
     * none, which {@link #withinStop()} then rejects.
     */
    private boolean positionPrefix() {
      final MemorySegment prefix = range.getStart();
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
      boolean found = seekRange(range.getStart());
      if (!type.isStartKeyInclusive()) {
        while (found && rangeComparator.compareToStartKey() == 0) {
          found = moveNext();
        }
      }
      return found;
    }

    private boolean positionBackward() {
      boolean found = seekRange(range.getStart());
      if (!found) {
        found = moveLast();
      } else if (type.isStartKeyInclusive()) {
        // Move to the last duplicate of the start key, see issue 267
        while (found && rangeComparator.compareToStartKey() == 0) {
          found = moveNext();
        }
        found = found ? movePrev() : moveLast();
      }
      final int excluded = type.isStartKeyInclusive() ? 1 : 0;
      while (found && rangeComparator.compareToStartKey() >= excluded) {
        found = movePrev();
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

    private boolean withinStop() {
      if (!type.isStopKeyRequired()) {
        // Prefix ranges have no stop key: they end at the first key without the prefix.
        return !prefixRange || Segments.containsPrefix(entry.key(), range.getStart());
      }
      final int c = rangeComparator.compareToStopKey();
      if (forward) {
        return type.isStopKeyInclusive() ? c <= 0 : c < 0;
      }
      return type.isStopKeyInclusive() ? c >= 0 : c > 0;
    }
  }

  public static final class KeyVal {

    private final MemorySegment ptrKey;
    private final MemorySegment ptrVal;
    private final Txn txn;

    KeyVal(final Txn txn, final MemorySegment ptrKey, final MemorySegment ptrVal) {
      this.ptrKey = ptrKey;
      this.ptrVal = ptrVal;
      this.txn = txn;
    }

    /**
     * The key.
     *
     * @return key
     */
    public MemorySegment key() {
      return Segments.out(ptrKey, txn.scope());
    }

    /**
     * The value.
     *
     * @return value
     */
    public MemorySegment val() {
      return Segments.out(ptrVal, txn.scope());
    }
  }

  private static final class JavaRangeComparator implements RangeComparator {

    private final Comparator<MemorySegment> comparator;
    private final KeyVal entry;
    private final MemorySegment start;
    private final MemorySegment stop;

    JavaRangeComparator(
        final KeyRange range, final Comparator<MemorySegment> comparator, final KeyVal entry) {
      this.comparator = comparator;
      this.entry = entry;
      this.start = range.getStart();
      this.stop = range.getStop();
    }

    @Override
    public int compareToStartKey() {
      return comparator.compare(entry.key(), start);
    }

    @Override
    public int compareToStopKey() {
      return comparator.compare(entry.key(), stop);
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
  private static class LmdbRangeComparator implements RangeComparator {

    private final MemorySegment txnPointer;
    private final int dbiPointer;
    private final MemorySegment cursorKeyPointer;
    private final Key startKey;
    private final Key stopKey;
    private final MemorySegment startKeyPointer;
    private final MemorySegment stopKeyPointer;

    public LmdbRangeComparator(
        final Txn txn, final Dbi dbi, final Cursor cursor, final KeyRange range) {
      txnPointer = Objects.requireNonNull(txn).pointer();
      dbiPointer = Objects.requireNonNull(dbi).pointer();
      cursorKeyPointer = Objects.requireNonNull(cursor).keyVal().pointerKey();
      // Allocate buffers for use with the start/stop keys if required.
      // Saves us copying bytes on each comparison
      Objects.requireNonNull(range);
      // A prefix range's start key is the prefix, which is matched in Java, not with mdb_cmp.
      startKey = range.getType().isPrefix() ? null : createKey(range.getStart());
      stopKey = createKey(range.getStop());
      startKeyPointer = startKey != null ? startKey.pointer() : null;
      stopKeyPointer = stopKey != null ? stopKey.pointer() : null;
    }

    @Override
    public int compareToStartKey() {
      return LIB.mdb_cmp(txnPointer, dbiPointer, cursorKeyPointer, startKeyPointer);
    }

    @Override
    public int compareToStopKey() {
      return LIB.mdb_cmp(txnPointer, dbiPointer, cursorKeyPointer, stopKeyPointer);
    }

    @Override
    public void close() {}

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
