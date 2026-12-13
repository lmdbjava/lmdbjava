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

import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.util.Objects.requireNonNull;
import static org.lmdbjava2.Dbi.KeyExistsException.MDB_KEYEXIST;
import static org.lmdbjava2.Dbi.KeyNotFoundException.MDB_NOTFOUND;
import static org.lmdbjava2.Dbi.in;
import static org.lmdbjava2.Env.SHOULD_CHECK;
import static org.lmdbjava2.PutFlags.MDB_MULTIPLE;
import static org.lmdbjava2.PutFlags.MDB_NODUPDATA;
import static org.lmdbjava2.PutFlags.MDB_NOOVERWRITE;
import static org.lmdbjava2.PutFlags.MDB_RESERVE;
import static org.lmdbjava2.ResultCodeMapper.checkRc;
import static org.lmdbjava2.SeekOp.MDB_FIRST;
import static org.lmdbjava2.SeekOp.MDB_LAST;
import static org.lmdbjava2.SeekOp.MDB_NEXT;
import static org.lmdbjava2.SeekOp.MDB_PREV;
import static org.lmdbjava2.internal.Library.MDB_VAL;
import static org.lmdbjava2.internal.Library.MV_DATA;
import static org.lmdbjava2.internal.Library.MV_SIZE;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.ref.Reference;
import org.lmdbjava2.internal.Library;
import org.lmdbjava2.internal.Raw;
import org.lmdbjava2.internal.SlotPool;

/**
 * A cursor over a database, opened with {@link Dbi#openCursor(Txn)}.
 *
 * <p>A cursor borrows a block of native slots from its environment's pool while it is open, and
 * gives it back in {@link #close()}. Always close a cursor. {@link #key()} and {@link #val()} are
 * the cursor's current entry, in the memory map.
 */
public final class Cursor implements AutoCloseable, Entry {

  private boolean closed;
  private final boolean critical;
  private final SlotPool.Block block;
  private final long ptrCursor;
  private Txn txn;
  private final Env env;

  private Cursor(
      final long ptr,
      final Txn txn,
      final Env env,
      final SlotPool.Block block,
      final boolean critical) {
    this.critical = critical;
    this.ptrCursor = ptr;
    this.txn = txn;
    this.env = env;
    this.block = block;
  }

  /**
   * Opens a cursor on a database. The block is taken first, so a failure leaves nothing open.
   *
   * @param txn transaction
   * @param dbi database handle
   * @param env environment
   * @return the cursor
   */
  static Cursor open(final Txn txn, final int dbi, final Env env, final boolean critical) {
    requireNonNull(txn);
    final SlotPool.Block block = env.slots().take();
    final int rc = Library.mdb_cursor_open(txn.pointer(), dbi, block.out);
    if (rc != 0) {
      env.slots().give(block);
      checkRc(rc);
    }
    return new Cursor(block.out.get(JAVA_LONG, 0), txn, env, block, critical);
  }

  /**
   * Closes this cursor and gives its slots back. A read-write transaction's cursor may be closed
   * before or after the transaction ends. Closing it again does nothing.
   */
  @Override
  public void close() {
    if (closed) {
      return;
    }
    // LMDB does not track read-only cursors, so freeing one touches only the cursor itself and is
    // safe after its transaction or environment has closed
    if (!txn.isReadOnly()) {
      if (txn.getState() != Txn.State.READY) {
        // LMDB freed a write cursor when its transaction committed or aborted, so this cursor has
        // nothing left to free: closing it after the commit, as try-with-resources does, is fine
        closed = true;
        env.slots().give(block);
        return;
      }
      if (SHOULD_CHECK) {
        try {
          env.checkNotClosed();
        } catch (final RuntimeException e) {
          closed = true;
          env.slots().give(block);
          throw e;
        }
      }
    }
    Library.mdb_cursor_close(ptrCursor);
    closed = true;
    env.slots().give(block);
  }

  /**
   * Returns the number of values of the current key, in a <code>MDB_DUPSORT</code> database.
   *
   * @return the number of values
   */
  public long count() {
    if (SHOULD_CHECK) {
      env.checkNotClosed();
      checkNotClosed();
      txn.checkReady();
    }
    checkRc(Library.mdb_cursor_count(ptrCursor, block.out));
    return block.out.get(JAVA_LONG, 0);
  }

  /** Deletes the current entry. */
  public void delete() {
    delete(PutFlagSet.EMPTY);
  }

  /**
   * Deletes the current entry, or with <code>MDB_NODUPDATA</code> all values of the current key.
   *
   * @param flags flags, or null for none
   */
  public void delete(final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      env.checkNotClosed();
      checkNotClosed();
      txn.checkReady();
      txn.checkWritesAllowed();
    }
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.EMPTY;
    checkRc(Library.mdb_cursor_del(ptrCursor, putFlagSet.getMask()));
  }

  /**
   * Moves to the first entry.
   *
   * @return false if the database is empty
   */
  public boolean first() {
    return seek(MDB_FIRST);
  }

  /**
   * Moves to a key and value, with an operation that takes both.
   *
   * @param key key
   * @param data value
   * @param op operation, such as <code>MDB_GET_BOTH</code>
   * @return false if not found
   */
  public boolean get(final MemorySegment key, final MemorySegment data, final SeekOp op) {
    if (SHOULD_CHECK) {
      requireNonNull(key);
      requireNonNull(data);
      requireNonNull(op);
      env.checkNotClosed();
      checkNotClosed();
      txn.checkReady();
    }
    in(block.key, key);
    in(block.val, data);
    final int rc = cursorGet(op.getCode());
    Reference.reachabilityFence(key);
    Reference.reachabilityFence(data);
    if (rc == MDB_NOTFOUND) {
      return false;
    }
    checkRc(rc);
    return true;
  }

  /**
   * Moves to a key.
   *
   * @param key key
   * @param op operation, such as <code>MDB_SET_KEY</code>
   * @return false if not found
   */
  public boolean get(final MemorySegment key, final GetOp op) {
    if (SHOULD_CHECK) {
      requireNonNull(key);
      requireNonNull(op);
      env.checkNotClosed();
      checkNotClosed();
      txn.checkReady();
    }
    in(block.key, key);
    final int rc = cursorGet(op.getCode());
    Reference.reachabilityFence(key);
    if (rc == MDB_NOTFOUND) {
      return false;
    }
    checkRc(rc);
    return true;
  }

  // Critical unless the database has a callback comparator: a critical call must not call back
  // into Java
  private int cursorGet(final int op) {
    return critical
        ? Library.mdb_cursor_get_critical(ptrCursor, block.key, block.val, op)
        : Library.mdb_cursor_get(ptrCursor, block.key, block.val, op);
  }

  /** Whether this cursor's reads use the critical bindings. */
  boolean critical() {
    return critical;
  }

  /** The address of the current key in the memory map, as LMDB last returned it. */
  long keyAddress() {
    return block.key.get(JAVA_LONG, MV_DATA);
  }

  /** The value slot, for {@link CursorIterable.KeyVal}. */
  MemorySegment valSlot() {
    return block.val;
  }

  /** The key slot, for <code>mdb_cmp</code> against the current key. */
  MemorySegment keySlot() {
    return block.key;
  }

  /**
   * Returns the current key. Each call creates a segment, which the JIT removes only if it does not
   * escape: in a hot loop, {@link #keySize()}, {@link #key(ValueLayout.OfInt, long)} and the like
   * read the key without one.
   *
   * @return the key, in the memory map
   */
  public MemorySegment key() {
    return Library.data(block.key);
  }

  /**
   * Moves to the last entry.
   *
   * @return false if the database is empty
   */
  public boolean last() {
    return seek(MDB_LAST);
  }

  /**
   * Moves to the next entry.
   *
   * @return false at the end
   */
  public boolean next() {
    return seek(MDB_NEXT);
  }

  /**
   * Moves to the previous entry.
   *
   * @return false at the start
   */
  public boolean prev() {
    return seek(MDB_PREV);
  }

  /**
   * Stores a key and value, and moves to it.
   *
   * @param key key
   * @param val value
   * @return true if stored
   */
  public boolean put(final MemorySegment key, final MemorySegment val) {
    return put(key, val, PutFlagSet.EMPTY);
  }

  /**
   * Stores a key and value, and moves to it.
   *
   * <p>With <code>MDB_NOOVERWRITE</code>, if the key exists this returns false and {@link #val()}
   * is its existing value. With <code>MDB_NODUPDATA</code>, if the pair exists this returns false.
   *
   * @param key key
   * @param val value
   * @param flags put flags, or null for none; not <code>MDB_MULTIPLE</code> or <code>
   *     MDB_RESERVE</code>
   * @return true if stored
   */
  public boolean put(final MemorySegment key, final MemorySegment val, final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      requireNonNull(key);
      requireNonNull(val);
      env.checkNotClosed();
      checkNotClosed();
      txn.checkReady();
      txn.checkWritesAllowed();
      if (flags != null && flags.isSet(MDB_MULTIPLE)) {
        throw new IllegalArgumentException("Use putMultiple for " + MDB_MULTIPLE);
      }
      if (flags != null && flags.isSet(MDB_RESERVE)) {
        throw new IllegalArgumentException("Use reserve for " + MDB_RESERVE);
      }
    }
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.EMPTY;
    in(block.key, key);
    in(block.val, val);
    final int rc = Library.mdb_cursor_put(ptrCursor, block.key, block.val, putFlagSet.getMask());
    Reference.reachabilityFence(key);
    Reference.reachabilityFence(val);
    if (rc == MDB_KEYEXIST) {
      if (!putFlagSet.isSet(MDB_NOOVERWRITE) && !putFlagSet.isSet(MDB_NODUPDATA)) {
        checkRc(rc);
      }
      return false;
    }
    checkRc(rc);
    return true;
  }

  /**
   * Stores several fixed-size values of a key at once, with no flags. As in <code>org.lmdbjava
   * </code>, <code>MDB_MULTIPLE</code> is not added, so with checks enabled this throws: use {@link
   * #putMultiple(MemorySegment, MemorySegment, int, PutFlagSet)}.
   *
   * @param key key
   * @param val the values, end to end
   * @param elements number of values in <code>val</code>
   */
  public void putMultiple(final MemorySegment key, final MemorySegment val, final int elements) {
    putMultiple(key, val, elements, PutFlagSet.EMPTY);
  }

  /**
   * Stores several fixed-size values of a key at once, in a <code>MDB_DUPFIXED</code> database.
   *
   * @param key key
   * @param val the values, end to end
   * @param elements number of values in <code>val</code>
   * @param flags put flags, which must include <code>MDB_MULTIPLE</code>
   */
  public void putMultiple(
      final MemorySegment key,
      final MemorySegment val,
      final int elements,
      final PutFlagSet flags) {
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.EMPTY;
    if (SHOULD_CHECK) {
      requireNonNull(key);
      requireNonNull(val);
      env.checkNotClosed();
      checkNotClosed();
      txn.checkReady();
      txn.checkWritesAllowed();
      if (!putFlagSet.isSet(MDB_MULTIPLE)) {
        throw new IllegalArgumentException("Must set " + MDB_MULTIPLE + " flag");
      }
      if (elements <= 0 || val.byteSize() % elements != 0) {
        throw new IllegalArgumentException(
            "The values' " + val.byteSize() + " bytes do not split into " + elements);
      }
    }
    in(block.key, key);
    // The first MDB_val holds one element's size and the data; the second the element count
    in(block.val, val);
    block.val.set(JAVA_LONG, MV_SIZE, val.byteSize() / elements);
    block.vals.set(JAVA_LONG, MDB_VAL.byteSize() + MV_SIZE, elements);
    final int rc = Library.mdb_cursor_put(ptrCursor, block.key, block.vals, putFlagSet.getMask());
    Reference.reachabilityFence(key);
    Reference.reachabilityFence(val);
    checkRc(rc);
  }

  /**
   * Moves this read-only cursor to another read-only transaction.
   *
   * @param newTxn the transaction
   */
  public void renew(final Txn newTxn) {
    if (SHOULD_CHECK) {
      requireNonNull(newTxn);
      env.checkNotClosed();
      checkNotClosed();
      this.txn.checkReadOnly();
      newTxn.checkReadOnly();
      newTxn.checkReady();
      newTxn.checkEnv(env);
    }
    checkRc(Library.mdb_cursor_renew(newTxn.pointer(), ptrCursor));
    this.txn = newTxn;
  }

  /**
   * Reserves space for a value, to be written before the transaction's next write.
   *
   * @param key key
   * @param size bytes to reserve
   * @return the reserved space, in the memory map
   */
  public MemorySegment reserve(final MemorySegment key, final int size) {
    return reserve(key, size, PutFlagSet.EMPTY);
  }

  /**
   * Reserves space for a value, to be written before the transaction's next write.
   *
   * @param key key
   * @param size bytes to reserve
   * @param flags put flags, or null for none; <code>MDB_RESERVE</code> is added
   * @return the reserved space, in the memory map
   */
  public MemorySegment reserve(final MemorySegment key, final int size, final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      requireNonNull(key);
      env.checkNotClosed();
      checkNotClosed();
      txn.checkReady();
      txn.checkWritesAllowed();
    }
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.EMPTY;
    in(block.key, key);
    if (SHOULD_CHECK && size < 0) {
      throw new IllegalArgumentException("Negative size " + size);
    }
    block.val.set(JAVA_LONG, MV_SIZE, size);
    block.val.set(JAVA_LONG, MV_DATA, 0L);
    final int flagsMask = putFlagSet.getMaskWith(MDB_RESERVE);
    checkRc(Library.mdb_cursor_put(ptrCursor, block.key, block.val, flagsMask));
    Reference.reachabilityFence(key);
    return val();
  }

  /**
   * Moves the cursor.
   *
   * @param op operation; not <code>MDB_GET_BOTH</code> or <code>MDB_GET_BOTH_RANGE</code>
   * @return false if there is no entry there
   */
  public boolean seek(final SeekOp op) {
    if (SHOULD_CHECK) {
      requireNonNull(op);
      env.checkNotClosed();
      checkNotClosed();
      txn.checkReady();
      if (op == SeekOp.MDB_GET_BOTH || op == SeekOp.MDB_GET_BOTH_RANGE) {
        throw new IllegalArgumentException(op + " requires a key and value");
      }
    }
    final int rc = cursorGet(op.getCode());
    if (rc == MDB_NOTFOUND) {
      return false;
    }
    checkRc(rc);
    return true;
  }

  /**
   * Returns the current value. Each call creates a segment, which the JIT removes only if it does
   * not escape: in a hot loop, {@link #valSize()}, {@link #val(ValueLayout.OfInt, long)} and the
   * like read the value without one.
   *
   * @return the value, in the memory map
   */
  public MemorySegment val() {
    return Library.data(block.val);
  }

  /**
   * Returns the size of the current key, without creating a segment.
   *
   * @return size in bytes
   */
  public long keySize() {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    return block.key.get(JAVA_LONG, MV_SIZE);
  }

  /**
   * Reads a byte from the current key, without creating a segment.
   *
   * @param layout layout of the byte
   * @param offset offset in the key
   * @return the byte
   */
  public byte key(final ValueLayout.OfByte layout, final long offset) {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    return Raw.get(
        layout, block.key.get(JAVA_LONG, MV_DATA), block.key.get(JAVA_LONG, MV_SIZE), offset);
  }

  /**
   * Reads a short from the current key, without creating a segment. The layout gives the byte order
   * and alignment: use an <code>_UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the short
   * @param offset offset in the key
   * @return the short
   */
  public short key(final ValueLayout.OfShort layout, final long offset) {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    return Raw.get(
        layout, block.key.get(JAVA_LONG, MV_DATA), block.key.get(JAVA_LONG, MV_SIZE), offset);
  }

  /**
   * Reads a int from the current key, without creating a segment. The layout gives the byte order
   * and alignment: use an <code>_UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the int
   * @param offset offset in the key
   * @return the int
   */
  public int key(final ValueLayout.OfInt layout, final long offset) {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    return Raw.get(
        layout, block.key.get(JAVA_LONG, MV_DATA), block.key.get(JAVA_LONG, MV_SIZE), offset);
  }

  /**
   * Reads a long from the current key, without creating a segment. The layout gives the byte order
   * and alignment: use an <code>_UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the long
   * @param offset offset in the key
   * @return the long
   */
  public long key(final ValueLayout.OfLong layout, final long offset) {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    return Raw.get(
        layout, block.key.get(JAVA_LONG, MV_DATA), block.key.get(JAVA_LONG, MV_SIZE), offset);
  }

  /**
   * Copies the current key into a segment, without creating one for it.
   *
   * @param dst destination, with room for {@link #keySize()} bytes from <code>dstOffset</code>
   * @param dstOffset offset in the destination
   */
  public void copyKey(final MemorySegment dst, final long dstOffset) {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    Raw.copy(block.key.get(JAVA_LONG, MV_DATA), block.key.get(JAVA_LONG, MV_SIZE), dst, dstOffset);
  }

  /**
   * Copies the current key into an array, without creating a segment for it.
   *
   * @param dst destination, with room for {@link #keySize()} bytes from <code>dstOffset</code>
   * @param dstOffset offset in the destination
   */
  public void copyKey(final byte[] dst, final int dstOffset) {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    Raw.copy(block.key.get(JAVA_LONG, MV_DATA), block.key.get(JAVA_LONG, MV_SIZE), dst, dstOffset);
  }

  /**
   * Returns the size of the current value, without creating a segment.
   *
   * @return size in bytes
   */
  public long valSize() {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    return block.val.get(JAVA_LONG, MV_SIZE);
  }

  /**
   * Reads a byte from the current value, without creating a segment.
   *
   * @param layout layout of the byte
   * @param offset offset in the value
   * @return the byte
   */
  public byte val(final ValueLayout.OfByte layout, final long offset) {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    return Raw.get(
        layout, block.val.get(JAVA_LONG, MV_DATA), block.val.get(JAVA_LONG, MV_SIZE), offset);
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
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    return Raw.get(
        layout, block.val.get(JAVA_LONG, MV_DATA), block.val.get(JAVA_LONG, MV_SIZE), offset);
  }

  /**
   * Reads a int from the current value, without creating a segment. The layout gives the byte order
   * and alignment: use an <code>_UNALIGNED</code> layout unless the address is known to be aligned.
   *
   * @param layout layout of the int
   * @param offset offset in the value
   * @return the int
   */
  public int val(final ValueLayout.OfInt layout, final long offset) {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    return Raw.get(
        layout, block.val.get(JAVA_LONG, MV_DATA), block.val.get(JAVA_LONG, MV_SIZE), offset);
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
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    return Raw.get(
        layout, block.val.get(JAVA_LONG, MV_DATA), block.val.get(JAVA_LONG, MV_SIZE), offset);
  }

  /**
   * Copies the current value into a segment, without creating one for it.
   *
   * @param dst destination, with room for {@link #valSize()} bytes from <code>dstOffset</code>
   * @param dstOffset offset in the destination
   */
  public void copyVal(final MemorySegment dst, final long dstOffset) {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    Raw.copy(block.val.get(JAVA_LONG, MV_DATA), block.val.get(JAVA_LONG, MV_SIZE), dst, dstOffset);
  }

  /**
   * Copies the current value into an array, without creating a segment for it.
   *
   * @param dst destination, with room for {@link #valSize()} bytes from <code>dstOffset</code>
   * @param dstOffset offset in the destination
   */
  public void copyVal(final byte[] dst, final int dstOffset) {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    Raw.copy(block.val.get(JAVA_LONG, MV_DATA), block.val.get(JAVA_LONG, MV_SIZE), dst, dstOffset);
  }

  private void checkNotClosed() {
    if (closed) {
      throw new ClosedException();
    }
  }

  /** Cursor has already been closed. */
  public static final class ClosedException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public ClosedException() {
      super("Cursor has already been closed");
    }
  }

  /** Cursor stack too deep - internal error. */
  public static final class FullException extends LmdbNativeException {

    static final int MDB_CURSOR_FULL = -30_787;
    private static final long serialVersionUID = 1L;

    FullException() {
      super(MDB_CURSOR_FULL, "Cursor stack too deep - internal error");
    }
  }
}
