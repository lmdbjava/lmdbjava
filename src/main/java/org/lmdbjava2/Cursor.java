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
import java.lang.ref.Reference;
import org.lmdbjava2.internal.Library;
import org.lmdbjava2.internal.SlotPool;

/**
 * A cursor over a database, opened with {@link Dbi#openCursor(Txn)}.
 *
 * <p>A cursor borrows a block of native slots from its environment's pool while it is open, and
 * gives it back in {@link #close()}. Always close a cursor.
 *
 * <p>As an {@link Entry}, a cursor reads what its last call left in its slots. After a move or get
 * that is the entry at its position, in the memory map. After a write it is what that call passed
 * or LMDB returned: the caller's key after a put or reserve, the reserved space after a reserve,
 * and after {@link #putMultiple} the caller's values. Move the cursor to read what is stored.
 */
public final class Cursor extends Entry implements AutoCloseable {

  // LMDB 0.9 frees a read-only cursor without touching its ended transaction; 1.x does not
  private static final boolean LATE_CLOSE_IS_SAFE = Meta.version().major == 0;

  private boolean closed;
  private final boolean critical;
  private final SlotPool.Block block;
  private Reserved reserved;
  private final long ptrCursor;
  private final int dbi;
  private Txn txn;
  private final Env env;

  private Cursor(
      final long ptr,
      final int dbi,
      final Txn txn,
      final Env env,
      final SlotPool.Block block,
      final boolean critical) {
    this.critical = critical;
    this.ptrCursor = ptr;
    this.dbi = dbi;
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
    return new Cursor(block.out.get(JAVA_LONG, 0), dbi, txn, env, block, critical);
  }

  /**
   * Closes this cursor and gives its slots back. Closing it again does nothing.
   *
   * <p>A read-write transaction's cursor may be closed before or after the transaction ends. A
   * read-only transaction's cursor must be closed before the transaction commits or is closed,
   * though it may be closed while the transaction is reset. LMDB 0.9 allows a later close, but LMDB
   * 1.x then reads the freed transaction (ITS#10791), so on every version a later close throws
   * {@link TxnEndedException}. The cursor is then closed; with LMDB 1.x its small native allocation
   * is not freed.
   *
   * @throws TxnEndedException if this is a read-only cursor whose transaction has ended
   */
  @Override
  public void close() {
    if (closed) {
      return;
    }
    if (txn.isReadOnly()) {
      final Txn.State state = txn.getState();
      if (state == Txn.State.DONE || state == Txn.State.RELEASED) {
        // LMDB freed the transaction, and LMDB 1.x reads it in mdb_cursor_close (ITS#10791)
        if (LATE_CLOSE_IS_SAFE) {
          Library.mdb_cursor_close(ptrCursor);
        }
        closed = true;
        env.slots().give(block);
        throw new TxnEndedException();
      }
    } else {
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
   * @param flags flags
   */
  public void delete(final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      requireNonNull(flags);
      env.checkNotClosed();
      checkNotClosed();
      txn.checkReady();
      txn.checkWritesAllowed();
    }
    checkRc(Library.mdb_cursor_del(ptrCursor, flags.getMask()));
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

  /** The handle of the database this cursor is on. */
  int dbi() {
    return dbi;
  }

  /** The transaction this cursor is in. */
  Txn txn() {
    return txn;
  }

  /** Whether this cursor's reads use the critical bindings. */
  boolean critical() {
    return critical;
  }

  @Override
  long keyAddress() {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    return block.key.get(JAVA_LONG, MV_DATA);
  }

  @Override
  long keyLength() {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    return block.key.get(JAVA_LONG, MV_SIZE);
  }

  @Override
  long valAddress() {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    return block.val.get(JAVA_LONG, MV_DATA);
  }

  @Override
  long valLength() {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    return block.val.get(JAVA_LONG, MV_SIZE);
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
   * LMDB reports an out-of-order <code>MDB_APPEND</code> or <code>MDB_APPENDDUP</code> as an
   * existing key, so combined with either flag, false can also mean the key or value was not in
   * order.
   *
   * @param key key
   * @param val value
   * @param flags put flags; not <code>MDB_MULTIPLE</code> or <code>
   *     MDB_RESERVE</code>
   * @return true if stored
   */
  public boolean put(final MemorySegment key, final MemorySegment val, final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      requireNonNull(flags);
      requireNonNull(key);
      requireNonNull(val);
      env.checkNotClosed();
      checkNotClosed();
      txn.checkReady();
      txn.checkWritesAllowed();
      if (flags.isSet(MDB_MULTIPLE)) {
        throw new IllegalArgumentException("Use putMultiple for " + MDB_MULTIPLE);
      }
      if (flags.isSet(MDB_RESERVE)) {
        throw new IllegalArgumentException("Use reserve for " + MDB_RESERVE);
      }
    }
    in(block.key, key);
    in(block.val, val);
    final int rc = Library.mdb_cursor_put(ptrCursor, block.key, block.val, flags.getMask());
    Reference.reachabilityFence(key);
    Reference.reachabilityFence(val);
    if (rc == MDB_KEYEXIST) {
      if (!flags.isSet(MDB_NOOVERWRITE) && !flags.isSet(MDB_NODUPDATA)) {
        checkRc(rc);
      }
      return false;
    }
    checkRc(rc);
    return true;
  }

  /**
   * Stores several fixed-size values of a key at once, in a <code>MDB_DUPFIXED</code> database.
   *
   * @param key key
   * @param vals the values, end to end, of at least <code>elementSize * count</code> bytes
   * @param elementSize bytes in each value
   * @param count number of values
   * @return the number of values stored
   */
  public int putMultiple(
      final MemorySegment key, final MemorySegment vals, final long elementSize, final int count) {
    return putMultiple(key, vals, elementSize, count, PutFlagSet.EMPTY);
  }

  /**
   * Stores several fixed-size values of a key at once, in a <code>MDB_DUPFIXED</code> database.
   *
   * @param key key
   * @param vals the values, end to end, of at least <code>elementSize * count</code> bytes
   * @param elementSize bytes in each value
   * @param count number of values
   * @param flags put flags; not <code>MDB_RESERVE</code>; <code>MDB_MULTIPLE
   *     </code> is added
   * @return the number of values stored
   */
  public int putMultiple(
      final MemorySegment key,
      final MemorySegment vals,
      final long elementSize,
      final int count,
      final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      requireNonNull(flags);
      requireNonNull(key);
      requireNonNull(vals);
      env.checkNotClosed();
      checkNotClosed();
      txn.checkReady();
      txn.checkWritesAllowed();
      // Divide rather than multiply, which could overflow
      if (elementSize <= 0 || count <= 0 || elementSize > vals.byteSize() / count) {
        throw new IllegalArgumentException(
            count + " values of " + elementSize + " bytes do not fit " + vals.byteSize());
      }
      if (flags.isSet(MDB_RESERVE)) {
        throw new IllegalArgumentException(MDB_RESERVE + " cannot store several values");
      }
    }
    in(block.key, key);
    // The first MDB_val holds one element's size and the data; the second the element count,
    // which LMDB sets to the number stored
    block.val.set(JAVA_LONG, MV_SIZE, elementSize);
    block.val.set(ADDRESS, MV_DATA, vals);
    block.vals.set(JAVA_LONG, MDB_VAL.byteSize() + MV_SIZE, count);
    final int rc =
        Library.mdb_cursor_put(ptrCursor, block.key, block.vals, flags.getMaskWith(MDB_MULTIPLE));
    Reference.reachabilityFence(key);
    Reference.reachabilityFence(vals);
    checkRc(rc);
    return (int) block.vals.get(JAVA_LONG, MDB_VAL.byteSize() + MV_SIZE);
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
   * Reserves space for a value, written through the {@link Reserved} returned before the
   * transaction's next write.
   *
   * @param key key
   * @param size bytes to reserve
   * @return the reserved space: this cursor's holder, reused by its next reserve
   */
  public Reserved reserve(final MemorySegment key, final long size) {
    return reserve(key, size, PutFlagSet.EMPTY);
  }

  /**
   * Reserves space for a value, written through the {@link Reserved} returned before the
   * transaction's next write.
   *
   * @param key key
   * @param size bytes to reserve
   * @param flags put flags; not <code>MDB_MULTIPLE</code>; <code>MDB_RESERVE
   *     </code> is added
   * @return the reserved space: this cursor's holder, reused by its next reserve
   */
  public Reserved reserve(final MemorySegment key, final long size, final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      requireNonNull(flags);
      requireNonNull(key);
      env.checkNotClosed();
      checkNotClosed();
      txn.checkReady();
      txn.checkWritesAllowed();
      if (size < 0) {
        throw new IllegalArgumentException("Negative size " + size);
      }
      if (flags.isSet(MDB_MULTIPLE)) {
        throw new IllegalArgumentException("Use putMultiple for " + MDB_MULTIPLE);
      }
    }
    in(block.key, key);
    block.val.set(JAVA_LONG, MV_SIZE, size);
    block.val.set(JAVA_LONG, MV_DATA, 0L);
    final int rc =
        Library.mdb_cursor_put(ptrCursor, block.key, block.val, flags.getMaskWith(MDB_RESERVE));
    Reference.reachabilityFence(key);
    checkRc(rc);
    Reserved r = reserved;
    if (r == null) {
      r = new Reserved();
      reserved = r;
    }
    return r.at(block.val.get(JAVA_LONG, MV_DATA), size);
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

  /**
   * A read-only cursor was closed after its transaction committed or was closed, which LMDB 1.x
   * cannot do safely (ITS#10791). Close read-only cursors, and the iterables that hold them, before
   * their transaction.
   */
  public static final class TxnEndedException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public TxnEndedException() {
      super("A read-only Cursor must be closed before its Txn commits or closes (ITS#10791)");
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
