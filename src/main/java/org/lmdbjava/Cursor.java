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

import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.ref.Reference.reachabilityFence;
import static java.util.Objects.requireNonNull;
import static org.lmdbjava.Dbi.KeyExistsException.MDB_KEYEXIST;
import static org.lmdbjava.Dbi.KeyNotFoundException.MDB_NOTFOUND;
import static org.lmdbjava.Env.SHOULD_CHECK;
import static org.lmdbjava.Library.LIB;
import static org.lmdbjava.PutFlags.MDB_MULTIPLE;
import static org.lmdbjava.PutFlags.MDB_NODUPDATA;
import static org.lmdbjava.PutFlags.MDB_NOOVERWRITE;
import static org.lmdbjava.PutFlags.MDB_RESERVE;
import static org.lmdbjava.ResultCodeMapper.checkRc;
import static org.lmdbjava.SeekOp.MDB_FIRST;
import static org.lmdbjava.SeekOp.MDB_LAST;
import static org.lmdbjava.SeekOp.MDB_NEXT;
import static org.lmdbjava.SeekOp.MDB_PREV;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

/**
 * A cursor handle for iterating through the key-value pairs of a {@link Dbi}.
 *
 * <p>A cursor belongs to a {@link Txn}. LMDB frees a read-write transaction's cursors when it
 * commits or aborts, so {@link #close()} is optional for them, and may be called after the
 * transaction ends. A read-only transaction's cursors must always be closed, which may be at any
 * time, and may be moved to another read-only transaction with {@link #renew(Txn)}. Closing every
 * cursor, for example with try-with-resources, is good practice.
 */
public final class Cursor implements AutoCloseable {

  private boolean closed;
  private final MdbVal kv;
  // Held directly, as C2 reloads fields after every native call.
  private final MemorySegment ptrKey;
  private final MemorySegment ptrVal;
  // Read once, as a MdbVal's MDB_vals never move.
  private final long ptrKeyAddress;
  private final long ptrValAddress;
  // 0 once a read-only transaction has ended and freed the native cursor with it.
  private long ptrCursor;
  private final int dbi;
  // Links in the list of a read-only transaction's open cursors.
  Cursor nextInTxn;
  Cursor prevInTxn;
  private Txn txn;
  // Set when its transaction is reset, until the cursor is renewed.
  private boolean renewRequired;
  private final Env env;
  // Whether the database was opened with MDB_INTEGERKEY, for the long key overloads.
  private final boolean integerKey;

  Cursor(final long ptr, final int dbi, final Txn txn, final Env env, final boolean integerKey) {
    requireNonNull(txn);
    this.ptrCursor = ptr;
    this.dbi = dbi;
    this.txn = txn;
    this.kv = txn.newKeyVal();
    this.ptrKey = kv.pointerKey();
    this.ptrVal = kv.pointerVal();
    this.ptrKeyAddress = ptrKey.address();
    this.ptrValAddress = ptrVal.address();
    this.env = env;
    this.integerKey = integerKey;
    if (txn.isReadOnly()) {
      txn.attach(this);
    }
  }

  /**
   * Close a cursor handle.
   *
   * <p>The cursor handle will be freed and must not be used again after this call. A cursor may be
   * closed after its transaction has ended, which freed a write cursor already, and a read-only
   * cursor also after its {@link Env} has closed.
   */
  @Override
  public void close() {
    if (closed) {
      return;
    }
    if (txn.isReadOnly()) {
      // Once the transaction has ended the native cursor was freed with it, as LMDB 1.x reads the
      // transaction when freeing a cursor
      if (ptrCursor != 0) {
        txn.detach(this);
        LIB.mdb_cursor_close(ptrCursor);
        ptrCursor = 0;
      }
    } else {
      if (SHOULD_CHECK) {
        env.checkNotClosed();
      }
      // LMDB frees a write cursor when its transaction ends, and try-with-resources closes the
      // cursor after the commit, so only a cursor whose transaction is still live is closed here
      if (txn.getState() == Txn.State.READY) {
        LIB.mdb_cursor_close(ptrCursor);
      }
    }
    closed = true;
    kv.close();
  }

  /**
   * Return count of duplicates for current key.
   *
   * <p>This call is only valid on databases that support sorted duplicate data items {@link
   * DbiFlags#MDB_DUPSORT}.
   *
   * @return count of duplicates for current key
   */
  public long count() {
    if (SHOULD_CHECK) {
      checkUsable();
    }
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment count = arena.allocate(JAVA_LONG);
      checkRc(LIB.mdb_cursor_count(ptrCursor, count));
      return count.get(JAVA_LONG, 0);
    }
  }

  /**
   * Delete current key/data pair.
   *
   * <p>This function deletes the key/data pair to which the cursor refers.
   */
  public void delete() {
    delete(PutFlagSet.empty());
  }

  /**
   * Delete current key/data pair.
   *
   * <p>This function deletes the key/data pair to which the cursor refers.
   *
   * @param flags flags (either null or {@link PutFlags#MDB_NODUPDATA})
   */
  public void delete(final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      checkUsable();
      txn.checkWritesAllowed();
    }
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.empty();
    checkRc(LIB.mdb_cursor_del(ptrCursor, putFlagSet.mask()));
  }

  /**
   * Position at first key/data item.
   *
   * @return false if requested position not found
   */
  public boolean first() {
    return seek(MDB_FIRST);
  }

  /**
   * Position at a key and value, in a {@link DbiFlags#MDB_DUPSORT} database.
   *
   * @param key to search for
   * @param data to search for
   * @param op options for this operation
   * @return false if key not found
   */
  public boolean get(final MemorySegment key, final MemorySegment data, final GetBothOp op) {
    if (SHOULD_CHECK) {
      requireNonNull(key);
      requireNonNull(op);
      checkUsable();
    }
    kv.in(key, data);

    final int rc = LIB.mdb_cursor_get(ptrCursor, ptrKeyAddress, ptrValAddress, op.code());
    reachabilityFence(kv);

    if (rc == MDB_NOTFOUND) {
      return false;
    }

    checkRc(rc);
    keyFromLmdb(key);
    reachabilityFence(key);
    reachabilityFence(data);
    return true;
  }

  /**
   * Reposition the key/value buffers based on the passed key and operation.
   *
   * @param key to search for
   * @param op options for this operation
   * @return false if key not found
   */
  public boolean get(final MemorySegment key, final GetOp op) {
    if (SHOULD_CHECK) {
      requireNonNull(key);
      requireNonNull(op);
      checkUsable();
    }
    kv.keyIn(key);

    // MDB_SET leaves the key as given, while MDB_SET_KEY returns LMDB's stored key.
    final int code = op == GetOp.MDB_SET ? GetOp.MDB_SET_KEY.code() : op.code();
    final int rc = LIB.mdb_cursor_get(ptrCursor, ptrKeyAddress, ptrValAddress, code);
    reachabilityFence(kv);

    if (rc == MDB_NOTFOUND) {
      return false;
    }

    checkRc(rc);
    reachabilityFence(key);
    return true;
  }

  /**
   * Reposition the key/value buffers based on the passed native-order long key and operation, as
   * {@link #get(MemorySegment, GetOp)}.
   *
   * @param key to search for
   * @param op options for this operation
   * @return false if key not found
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}
   */
  public boolean get(final long key, final GetOp op) {
    if (SHOULD_CHECK) {
      requireNonNull(op);
      checkUsable();
    }
    MemorySegmentDbi.checkIntegerKey(integerKey);
    kv.keyIn(key);

    // MDB_SET leaves the key as given, while MDB_SET_KEY returns LMDB's stored key.
    final int code = op == GetOp.MDB_SET ? GetOp.MDB_SET_KEY.code() : op.code();
    final int rc = LIB.mdb_cursor_get(ptrCursor, ptrKeyAddress, ptrValAddress, code);
    reachabilityFence(kv);

    if (rc == MDB_NOTFOUND) {
      return false;
    }

    checkRc(rc);
    return true;
  }

  /**
   * Reposition the key/value buffers based on the passed native-order int key and operation, as
   * {@link #get(MemorySegment, GetOp)}.
   *
   * @param key to search for
   * @param op options for this operation
   * @return false if key not found
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}
   */
  public boolean get(final int key, final GetOp op) {
    if (SHOULD_CHECK) {
      requireNonNull(op);
      checkUsable();
    }
    MemorySegmentDbi.checkIntegerKey(integerKey);
    kv.keyIn(key);

    // MDB_SET leaves the key as given, while MDB_SET_KEY returns LMDB's stored key.
    final int code = op == GetOp.MDB_SET ? GetOp.MDB_SET_KEY.code() : op.code();
    final int rc = LIB.mdb_cursor_get(ptrCursor, ptrKeyAddress, ptrValAddress, code);
    reachabilityFence(kv);

    if (rc == MDB_NOTFOUND) {
      return false;
    }

    checkRc(rc);
    return true;
  }

  /**
   * Reads the key as a native-order long.
   *
   * @return the key that the cursor is located at
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}, or if the stored key is not exactly {@link Long#BYTES} long
   */
  public long keyAsLong() {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    MemorySegmentDbi.checkIntegerKey(integerKey);
    return kv.keyOutLong();
  }

  /**
   * Reads the key as a native-order int.
   *
   * @return the key that the cursor is located at
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}, or if the stored key is not exactly {@link Integer#BYTES} long
   */
  public int keyAsInt() {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    MemorySegmentDbi.checkIntegerKey(integerKey);
    return kv.keyOutInt();
  }

  /**
   * Obtain the key.
   *
   * @return the key that the cursor is located at.
   */
  public MemorySegment key() {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    return Segments.out(ptrKey, txn.scope());
  }

  MdbVal keyVal() {
    return kv;
  }

  /**
   * Position at last key/data item.
   *
   * @return false if requested position not found
   */
  public boolean last() {
    return seek(MDB_LAST);
  }

  /**
   * Position at next data item.
   *
   * @return false if requested position not found
   */
  public boolean next() {
    return seek(MDB_NEXT);
  }

  /**
   * Position at previous data item.
   *
   * @return false if requested position not found
   */
  public boolean prev() {
    return seek(MDB_PREV);
  }

  /**
   * Store by cursor.
   *
   * <p>This function stores key/data pairs into the database.
   *
   * @param key key to store
   * @param val data to store
   * @return true if the value was put, false if MDB_NOOVERWRITE or MDB_NODUPDATA were set and the
   *     key/value existed already.
   */
  public boolean put(final MemorySegment key, final MemorySegment val) {
    return put(key, val, PutFlagSet.empty());
  }

  /**
   * Store by cursor.
   *
   * <p>This function stores key/data pairs into the database.
   *
   * <p>With {@link PutFlags#MDB_APPEND}, LMDB reports a key that is not greater than the last key
   * in the same way as an existing key. When {@link PutFlags#MDB_NOOVERWRITE} or {@link
   * PutFlags#MDB_NODUPDATA} is also set, false may therefore mean the key was out of order and
   * nothing was stored.
   *
   * @param key key to store
   * @param val data to store
   * @param flags options for this operation (may be null)
   * @return true if the value was put, false if MDB_NOOVERWRITE or MDB_NODUPDATA were set and the
   *     key/value existed already.
   */
  public boolean put(final MemorySegment key, final MemorySegment val, final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      requireNonNull(key);
      requireNonNull(val);
      checkUsable();
      txn.checkWritesAllowed();
      if (flags != null && flags.isSet(MDB_MULTIPLE)) {
        throw new IllegalArgumentException("Use putMultiple for " + MDB_MULTIPLE);
      }
      if (flags != null && flags.isSet(MDB_RESERVE)) {
        throw new IllegalArgumentException("Use reserve for " + MDB_RESERVE);
      }
    }
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.empty();
    kv.in(key, val);
    final int rc = LIB.mdb_cursor_put(ptrCursor, ptrKeyAddress, ptrValAddress, putFlagSet.mask());
    reachabilityFence(kv);
    if (rc == MDB_KEYEXIST) {
      if (!putFlagSet.isSet(MDB_NOOVERWRITE) && !putFlagSet.isSet(MDB_NODUPDATA)) {
        checkRc(rc);
      }
      return false;
    }
    checkRc(rc);
    keyFromLmdb(key);
    reachabilityFence(key);
    reachabilityFence(val);
    return true;
  }

  /**
   * Store by cursor, as {@link #put(MemorySegment, MemorySegment)}, with a native-order long key.
   *
   * @param key key to store
   * @param val data to store
   * @return true if the value was put, false if MDB_NOOVERWRITE or MDB_NODUPDATA were set and the
   *     key/value existed already.
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}
   */
  public boolean put(final long key, final MemorySegment val) {
    return put(key, val, PutFlagSet.empty());
  }

  /**
   * Store by cursor, as {@link #put(MemorySegment, MemorySegment, PutFlagSet)}, with a native-order
   * long key.
   *
   * @param key key to store
   * @param val data to store
   * @param flags options for this operation (may be null)
   * @return true if the value was put, false if MDB_NOOVERWRITE or MDB_NODUPDATA were set and the
   *     key/value existed already.
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}
   */
  public boolean put(final long key, final MemorySegment val, final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      requireNonNull(val);
      checkUsable();
      txn.checkWritesAllowed();
      if (flags != null && flags.isSet(MDB_MULTIPLE)) {
        throw new IllegalArgumentException("Use putMultiple for " + MDB_MULTIPLE);
      }
      if (flags != null && flags.isSet(MDB_RESERVE)) {
        throw new IllegalArgumentException("Use reserve for " + MDB_RESERVE);
      }
    }
    MemorySegmentDbi.checkIntegerKey(integerKey);
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.empty();
    kv.keyIn(key);
    kv.valIn(val);
    final int rc = LIB.mdb_cursor_put(ptrCursor, ptrKeyAddress, ptrValAddress, putFlagSet.mask());
    reachabilityFence(kv);
    if (rc == MDB_KEYEXIST) {
      if (!putFlagSet.isSet(MDB_NOOVERWRITE) && !putFlagSet.isSet(MDB_NODUPDATA)) {
        checkRc(rc);
      }
      return false;
    }
    checkRc(rc);
    reachabilityFence(val);
    return true;
  }

  /**
   * Store by cursor, as {@link #put(MemorySegment, MemorySegment)}, with a native-order int key.
   *
   * @param key key to store
   * @param val data to store
   * @return true if the value was put, false if MDB_NOOVERWRITE or MDB_NODUPDATA were set and the
   *     key/value existed already.
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}
   */
  public boolean put(final int key, final MemorySegment val) {
    return put(key, val, PutFlagSet.empty());
  }

  /**
   * Store by cursor, as {@link #put(MemorySegment, MemorySegment, PutFlagSet)}, with a native-order
   * int key.
   *
   * @param key key to store
   * @param val data to store
   * @param flags options for this operation (may be null)
   * @return true if the value was put, false if MDB_NOOVERWRITE or MDB_NODUPDATA were set and the
   *     key/value existed already.
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}
   */
  public boolean put(final int key, final MemorySegment val, final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      requireNonNull(val);
      checkUsable();
      txn.checkWritesAllowed();
      if (flags != null && flags.isSet(MDB_MULTIPLE)) {
        throw new IllegalArgumentException("Use putMultiple for " + MDB_MULTIPLE);
      }
      if (flags != null && flags.isSet(MDB_RESERVE)) {
        throw new IllegalArgumentException("Use reserve for " + MDB_RESERVE);
      }
    }
    MemorySegmentDbi.checkIntegerKey(integerKey);
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.empty();
    kv.keyIn(key);
    kv.valIn(val);
    final int rc = LIB.mdb_cursor_put(ptrCursor, ptrKeyAddress, ptrValAddress, putFlagSet.mask());
    reachabilityFence(kv);
    if (rc == MDB_KEYEXIST) {
      if (!putFlagSet.isSet(MDB_NOOVERWRITE) && !putFlagSet.isSet(MDB_NODUPDATA)) {
        checkRc(rc);
      }
      return false;
    }
    checkRc(rc);
    reachabilityFence(val);
    return true;
  }

  /**
   * Put multiple values into the database in one <code>MDB_MULTIPLE</code> operation.
   *
   * <p>The database must have been opened with {@link DbiFlags#MDB_DUPFIXED}. The buffer must
   * contain fixed-sized values to be inserted. The size of each element is calculated from the
   * buffer's size divided by the given element count. For example, to populate 10 X 4 byte integers
   * at once, present a buffer of 40 bytes and specify the element as 10. With checks enabled, a
   * count that is not positive or does not divide the buffer's size throws {@link
   * IllegalArgumentException}. Without them the remainder is silently dropped, and a count that is
   * not positive is undefined.
   *
   * @param key key to store in the database (not null)
   * @param val value to store in the database (not null)
   * @param elements number of elements contained in the passed value buffer
   */
  public void putMultiple(final MemorySegment key, final MemorySegment val, final int elements) {
    putMultiple(key, val, elements, PutFlagSet.empty());
  }

  /**
   * Put multiple values into the database in one <code>MDB_MULTIPLE</code> operation.
   *
   * <p>The database must have been opened with {@link DbiFlags#MDB_DUPFIXED}. The buffer must
   * contain fixed-sized values to be inserted. The size of each element is calculated from the
   * buffer's size divided by the given element count. For example, to populate 10 X 4 byte integers
   * at once, present a buffer of 40 bytes and specify the element as 10. With checks enabled, a
   * count that is not positive or does not divide the buffer's size throws {@link
   * IllegalArgumentException}. Without them the remainder is silently dropped, and a count that is
   * not positive is undefined.
   *
   * @param key key to store in the database (not null)
   * @param val value to store in the database (not null)
   * @param elements number of elements contained in the passed value buffer
   * @param flags options for operation, either a {@link PutFlagSet} or a single {@link PutFlags}
   *     (may be null for none). {@link PutFlags#MDB_MULTIPLE} is added to them.
   */
  public void putMultiple(
      final MemorySegment key,
      final MemorySegment val,
      final int elements,
      final PutFlagSet flags) {
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.empty();
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(key);
      requireNonNull(val);
      checkUsable();
      txn.checkWritesAllowed();
      if (elements <= 0 || val.byteSize() % elements != 0) {
        throw new IllegalArgumentException(
            val.byteSize() + " bytes are not " + elements + " elements of equal size");
      }
    }

    final MdbVal txnKv = txn.kv();
    final MemorySegment dataPtr = txnKv.inMulti(key, val, elements);
    final int rc =
        LIB.mdb_cursor_put(
            ptrCursor,
            txnKv.pointerKey().address(),
            dataPtr.address(),
            putFlagSet.maskWith(MDB_MULTIPLE));
    reachabilityFence(txnKv);
    checkRc(rc);
    reachabilityFence(key);
    reachabilityFence(val);
  }

  /**
   * Renew a cursor handle.
   *
   * <p>A cursor is associated with a specific transaction and database. Cursors that are only used
   * in read-only transactions may be re-used, to avoid unnecessary malloc/free overhead. The cursor
   * may be associated with a new read-only transaction, and referencing the same database handle as
   * it was created with. This may be done whether the previous transaction is live or dead.
   *
   * @param newTxn transaction handle
   */
  public void renew(final Txn newTxn) {
    if (SHOULD_CHECK) {
      requireNonNull(newTxn);
      env.checkNotClosed();
      checkNotClosed();
      this.txn.checkReadOnly(); // existing
      newTxn.checkReadOnly();
      newTxn.checkReady();
      newTxn.checkEnv(env);
    }
    if (ptrCursor == 0) {
      final MemorySegment cursorPtr = newTxn.kv().pointerHandle();
      checkRc(LIB.mdb_cursor_open(newTxn.pointer(), dbi, cursorPtr.address()));
      reachabilityFence(cursorPtr);
      ptrCursor = cursorPtr.get(JAVA_LONG, 0);
    } else {
      checkRc(LIB.mdb_cursor_renew(newTxn.pointer(), ptrCursor));
      txn.detach(this);
    }
    newTxn.attach(this);
    this.txn = newTxn;
    renewRequired = false;
  }

  /**
   * Reserve space for data of the given size, but don't copy the given val. Instead, return a
   * pointer to the reserved space, which the caller can fill in later - before the next update
   * operation or the transaction ends. This saves an extra {@code memcpy} if the data is being
   * generated later. LMDB does nothing else with this memory, the caller is expected to modify all
   * the space requested.
   *
   * <p>This flag must not be specified if the database was opened with MDB_DUPSORT
   *
   * @param key key to store in the database (not null)
   * @param size size of the value to be stored in the database
   * @return a buffer that can be used to modify the value
   */
  public MemorySegment reserve(final MemorySegment key, final int size) {
    return reserve(key, size, PutFlagSet.empty());
  }

  /**
   * Reserve space for data of the given size, but don't copy the given val. Instead, return a
   * pointer to the reserved space, which the caller can fill in later - before the next update
   * operation or the transaction ends. This saves an extra memcpy if the data is being generated
   * later. LMDB does nothing else with this memory, the caller is expected to modify all the space
   * requested.
   *
   * <p>This flag must not be specified if the database was opened with MDB_DUPSORT
   *
   * @param key key to store in the database (not null)
   * @param size size of the value to be stored in the database
   * @param flags options for this operation (may be null)
   * @return a buffer that can be used to modify the value
   */
  public MemorySegment reserve(final MemorySegment key, final int size, final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      requireNonNull(key);
      checkUsable();
      txn.checkWritesAllowed();
    }
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.empty();
    kv.keyIn(key);
    kv.valIn(size);
    final int flagsMask = putFlagSet.maskWith(MDB_RESERVE);
    final int rc = LIB.mdb_cursor_put(ptrCursor, ptrKeyAddress, ptrValAddress, flagsMask);
    reachabilityFence(kv);
    checkRc(rc);
    keyFromLmdb(key);
    reachabilityFence(key);
    return Segments.writable(ptrVal, txn.scope());
  }

  /**
   * Points the key {@code MDB_val} at LMDB's stored key after a call that left it on a heap key's
   * scratch copy, which the next heap key would overwrite or free.
   */
  private void keyFromLmdb(final MemorySegment key) {
    if (!key.isNative()) {
      checkRc(
          LIB.mdb_cursor_get(
              ptrCursor, ptrKeyAddress, ptrValAddress, SeekOp.MDB_GET_CURRENT.code()));
      reachabilityFence(kv);
    }
  }

  /**
   * Reposition the key/value buffers based on the passed operation.
   *
   * @param op options for this operation
   * @return false if requested position not found
   */
  public boolean seek(final SeekOp op) {
    if (SHOULD_CHECK) {
      requireNonNull(op);
      checkUsable();
    }

    final int rc = LIB.mdb_cursor_get(ptrCursor, ptrKeyAddress, ptrValAddress, op.code());
    reachabilityFence(kv);

    if (rc == MDB_NOTFOUND) {
      return false;
    }

    checkRc(rc);
    return true;
  }

  /**
   * Obtain the value.
   *
   * @return the value that the cursor is located at.
   */
  public MemorySegment val() {
    if (SHOULD_CHECK) {
      checkNotClosed();
    }
    return Segments.out(ptrVal, txn.scope());
  }

  /** Checks the Env, this cursor and its transaction are all usable, and the cursor is current. */
  void checkUsable() {
    env.checkNotClosed();
    checkNotClosed();
    txn.checkReady();
    checkRenewed();
  }

  // LMDB requires a cursor to be renewed after its transaction is reset, before any other use.
  private void checkRenewed() {
    if (renewRequired) {
      throw new RenewRequiredException();
    }
  }

  /** Called as its transaction is reset: what the cursor last read is no longer readable. */
  void requireRenew() {
    renewRequired = true;
    kv.clearPointers();
  }

  void checkNotClosed() {
    if (closed) {
      throw new ClosedException();
    }
  }

  /** Cursor was not renewed after its transaction was reset. */
  public static final class RenewRequiredException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public RenewRequiredException() {
      super("Cursor must be renewed after its transaction is reset");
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

  long pointer() {
    return ptrCursor;
  }

  /** Frees the native cursor while its read-only transaction is still allocated. */
  void freeWithTxn() {
    LIB.mdb_cursor_close(ptrCursor);
    ptrCursor = 0;
  }
}
