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
import static org.lmdbjava2.Env.SHOULD_CHECK;
import static org.lmdbjava2.ResultCodeMapper.checkRc;
import static org.lmdbjava2.Txn.State.DONE;
import static org.lmdbjava2.Txn.State.READY;
import static org.lmdbjava2.Txn.State.RELEASED;
import static org.lmdbjava2.Txn.State.RESET;
import static org.lmdbjava2.TxnFlags.MDB_RDONLY_TXN;
import static org.lmdbjava2.internal.Library.MV_DATA;
import static org.lmdbjava2.internal.Library.MV_SIZE;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.lmdbjava2.internal.Library;
import org.lmdbjava2.internal.Raw;
import org.lmdbjava2.internal.SlotPool;

/**
 * An LMDB transaction.
 *
 * <p>A transaction borrows a block of native slots from its environment's pool while it is open,
 * and gives it back in {@link #close()}. Always close a transaction, as with try-with-resources.
 */
public final class Txn implements AutoCloseable, Entry {

  // Null once the transaction has ended and given the block back
  private SlotPool.Block block;
  private final Txn parent;
  private final long ptr;
  private final boolean readOnly;
  private final Env env;
  private Txn child;
  private State state;
  private TxnCounter.Stripe stripe;
  // Names of databases first opened in this transaction, as Env.registerDbi recorded them: LMDB
  // closes their handles if this transaction aborts or resets. Null until a database is opened.
  private List<String> openedDbis;

  Txn(final Env env, final Txn parent, final TxnFlagSet flags) {
    if (SHOULD_CHECK) {
      Objects.requireNonNull(flags);
    }
    this.readOnly = flags.isSet(MDB_RDONLY_TXN);
    if (env.isReadOnly() && !this.readOnly) {
      throw new EnvIsReadOnly();
    }
    this.env = env;
    this.parent = parent;
    if (parent != null) {
      parent.checkReady();
      if (parent.env != env || parent.isReadOnly() != this.readOnly) {
        throw new IncompatibleParent();
      }
    }
    if (SHOULD_CHECK) {
      stripe = env.txnCounter().acquire();
    }
    final long txnParentPtr = parent == null ? 0L : parent.ptr;
    SlotPool.Block taken = null;
    try {
      taken = env.slots().take();
      checkRc(Library.mdb_txn_begin(env.pointer(), txnParentPtr, flags.getMask(), taken.out));
    } catch (final RuntimeException | Error e) {
      if (taken != null) {
        env.slots().give(taken);
      }
      release();
      throw e;
    }
    this.block = taken;
    ptr = block.out.get(JAVA_LONG, 0);
    if (parent != null) {
      parent.child = this;
    }
    state = READY;
  }

  /** Aborts this transaction, discarding its writes. */
  public void abort() {
    if (SHOULD_CHECK) {
      env.checkNotClosed();
    }
    checkReady();
    end();
    Library.mdb_txn_abort(ptr);
    forgetOpenedDbis();
    release();
  }

  /**
   * Closes this transaction, aborting it if it is still ready or reset, and gives its slots back.
   * Closing it again does nothing.
   */
  @Override
  public void close() {
    if (state == RELEASED) {
      return;
    }
    if (SHOULD_CHECK && state != DONE) {
      env.checkNotClosed();
    }
    if (state == READY || state == RESET) {
      end();
      Library.mdb_txn_abort(ptr);
      forgetOpenedDbis();
    }
    state = RELEASED;
    giveBack();
    release();
  }

  /** Commits this transaction. */
  public void commit() {
    if (SHOULD_CHECK) {
      env.checkNotClosed();
    }
    checkReady();
    end();
    try {
      final int rc = Library.mdb_txn_commit(ptr);
      if (rc != 0) {
        // A failed commit aborts, so LMDB closes the handles opened here
        forgetOpenedDbis();
      } else if (openedDbis != null) {
        if (parent == null) {
          openedDbis = null;
        } else {
          // A child's handles become its parent's, and close if the parent aborts
          parent.openedDbis(openedDbis);
          openedDbis = null;
        }
      }
      checkRc(rc);
    } finally {
      release();
    }
  }

  /**
   * Returns this transaction's id.
   *
   * @return the id
   */
  public long getId() {
    if (SHOULD_CHECK) {
      env.checkNotClosed();
      checkReady();
    }
    return Library.mdb_txn_id(ptr);
  }

  /**
   * Returns the parent transaction.
   *
   * @return the parent, or null for none
   */
  public Txn getParent() {
    return parent;
  }

  /**
   * Returns whether this is a read-only transaction.
   *
   * @return true if read-only
   */
  public boolean isReadOnly() {
    return readOnly;
  }

  /**
   * Returns the key slot's current value, as last written by a call through this transaction.
   *
   * @return a segment over the key, valid as values returned by this transaction are
   */
  public MemorySegment key() {
    if (SHOULD_CHECK) {
      checkReady();
    }
    return Library.data(block.key);
  }

  /** Renews a reset read-only transaction. */
  public void renew() {
    if (SHOULD_CHECK) {
      env.checkNotClosed();
    }
    if (state != RESET) {
      throw new NotResetException();
    }
    checkRc(Library.mdb_txn_renew(ptr));
    state = READY;
  }

  /** Resets a read-only transaction, releasing its snapshot until {@link #renew()}. */
  public void reset() {
    if (SHOULD_CHECK) {
      env.checkNotClosed();
    }
    checkReadOnly();
    if (state == RESET) {
      throw new ResetException();
    }
    checkReady();
    state = RESET;
    // LMDB closes handles opened in a read-only transaction when it resets
    forgetOpenedDbis();
    Library.mdb_txn_reset(ptr);
  }

  /**
   * Returns the value slot's current value, such as the existing value after a put with <code>
   * MDB_NOOVERWRITE</code> found the key, or the space a reserve made.
   *
   * @return a segment over the value, valid as values returned by this transaction are
   */
  public MemorySegment val() {
    if (SHOULD_CHECK) {
      checkReady();
    }
    return Library.data(block.val);
  }

  /**
   * Returns the size of the key slot's current key, without creating a segment.
   *
   * @return size in bytes
   */
  @Override
  public long keySize() {
    if (SHOULD_CHECK) {
      checkReady();
    }
    return block.key.get(JAVA_LONG, MV_SIZE);
  }

  /**
   * Reads a byte from the key slot's current key, without creating a segment.
   *
   * @param layout layout of the byte
   * @param offset offset in the key
   * @return the byte
   */
  @Override
  public byte key(final ValueLayout.OfByte layout, final long offset) {
    if (SHOULD_CHECK) {
      checkReady();
    }
    return Raw.get(
        layout, block.key.get(JAVA_LONG, MV_DATA), block.key.get(JAVA_LONG, MV_SIZE), offset);
  }

  /**
   * Reads a short from the key slot's current key, without creating a segment.
   *
   * @param layout layout of the short
   * @param offset offset in the key
   * @return the short
   */
  @Override
  public short key(final ValueLayout.OfShort layout, final long offset) {
    if (SHOULD_CHECK) {
      checkReady();
    }
    return Raw.get(
        layout, block.key.get(JAVA_LONG, MV_DATA), block.key.get(JAVA_LONG, MV_SIZE), offset);
  }

  /**
   * Reads a int from the key slot's current key, without creating a segment.
   *
   * @param layout layout of the int
   * @param offset offset in the key
   * @return the int
   */
  @Override
  public int key(final ValueLayout.OfInt layout, final long offset) {
    if (SHOULD_CHECK) {
      checkReady();
    }
    return Raw.get(
        layout, block.key.get(JAVA_LONG, MV_DATA), block.key.get(JAVA_LONG, MV_SIZE), offset);
  }

  /**
   * Reads a long from the key slot's current key, without creating a segment.
   *
   * @param layout layout of the long
   * @param offset offset in the key
   * @return the long
   */
  @Override
  public long key(final ValueLayout.OfLong layout, final long offset) {
    if (SHOULD_CHECK) {
      checkReady();
    }
    return Raw.get(
        layout, block.key.get(JAVA_LONG, MV_DATA), block.key.get(JAVA_LONG, MV_SIZE), offset);
  }

  /**
   * Copies the key slot's current key, without creating a segment for it.
   *
   * @param dst destination, with room for {@link #keySize()} bytes from <code>dstOffset</code>
   * @param dstOffset offset in the destination
   */
  @Override
  public void copyKey(final MemorySegment dst, final long dstOffset) {
    if (SHOULD_CHECK) {
      checkReady();
    }
    Raw.copy(block.key.get(JAVA_LONG, MV_DATA), block.key.get(JAVA_LONG, MV_SIZE), dst, dstOffset);
  }

  /**
   * Copies the key slot's current key, without creating a segment for it.
   *
   * @param dst destination, with room for {@link #keySize()} bytes from <code>dstOffset</code>
   * @param dstOffset offset in the destination
   */
  @Override
  public void copyKey(final byte[] dst, final int dstOffset) {
    if (SHOULD_CHECK) {
      checkReady();
    }
    Raw.copy(block.key.get(JAVA_LONG, MV_DATA), block.key.get(JAVA_LONG, MV_SIZE), dst, dstOffset);
  }

  /**
   * Returns the size of the value slot's current value, without creating a segment.
   *
   * @return size in bytes
   */
  @Override
  public long valSize() {
    if (SHOULD_CHECK) {
      checkReady();
    }
    return block.val.get(JAVA_LONG, MV_SIZE);
  }

  /**
   * Reads a byte from the value slot's current value, without creating a segment.
   *
   * @param layout layout of the byte
   * @param offset offset in the value
   * @return the byte
   */
  @Override
  public byte val(final ValueLayout.OfByte layout, final long offset) {
    if (SHOULD_CHECK) {
      checkReady();
    }
    return Raw.get(
        layout, block.val.get(JAVA_LONG, MV_DATA), block.val.get(JAVA_LONG, MV_SIZE), offset);
  }

  /**
   * Reads a short from the value slot's current value, without creating a segment.
   *
   * @param layout layout of the short
   * @param offset offset in the value
   * @return the short
   */
  @Override
  public short val(final ValueLayout.OfShort layout, final long offset) {
    if (SHOULD_CHECK) {
      checkReady();
    }
    return Raw.get(
        layout, block.val.get(JAVA_LONG, MV_DATA), block.val.get(JAVA_LONG, MV_SIZE), offset);
  }

  /**
   * Reads a int from the value slot's current value, without creating a segment.
   *
   * @param layout layout of the int
   * @param offset offset in the value
   * @return the int
   */
  @Override
  public int val(final ValueLayout.OfInt layout, final long offset) {
    if (SHOULD_CHECK) {
      checkReady();
    }
    return Raw.get(
        layout, block.val.get(JAVA_LONG, MV_DATA), block.val.get(JAVA_LONG, MV_SIZE), offset);
  }

  /**
   * Reads a long from the value slot's current value, without creating a segment.
   *
   * @param layout layout of the long
   * @param offset offset in the value
   * @return the long
   */
  @Override
  public long val(final ValueLayout.OfLong layout, final long offset) {
    if (SHOULD_CHECK) {
      checkReady();
    }
    return Raw.get(
        layout, block.val.get(JAVA_LONG, MV_DATA), block.val.get(JAVA_LONG, MV_SIZE), offset);
  }

  /**
   * Copies the value slot's current value, without creating a segment for it.
   *
   * @param dst destination, with room for {@link #valSize()} bytes from <code>dstOffset</code>
   * @param dstOffset offset in the destination
   */
  @Override
  public void copyVal(final MemorySegment dst, final long dstOffset) {
    if (SHOULD_CHECK) {
      checkReady();
    }
    Raw.copy(block.val.get(JAVA_LONG, MV_DATA), block.val.get(JAVA_LONG, MV_SIZE), dst, dstOffset);
  }

  /**
   * Copies the value slot's current value, without creating a segment for it.
   *
   * @param dst destination, with room for {@link #valSize()} bytes from <code>dstOffset</code>
   * @param dstOffset offset in the destination
   */
  @Override
  public void copyVal(final byte[] dst, final int dstOffset) {
    if (SHOULD_CHECK) {
      checkReady();
    }
    Raw.copy(block.val.get(JAVA_LONG, MV_DATA), block.val.get(JAVA_LONG, MV_SIZE), dst, dstOffset);
  }

  void checkReadOnly() {
    if (!readOnly) {
      throw new ReadOnlyRequiredException();
    }
  }

  void checkReady() {
    if (state != READY) {
      throw new NotReadyException();
    }
  }

  void checkEnv(final Env expected) {
    if (env != expected) {
      throw new IllegalArgumentException("Transaction belongs to another Env");
    }
  }

  void checkWritesAllowed() {
    if (readOnly) {
      throw new ReadWriteRequiredException();
    }
  }

  State getState() {
    return state;
  }

  SlotPool.Block block() {
    return block;
  }

  Env env() {
    return env;
  }

  private void end() {
    state = DONE;
    // An ended transaction never uses its slots, so they go back now: a transaction that is
    // committed or aborted but never closed, or a child ended with its parent, holds nothing
    giveBack();
    final Txn open = child;
    if (open != null) {
      open.end();
      open.forgetOpenedDbis();
      open.release();
    }
    if (parent != null && parent.child == this) {
      parent.child = null;
    }
  }

  long pointer() {
    return ptr;
  }

  /** Records that a database was first opened in this transaction. */
  void openedDbi(final String key) {
    if (openedDbis == null) {
      openedDbis = new ArrayList<>(2);
    }
    openedDbis.add(key);
  }

  private void openedDbis(final List<String> keys) {
    if (openedDbis == null) {
      openedDbis = new ArrayList<>(keys.size());
    }
    openedDbis.addAll(keys);
  }

  private void forgetOpenedDbis() {
    if (openedDbis != null) {
      env.unregisterDbiKeys(openedDbis);
      openedDbis = null;
    }
  }

  private void giveBack() {
    if (block != null) {
      env.slots().give(block);
      block = null;
    }
  }

  private void release() {
    if (stripe != null) {
      TxnCounter.release(stripe);
      stripe = null;
    }
  }

  /** Transaction must abort, has a child, or is invalid. */
  public static final class BadException extends LmdbNativeException {

    static final int MDB_BAD_TXN = -30_782;
    private static final long serialVersionUID = 1L;

    BadException() {
      super(MDB_BAD_TXN, "Transaction must abort, has a child, or is invalid");
    }
  }

  /** Invalid reuse of reader locktable slot. */
  public static final class BadReaderLockException extends LmdbNativeException {

    static final int MDB_BAD_RSLOT = -30_783;
    private static final long serialVersionUID = 1L;

    BadReaderLockException() {
      super(MDB_BAD_RSLOT, "Invalid reuse of reader locktable slot");
    }
  }

  /** The proposed R-W transaction is incompatible with a R-O Env. */
  public static class EnvIsReadOnly extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public EnvIsReadOnly() {
      super("Read-write Txn incompatible with read-only Env");
    }
  }

  /** The proposed transaction is incompatible with its parent transaction. */
  public static class IncompatibleParent extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public IncompatibleParent() {
      super("Transaction incompatible with its parent transaction");
    }
  }

  /** Transaction is not in a READY state. */
  public static final class NotReadyException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public NotReadyException() {
      super("Transaction is not in ready state");
    }
  }

  /** The current transaction has not been reset. */
  public static class NotResetException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public NotResetException() {
      super("Transaction has not been reset");
    }
  }

  /** The current transaction is not a read-only transaction. */
  public static class ReadOnlyRequiredException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public ReadOnlyRequiredException() {
      super("Not a read-only transaction");
    }
  }

  /** The current transaction is not a read-write transaction. */
  public static class ReadWriteRequiredException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public ReadWriteRequiredException() {
      super("Not a read-write transaction");
    }
  }

  /** The current transaction has already been reset. */
  public static class ResetException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public ResetException() {
      super("Transaction has already been reset");
    }
  }

  /** Transaction has too many dirty pages. */
  public static final class TxFullException extends LmdbNativeException {

    static final int MDB_TXN_FULL = -30_788;
    private static final long serialVersionUID = 1L;

    TxFullException() {
      super(MDB_TXN_FULL, "Transaction has too many dirty pages");
    }
  }

  /** Transaction states. */
  enum State {
    READY,
    DONE,
    RESET,
    RELEASED
  }
}
