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
import static org.lmdbjava.Env.SHOULD_CHECK;
import static org.lmdbjava.Library.LIB;
import static org.lmdbjava.ResultCodeMapper.checkRc;
import static org.lmdbjava.Txn.State.DONE;
import static org.lmdbjava.Txn.State.READY;
import static org.lmdbjava.Txn.State.RELEASED;
import static org.lmdbjava.Txn.State.RESET;
import static org.lmdbjava.TxnFlags.MDB_RDONLY_TXN;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/// LMDB transaction.
///
/// Unless [SystemProperties#CHECKS] is `none`, the segments a transaction returns cannot be read
/// once it ends. Unless the [Env] uses [EnvFlags#MDB_NOLOCK], they also cannot be read on another
/// thread, and the transaction cannot be ended on another thread, for a write transaction, and for
/// a read-only one unless the [Env] uses [EnvFlags#MDB_NOTLS]. Either throws [WrongThreadException]
/// and leaves the transaction open.
public final class Txn implements AutoCloseable {

  private final KeyVal keyVal;
  private final Txn parent;
  private final long ptr;
  private final boolean readOnly;
  private final Env env;
  private Txn child;
  // The open cursors of a read-only transaction, freed before it is.
  private Cursor cursors;
  // Closed when the transaction ends, so segments it returned can no longer be read.
  private Arena scope;
  private State state;
  private TxnCounter.Stripe stripe;

  Txn(final Env env, final Txn parent, final TxnFlagSet flags) {
    if (SHOULD_CHECK) {
      Objects.requireNonNull(flags);
    }
    this.readOnly = flags.isSet(MDB_RDONLY_TXN);
    if (env.isReadOnly() && !this.readOnly) {
      throw new EnvIsReadOnlyException();
    }
    this.env = env;
    this.parent = parent;
    if (parent != null) {
      parent.checkReady();
      if (parent.env != env || parent.isReadOnly() != this.readOnly) {
        throw new IncompatibleParentException();
      }
    }
    if (SHOULD_CHECK) {
      stripe = env.txnCounter().acquire();
    }
    try {
      this.keyVal = KeyVal.obtain();
    } catch (final RuntimeException | Error e) {
      release();
      throw e;
    }
    final MemorySegment txnPtr = keyVal.pointerHandle();
    final long txnParentPtr = parent == null ? 0 : parent.ptr;
    try {
      checkRc(
          LIB.mdb_txn_begin(env.pointer().address(), txnParentPtr, flags.mask(), txnPtr.address()));
      reachabilityFence(keyVal);
    } catch (final RuntimeException e) {
      keyVal.close();
      release();
      throw e;
    }
    ptr = txnPtr.get(JAVA_LONG, 0);
    if (parent != null) {
      parent.child = this;
    }
    openScope();

    state = READY;
  }

  /// Aborts this transaction.
  ///
  /// LMDB's `mdb_txn_abort` first aborts and frees any open child transaction, so that child and
  /// its own descendants are then done and closing them makes no further native call.
  public void abort() {
    if (SHOULD_CHECK) {
      env.checkNotClosed();
    }
    checkReady();
    // First, as it is all that can throw, so a refused abort leaves the slots to the retry
    closeScope();
    final List<Integer> opened = takeNewSlots();
    end();
    LIB.mdb_txn_abort(ptr);
    slotsFreed(opened);
    release();
    throwComparatorFailure(Dbi.takeComparatorFailure());
  }

  /// Closes this transaction by aborting if not already committed. As with [#abort()], any open
  /// child transaction is then done.
  @Override
  public void close() {
    if (state == RELEASED) {
      return;
    }
    if (SHOULD_CHECK && state != DONE) {
      env.checkNotClosed();
    }
    if (state == READY || state == RESET) {
      closeScope();
      final List<Integer> opened = takeNewSlots();
      end();
      LIB.mdb_txn_abort(ptr);
      slotsFreed(opened);
    }
    keyVal.close();
    state = RELEASED;
    release();
    throwComparatorFailure(Dbi.takeComparatorFailure());
  }

  /// Commits this transaction.
  ///
  /// LMDB's `mdb_txn_commit` first commits and frees any open child transaction, so that child and
  /// its own descendants are then done and closing them makes no further native call.
  public void commit() {
    if (SHOULD_CHECK) {
      env.checkNotClosed();
    }
    checkReady();
    closeScope();
    final Throwable comparatorFailure = Dbi.takeComparatorFailure();
    final List<Integer> opened = takeNewSlots();
    end();
    if (comparatorFailure != null) {
      LIB.mdb_txn_abort(ptr);
      slotsFreed(opened);
      release();
      throwComparatorFailure(comparatorFailure);
    }
    try {
      final int rc = LIB.mdb_txn_commit(ptr);
      if (rc != 0) {
        // LMDB aborts a transaction whose commit fails
        slotsFreed(opened);
      } else if (opened != null) {
        if (parent == null) {
          env.slotsCommitted(opened);
        } else {
          parent.adoptSlots(opened);
        }
      }
      checkRc(rc);
    } finally {
      release();
    }
  }

  void slotOpened(final int dbi) {
    for (Txn txn = this; txn != null; txn = txn.parent) {
      final List<Integer> opened = env.newSlots(txn.ptr);
      if (opened != null && opened.contains(dbi)) {
        return;
      }
    }
    env.addNewSlots(ptr, List.of(dbi));
  }

  /// A drop deleted and closed a slot, which this transaction or a parent may have opened.
  void slotDropped(final int dbi) {
    for (Txn txn = this; txn != null; txn = txn.parent) {
      final List<Integer> opened = env.newSlots(txn.ptr);
      if (opened != null) {
        opened.remove(Integer.valueOf(dbi));
      }
    }
    env.slotFreed(dbi);
  }

  private void adoptSlots(final List<Integer> dbis) {
    env.addNewSlots(ptr, dbis);
  }

  /// The slots this transaction and any open child opened, which end with it.
  private List<Integer> takeNewSlots() {
    if (!env.hasNewSlots()) {
      return null;
    }
    List<Integer> opened = null;
    for (Txn txn = this; txn != null; txn = txn.child) {
      final List<Integer> slots = env.takeNewSlots(txn.ptr);
      if (slots != null) {
        if (opened == null) {
          opened = new ArrayList<>();
        }
        opened.addAll(slots);
      }
    }
    return opened;
  }

  private void slotsFreed(final List<Integer> dbis) {
    if (dbis != null) {
      dbis.forEach(env::slotFreed);
    }
  }

  private static void throwComparatorFailure(final Throwable failure) {
    if (failure != null) {
      throw new Dbi.ComparatorException(failure);
    }
  }

  /// Return the transaction's ID.
  ///
  /// @return A transaction ID, valid if input is an active transaction
  public long id() {
    if (SHOULD_CHECK) {
      env.checkNotClosed();
      checkReady();
    }
    return LIB.mdb_txn_id(ptr);
  }

  /// Obtains this transaction's parent.
  ///
  /// @return the parent transaction (may be null)
  public Txn parent() {
    return parent;
  }

  /// Whether this transaction is read-only.
  ///
  /// @return if read-only
  public boolean isReadOnly() {
    return readOnly;
  }

  /// The key of the last [Dbi#get].
  MemorySegment key() {
    if (SHOULD_CHECK) {
      checkReady();
    }
    return keyVal.key(scope);
  }

  /// Renews a read-only transaction previously released by [#reset()].
  ///
  /// Renewal acquires a new reader lock, so it fails if, for example, the reader lock table is full
  /// ([Env.ReadersFullException]) or this thread's reader lock is now held by another read
  /// transaction ([BadReaderLockException]). LMDB's `mdb_txn_renew` leaves the handle reset when it
  /// fails, so this transaction also remains reset and may be renewed again or closed.
  public void renew() {
    if (SHOULD_CHECK) {
      env.checkNotClosed();
    }
    if (state != RESET) {
      throw new NotResetException();
    }
    checkRc(LIB.mdb_txn_renew(ptr));
    openScope();
    state = READY;
  }

  /// Aborts this read-only transaction and resets the transaction handle, so it can be reused upon
  /// calling [#renew()].
  ///
  /// Only a ready transaction can be reset. LMDB frees a committed or aborted transaction, and the
  /// next transaction may reuse its memory, so `mdb_txn_reset` on it would end that unrelated
  /// transaction.
  ///
  /// A cursor opened in this transaction must be renewed with [Cursor#renew(Txn)] before any other
  /// use once the transaction is renewed. Until then its key and value are empty, and with checks
  /// on, moving it throws [Cursor.RenewRequiredException].
  ///
  /// @throws ResetException if this transaction has already been reset
  /// @throws NotReadyException if this transaction has been committed, aborted or closed
  public void reset() {
    if (SHOULD_CHECK) {
      env.checkNotClosed();
    }
    checkReadOnly();
    if (state == RESET) {
      throw new ResetException();
    }
    checkReady();
    closeScope();
    state = RESET;
    for (Cursor cursor = cursors; cursor != null; cursor = cursor.nextInTxn) {
      cursor.requireRenew();
    }
    final List<Integer> opened = takeNewSlots();
    LIB.mdb_txn_reset(ptr);
    slotsFreed(opened);
  }

  /// The value of the last [Dbi#get], which [Dbi#get] returns.
  MemorySegment val() {
    if (SHOULD_CHECK) {
      checkReady();
    }
    return keyVal.val(scope);
  }

  Arena scope() {
    return scope;
  }

  void attach(final Cursor cursor) {
    cursor.prevInTxn = null;
    cursor.nextInTxn = cursors;
    if (cursors != null) {
      cursors.prevInTxn = cursor;
    }
    cursors = cursor;
  }

  void detach(final Cursor cursor) {
    final Cursor prev = cursor.prevInTxn;
    final Cursor next = cursor.nextInTxn;
    if (prev == null) {
      cursors = next;
    } else {
      prev.nextInTxn = next;
    }
    if (next != null) {
      next.prevInTxn = prev;
    }
    cursor.prevInTxn = null;
    cursor.nextInTxn = null;
  }

  // LMDB 1.x reads a cursor's transaction when freeing it, so read-only cursors still open are
  // freed now, and renewing one later opens a new native cursor.
  private void freeCursors() {
    Cursor cursor = cursors;
    while (cursor != null) {
      final Cursor next = cursor.nextInTxn;
      cursor.freeWithTxn();
      cursor.prevInTxn = null;
      cursor.nextInTxn = null;
      cursor = next;
    }
    cursors = null;
  }

  MemorySegment reserved() {
    return keyVal.reserved(scope);
  }

  private boolean ownsScope;

  private void openScope() {
    if (SHOULD_CHECK) {
      // LMDB ties a write transaction to its thread, and a read-only one too unless MDB_NOTLS is
      // set, so their segments can be confined to the transaction. A write transaction's values may
      // be in pages LMDB frees when it ends. A read-only one's stay mapped until the environment
      // closes or resizes the map, and with MDB_NOTLS closing a shared arena per transaction costs
      // a handshake with every thread, so those share the environment's scope.
      // With MDB_NOLOCK LMDB ties no transaction to a thread, so a read-only one shares the
      // environment's scope and a write one has a shared scope of its own, paying the close
      // handshake only in that mode.
      final EnvFlagSet flags = env.getEnvFlagSet();
      final boolean noLock = flags.isSet(EnvFlags.MDB_NOLOCK);
      ownsScope = !readOnly || !(noLock || flags.isSet(EnvFlags.MDB_NOTLS));
      scope = !ownsScope ? env.sharedScope() : noLock ? Arena.ofShared() : Arena.ofConfined();
    }
  }

  private void closeScope() {
    // The closed scope is kept, so a segment asked for after the transaction ends throws too.
    if (ownsScope) {
      scope.close();
      ownsScope = false;
    }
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

  /// Return the state of the transaction.
  ///
  /// @return the state
  State getState() {
    return state;
  }

  private void end() {
    // First, so a confined scope closed on the wrong thread throws before anything changes.
    closeScope();
    freeCursors();
    state = DONE;
    final Txn open = child;
    if (open != null) {
      open.end();
      open.release();
    }
    if (parent != null && parent.child == this) {
      parent.child = null;
    }
  }

  KeyVal kv() {
    return keyVal;
  }

  KeyVal newKeyVal() {
    return KeyVal.obtain();
  }

  long pointer() {
    return ptr;
  }

  private void release() {
    if (stripe != null) {
      TxnCounter.release(stripe);
      stripe = null;
    }
  }

  /// Transaction must abort, has a child, or is invalid.
  public static final class BadException extends LmdbNativeException {

    static final int MDB_BAD_TXN = -30_782;
    private static final long serialVersionUID = 1L;

    BadException() {
      super(MDB_BAD_TXN, "Transaction must abort, has a child, or is invalid");
    }
  }

  /// Invalid reuse of reader locktable slot.
  public static final class BadReaderLockException extends LmdbNativeException {

    static final int MDB_BAD_RSLOT = -30_783;
    private static final long serialVersionUID = 1L;

    BadReaderLockException() {
      super(MDB_BAD_RSLOT, "Invalid reuse of reader locktable slot");
    }
  }

  /// The proposed R-W transaction is incompatible with a R-O Env.
  public static final class EnvIsReadOnlyException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /// Creates a new instance.
    public EnvIsReadOnlyException() {
      super("Read-write Txn incompatible with read-only Env");
    }
  }

  /// The proposed transaction is incompatible with its parent transaction.
  public static final class IncompatibleParentException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /// Creates a new instance.
    public IncompatibleParentException() {
      super("Transaction incompatible with its parent transaction");
    }
  }

  /// Transaction is not in a READY state.
  public static final class NotReadyException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /// Creates a new instance.
    public NotReadyException() {
      super("Transaction is not in ready state");
    }
  }

  /// The current transaction has not been reset.
  public static final class NotResetException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /// Creates a new instance.
    public NotResetException() {
      super("Transaction has not been reset");
    }
  }

  /// The current transaction is not a read-only transaction.
  public static final class ReadOnlyRequiredException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /// Creates a new instance.
    public ReadOnlyRequiredException() {
      super("Not a read-only transaction");
    }
  }

  /// The current transaction is not a read-write transaction.
  public static final class ReadWriteRequiredException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /// Creates a new instance.
    public ReadWriteRequiredException() {
      super("Not a read-write transaction");
    }
  }

  /// The current transaction has already been reset.
  public static final class ResetException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /// Creates a new instance.
    public ResetException() {
      super("Transaction has already been reset");
    }
  }

  /// Transaction has too many dirty pages.
  public static final class TxFullException extends LmdbNativeException {

    static final int MDB_TXN_FULL = -30_788;
    private static final long serialVersionUID = 1L;

    TxFullException() {
      super(MDB_TXN_FULL, "Transaction has too many dirty pages");
    }
  }

  /// Transaction states.
  enum State {
    READY,
    DONE,
    RESET,
    RELEASED
  }
}
