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
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.util.Objects.requireNonNull;
import static org.lmdbjava2.Dbi.KeyExistsException.MDB_KEYEXIST;
import static org.lmdbjava2.Dbi.KeyNotFoundException.MDB_NOTFOUND;
import static org.lmdbjava2.Env.SHOULD_CHECK;
import static org.lmdbjava2.MaskedFlag.isSet;
import static org.lmdbjava2.PutFlags.MDB_MULTIPLE;
import static org.lmdbjava2.PutFlags.MDB_NODUPDATA;
import static org.lmdbjava2.PutFlags.MDB_NOOVERWRITE;
import static org.lmdbjava2.PutFlags.MDB_RESERVE;
import static org.lmdbjava2.ResultCodeMapper.checkRc;
import static org.lmdbjava2.internal.Library.MV_DATA;
import static org.lmdbjava2.internal.Library.MV_SIZE;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.ref.Reference;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import org.lmdbjava2.DbiBuilder.ComparatorFactory;
import org.lmdbjava2.internal.Library;
import org.lmdbjava2.internal.SlotPool;

/**
 * An LMDB database handle, opened with {@link Env#dbiBuilder()}.
 *
 * <p>Keys and values passed in must be native segments. Values returned point into the memory map
 * and are valid until the transaction ends or its next write.
 */
public final class Dbi {

  private static final MethodHandle COMPARE_CALLBACK;

  static {
    try {
      COMPARE_CALLBACK =
          MethodHandles.lookup()
              .findStatic(
                  Dbi.class,
                  "compareCallback",
                  MethodType.methodType(
                      int.class, Comparator.class, MemorySegment.class, MemorySegment.class));
    } catch (final ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private final Env env;
  private final byte[] name;
  private final int handle;
  private final DbiFlagSet dbiFlagSet;
  private final Comparator<MemorySegment> comparator;
  // Whether LMDB orders keys as unsigned bytes, which prefix ranges need
  private final boolean defaultKeyOrder;
  // False when LMDB calls back to a Java comparator: a critical call must not call back into Java
  private final boolean critical;

  Dbi(final Env env, final Txn txn, final byte[] name, final DbiFlagSet dbiFlagSet) {
    this(env, txn, name, null, false, dbiFlagSet);
  }

  Dbi(
      final Env env,
      final Txn txn,
      final byte[] name,
      final ComparatorFactory comparatorFactory,
      final boolean nativeCb,
      final DbiFlagSet dbiFlagSet) {
    if (SHOULD_CHECK) {
      if (nativeCb && comparatorFactory == null) {
        throw new IllegalArgumentException("A callback comparator needs a comparator factory");
      }
      requireNonNull(env);
      requireNonNull(txn);
      requireNonNull(dbiFlagSet);
      txn.checkReady();
      txn.checkEnv(env);
      checkNoNul(name);
    }
    if (nativeCb && name == null) {
      // LMDB looks up every named database in the unnamed one, so a critical read of any named
      // database could call this comparator. Checked always, as the JVM would crash.
      throw new IllegalArgumentException(
          "A callback comparator cannot be set on the unnamed database");
    }
    this.env = env;
    this.name = name == null ? null : Arrays.copyOf(name, name.length);
    this.dbiFlagSet = dbiFlagSet;
    final MemorySegment dbiSlot = txn.block().out;
    try (Arena temp = Arena.ofConfined()) {
      final MemorySegment cname;
      if (name == null) {
        cname = MemorySegment.NULL;
      } else {
        cname = temp.allocate(name.length + 1L);
        MemorySegment.copy(name, 0, cname, JAVA_BYTE, 0, name.length);
      }
      checkRc(Library.mdb_dbi_open(txn.pointer(), cname, dbiFlagSet.getMask(), dbiSlot));
    }
    handle = dbiSlot.get(JAVA_INT, 0);
    // An existing database keeps the flags it was created with, whatever flags were requested,
    // so its comparator must be chosen from the flags LMDB stored
    final List<DbiFlags> storedFlags = listFlags(txn);
    final Comparator<MemorySegment> own =
        comparatorFactory == null ? null : comparatorFactory.create(DbiFlagSet.of(storedFlags));
    // LMDB keeps one comparator per database. If an earlier Dbi set a callback comparator, this
    // one takes it, so it never reads through the critical bindings while LMDB calls back.
    final Comparator<MemorySegment> inherited =
        env.registerDbi(txn, this.name, nativeCb ? own : null);
    final boolean callback = nativeCb || inherited != null;
    this.comparator = inherited != null && !nativeCb ? inherited : own;
    this.defaultKeyOrder =
        !callback
            && !storedFlags.contains(DbiFlags.MDB_REVERSEKEY)
            && !storedFlags.contains(DbiFlags.MDB_INTEGERKEY);
    this.critical = !callback;
    if (nativeCb) {
      // LMDB calls back to this comparator for the database's order. The stub lives in the
      // environment's arena, as LMDB may call it for as long as the environment is open.
      try {
        final MemorySegment stub =
            Library.upcall(
                MethodHandles.insertArguments(COMPARE_CALLBACK, 0, comparator),
                Library.MDB_CMP_FUNC,
                env.arena());
        checkRc(Library.mdb_set_compare(txn.pointer(), handle, stub));
      } catch (final RuntimeException | Error e) {
        // LMDB does not call this comparator, so later opens must not take it. If an earlier
        // callback comparator was already set, LMDB still calls that one, so it goes back.
        if (inherited == null) {
          env.unregisterDbi(this.name);
        } else {
          env.restoreDbiCallback(this.name, inherited);
        }
        throw e;
      }
    }
  }

  /**
   * Called by LMDB, through an upcall stub, to compare two keys of a database with a callback
   * comparator. It must not throw: see {@link DbiBuilder.Stage2#callbackComparator}.
   */
  private static int compareCallback(
      final Comparator<MemorySegment> comparator, final MemorySegment a, final MemorySegment b) {
    return comparator.compare(Library.data(a), Library.data(b));
  }

  /** Whether reads may use the critical bindings: false with a callback comparator. */
  boolean critical() {
    return critical;
  }

  /** The Java comparator for range checks, or null to compare with <code>mdb_cmp</code>. */
  Comparator<MemorySegment> comparator() {
    return comparator;
  }

  private void checkTxn(final Txn txn) {
    txn.checkReady();
    txn.checkEnv(env);
  }

  private static void checkNoNul(final byte[] name) {
    if (name == null) {
      return;
    }
    for (final byte b : name) {
      if (b == 0) {
        throw new IllegalArgumentException("Database name must not contain a NUL byte");
      }
    }
  }

  int handle() {
    return handle;
  }

  /** Closes this database handle. Rarely needed: see <code>mdb_dbi_close</code>. */
  public void close() {
    if (SHOULD_CHECK) {
      env.checkNotClosed();
    }
    Library.mdb_dbi_close(env.pointer(), handle);
    env.unregisterDbi(name);
  }

  /**
   * Deletes a key, with all its values in a <code>MDB_DUPSORT</code> database.
   *
   * @param txn read-write transaction
   * @param key key to delete
   * @return true if the key was found
   */
  public boolean delete(final Txn txn, final MemorySegment key) {
    return delete(txn, key, null);
  }

  /**
   * Deletes a key, or one of its values in a <code>MDB_DUPSORT</code> database.
   *
   * @param txn read-write transaction
   * @param key key to delete
   * @param val value to delete, or null for all of the key's values
   * @return true if the key, or key and value, was found
   */
  public boolean delete(final Txn txn, final MemorySegment key, final MemorySegment val) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(key);
      env.checkNotClosed();
      checkTxn(txn);
      txn.checkWritesAllowed();
    }
    final SlotPool.Block block = txn.block();
    in(block.key, key);
    MemorySegment data = MemorySegment.NULL;
    if (val != null) {
      in(block.val, val);
      data = block.val;
    }
    final int rc = Library.mdb_del(txn.pointer(), handle, block.key, data);
    Reference.reachabilityFence(key);
    Reference.reachabilityFence(val);
    if (rc == MDB_NOTFOUND) {
      return false;
    }
    checkRc(rc);
    return true;
  }

  /**
   * Empties this database.
   *
   * @param txn read-write transaction
   */
  public void drop(final Txn txn) {
    drop(txn, false);
  }

  /**
   * Empties this database, or deletes it and closes this handle.
   *
   * @param txn read-write transaction
   * @param delete true to delete the database and close this handle
   */
  public void drop(final Txn txn, final boolean delete) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
      txn.checkWritesAllowed();
    }
    checkRc(Library.mdb_drop(txn.pointer(), handle, delete ? 1 : 0));
    if (delete) {
      env.unregisterDbi(name);
    }
  }

  /**
   * Finds a key's value, or its first value in a <code>MDB_DUPSORT</code> database, without
   * creating a segment, as in <code>if ((e = db.find(txn, key)) != null) sum += e.val(BE_LONG, 0);
   * </code>.
   *
   * <p>The {@link Entry} returned is the same holder for every call through the transaction, and
   * reads the transaction's slots: it holds this result until the next call through the
   * transaction. Its key is <code>key</code>, the caller's memory, as LMDB does not write the key
   * back.
   *
   * <p>To keep a result while finding another, find through a cursor with {@link #find(Txn,
   * MemorySegment, Cursor)}.
   *
   * @param txn transaction
   * @param key key to find
   * @return the entry found, or null if the key is not found
   */
  public Entry find(final Txn txn, final MemorySegment key) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(key);
      env.checkNotClosed();
      checkTxn(txn);
    }
    final SlotPool.Block block = txn.block();
    in(block.key, key);
    // Critical unless the database has a callback comparator, as LMDB may then call back here
    final int rc =
        critical
            ? Library.mdb_get_critical(txn.pointer(), handle, block.key, block.val)
            : Library.mdb_get(txn.pointer(), handle, block.key, block.val);
    Reference.reachabilityFence(key);
    if (rc == MDB_NOTFOUND) {
      return null;
    }
    checkRc(rc);
    return txn.found();
  }

  /**
   * Finds a key's value, or its first value in a <code>MDB_DUPSORT</code> database, through a
   * cursor on this database, and returns the cursor as the entry. Each cursor holds its own result,
   * so results found through different cursors stay valid together:
   *
   * <pre>{@code
   * Entry a = db.find(txn, keyA, cursorA);
   * Entry b = db.find(txn, keyB, cursorB);
   * if (a != null && b != null && a.val(BE_LONG, 0) < b.val(BE_LONG, 0)) { ... }
   * }</pre>
   *
   * <p>The entry returned is the cursor itself, so it is valid as the cursor's current entry is:
   * the next find through the cursor, found or not, or any other move, ends it. Its key is <code>
   * key</code>, the caller's memory, as LMDB does not write the key back.
   *
   * <p>The cursor must have been opened on this {@link Dbi}. When checks are enabled, a cursor on
   * another database is refused by its handle; LMDB reuses the handle of a closed database, so a
   * cursor opened before this database's handle was closed and reused is not caught.
   *
   * @param txn transaction
   * @param key key to find
   * @param cursor a cursor on this database in <code>txn</code>; it is moved to the key, and left
   *     unpositioned if the key is not found
   * @return <code>cursor</code>, or null if the key is not found
   */
  public Entry find(final Txn txn, final MemorySegment key, final Cursor cursor) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(cursor);
      checkTxn(txn);
      if (cursor.txn() != txn || cursor.dbi() != handle) {
        throw new IllegalArgumentException(
            "The cursor is not on this database in this transaction");
      }
    }
    return cursor.get(key, GetOp.MDB_SET) ? cursor : null;
  }

  /** The environment, for tests. */
  Env env() {
    return env;
  }

  /**
   * Returns this database's name.
   *
   * @return a copy of the name, or null for the unnamed database
   */
  public byte[] getName() {
    return name == null ? null : Arrays.copyOf(name, name.length);
  }

  /**
   * Encodes a database name in {@link Env#DEFAULT_NAME_CHARSET}.
   *
   * @param name name, or null
   * @return its bytes, or null
   */
  public static byte[] getNameBytes(final String name) {
    return name == null ? null : name.getBytes(Env.DEFAULT_NAME_CHARSET);
  }

  /**
   * Returns this database's name in {@link Env#DEFAULT_NAME_CHARSET}.
   *
   * @return the name, or an empty string for the unnamed database
   */
  public String getNameAsString() {
    return getNameAsString(Env.DEFAULT_NAME_CHARSET);
  }

  /**
   * Returns this database's name in a charset.
   *
   * @param charset the name's charset
   * @return the name, or an empty string for the unnamed database
   */
  public String getNameAsString(final Charset charset) {
    return getNameAsString(this.name, charset);
  }

  static String getNameAsString(final byte[] name, final Charset charset) {
    if (name == null) {
      return "";
    }
    requireNonNull(charset);
    try {
      return new String(name, charset);
    } catch (final RuntimeException e) {
      throw new RuntimeException("Unable to decode database name using charset " + charset, e);
    }
  }

  /**
   * Returns the flags this database was created with.
   *
   * @param txn transaction
   * @return the flags
   */
  public List<DbiFlags> listFlags(final Txn txn) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
    }
    final MemorySegment flagsSlot = txn.block().out;
    checkRc(Library.mdb_dbi_flags(txn.pointer(), handle, flagsSlot));
    final int flags = flagsSlot.get(JAVA_INT, 0);
    final List<DbiFlags> result = new ArrayList<>();
    for (final DbiFlags flag : DbiFlags.values()) {
      if (isSet(flags, flag)) {
        result.add(flag);
      }
    }
    return result;
  }

  /**
   * Iterates the database from the first entry forwards.
   *
   * @param txn transaction
   * @return the iterable, which must be closed, and in a read-only transaction before the
   *     transaction commits or closes
   */
  public CursorIterable iterate(final Txn txn) {
    return iterate(txn, KeyRange.all());
  }

  /**
   * Iterates the database over a {@link KeyRange}.
   *
   * <p>The range's keys are compared with this {@link Dbi}'s Java comparator if it has one, or
   * otherwise by LMDB. LMDB keeps one comparator per database, so every {@link Dbi} opened on a
   * database must use the same comparator setup. A {@link Dbi} opened on a database that another
   * {@link Dbi} in this environment opened with a callback comparator takes that comparator.
   *
   * @param txn transaction
   * @param range range of keys
   * @return the iterable, which must be closed, and in a read-only transaction before the
   *     transaction commits or closes
   * @throws IllegalArgumentException if the range is a prefix range and this database does not use
   *     LMDB's default key order: it has {@link DbiFlags#MDB_REVERSEKEY} or {@link
   *     DbiFlags#MDB_INTEGERKEY}, or a callback comparator.
   */
  public CursorIterable iterate(final Txn txn, final KeyRange range) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(range);
      env.checkNotClosed();
      checkTxn(txn);
    }
    if (!defaultKeyOrder && range.getType().isPrefix()) {
      throw new IllegalArgumentException(
          "Prefix ranges need LMDB's default key order, so are not supported for databases with "
              + "MDB_REVERSEKEY, MDB_INTEGERKEY or a callback comparator");
    }
    return new CursorIterable(txn, this, range, comparator);
  }

  /**
   * Passes every entry, forwards, to a consumer. See {@link #forEach(Txn, KeyRange,
   * EntryConsumer)}.
   *
   * @param txn transaction
   * @param entryConsumer receives each entry
   */
  public void forEach(final Txn txn, final EntryConsumer entryConsumer) {
    forEach(txn, KeyRange.all(), entryConsumer);
  }

  /**
   * Passes each entry within a {@link KeyRange}, in the range's order, to a consumer.
   *
   * <p>This iterates as {@link #iterate(Txn, KeyRange)} does, but opens and closes the cursor
   * itself, so there is nothing to close. The {@link Entry} passed to the consumer reads the memory
   * map and is only valid during that call; copy a key or value needed afterwards. Its reads such
   * as {@link Entry#val(java.lang.foreign.ValueLayout.OfInt, long)} create nothing. If the consumer
   * throws, iteration stops and the exception propagates.
   *
   * @param txn transaction
   * @param range range of keys
   * @param entryConsumer receives each entry
   */
  public void forEach(final Txn txn, final KeyRange range, final EntryConsumer entryConsumer) {
    requireNonNull(entryConsumer);
    try (CursorIterable iterable = iterate(txn, range)) {
      for (final CursorIterable.KeyVal entry : iterable) {
        entryConsumer.accept(entry);
      }
    }
  }

  /**
   * Opens a cursor. A read-write transaction's cursor may be closed before or after the transaction
   * ends; a read-only transaction's cursor must be closed before it, see {@link Cursor#close()}.
   *
   * @param txn transaction
   * @return the cursor
   */
  public Cursor openCursor(final Txn txn) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
    }
    return Cursor.open(txn, handle, env, critical);
  }

  /**
   * Stores a key and value.
   *
   * @param txn read-write transaction
   * @param key key
   * @param val value
   * @return true if stored
   */
  public boolean put(final Txn txn, final MemorySegment key, final MemorySegment val) {
    return put(txn, key, val, PutFlagSet.EMPTY);
  }

  /**
   * Stores a key and value.
   *
   * <p>With <code>MDB_NOOVERWRITE</code>, if the key exists this returns false: {@link
   * #putIfAbsent} also returns the existing value. With <code>MDB_NODUPDATA</code>, if the pair
   * exists this returns false. LMDB reports an out-of-order <code>MDB_APPEND</code> or <code>
   * MDB_APPENDDUP</code> as an existing key, so combined with either flag, false can also mean the
   * key or value was not in order.
   *
   * @param txn read-write transaction
   * @param key key
   * @param val value
   * @param flags put flags; not <code>MDB_RESERVE</code>
   * @return true if stored
   */
  public boolean put(
      final Txn txn, final MemorySegment key, final MemorySegment val, final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      requireNonNull(flags);
      requireNonNull(txn);
      requireNonNull(key);
      requireNonNull(val);
      env.checkNotClosed();
      checkTxn(txn);
      txn.checkWritesAllowed();
      if (flags.isSet(MDB_RESERVE)) {
        throw new IllegalArgumentException("Use reserve for " + MDB_RESERVE);
      }
    }
    final SlotPool.Block block = txn.block();
    in(block.key, key);
    in(block.val, val);
    final int rc = Library.mdb_put(txn.pointer(), handle, block.key, block.val, flags.getMask());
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
   * Stores a key and value unless the key exists, in one search of the tree: LMDB returns the
   * existing value when it finds the key.
   *
   * @param txn read-write transaction
   * @param key key
   * @param val value
   * @return null if stored, or the existing entry, as {@link #find} returns it: the transaction's
   *     holder, valid until the next call through the transaction
   */
  public Entry putIfAbsent(final Txn txn, final MemorySegment key, final MemorySegment val) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(key);
      requireNonNull(val);
      env.checkNotClosed();
      checkTxn(txn);
      txn.checkWritesAllowed();
    }
    final SlotPool.Block block = txn.block();
    in(block.key, key);
    in(block.val, val);
    final int rc =
        Library.mdb_put(txn.pointer(), handle, block.key, block.val, MDB_NOOVERWRITE.getMask());
    Reference.reachabilityFence(key);
    Reference.reachabilityFence(val);
    if (rc == MDB_KEYEXIST) {
      return txn.found();
    }
    checkRc(rc);
    return null;
  }

  /**
   * Reserves space for a value, written through the {@link Reserved} returned before the
   * transaction's next write.
   *
   * @param txn read-write transaction
   * @param key key
   * @param size bytes to reserve
   * @return the reserved space: the transaction's holder, reused by its next reserve
   */
  public Reserved reserve(final Txn txn, final MemorySegment key, final long size) {
    return reserve(txn, key, size, PutFlagSet.EMPTY);
  }

  /**
   * Reserves space for a value, written through the {@link Reserved} returned before the
   * transaction's next write.
   *
   * @param txn read-write transaction
   * @param key key
   * @param size bytes to reserve
   * @param flags put flags; not <code>MDB_MULTIPLE</code>; <code>MDB_RESERVE
   *     </code> is added
   * @return the reserved space: the transaction's holder, reused by its next reserve
   */
  public Reserved reserve(
      final Txn txn, final MemorySegment key, final long size, final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      requireNonNull(flags);
      requireNonNull(txn);
      requireNonNull(key);
      env.checkNotClosed();
      checkTxn(txn);
      txn.checkWritesAllowed();
      if (size < 0) {
        throw new IllegalArgumentException("Negative size " + size);
      }
      if (flags.isSet(MDB_MULTIPLE)) {
        throw new IllegalArgumentException("Use Cursor.putMultiple for " + MDB_MULTIPLE);
      }
    }
    final SlotPool.Block block = txn.block();
    in(block.key, key);
    block.val.set(JAVA_LONG, MV_SIZE, size);
    block.val.set(JAVA_LONG, MV_DATA, 0L);
    final int rc =
        Library.mdb_put(
            txn.pointer(), handle, block.key, block.val, flags.getMaskWith(MDB_RESERVE));
    Reference.reachabilityFence(key);
    checkRc(rc);
    return txn.reserved().at(block.val.get(JAVA_LONG, MV_DATA), size);
  }

  /**
   * Returns statistics about this database.
   *
   * @param txn transaction
   * @return the statistics
   */
  public Stat stat(final Txn txn) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
    }
    // The transaction's block holds the MDB_stat after its key, over its value slot, which is put
    // back after: a value read before, such as one Dbi.find found, stays readable
    final SlotPool.Block block = txn.block();
    final long size = block.val.get(JAVA_LONG, MV_SIZE);
    final long data = block.val.get(JAVA_LONG, MV_DATA);
    try {
      checkRc(Library.mdb_stat(txn.pointer(), handle, block.stat));
      return Env.stat(block.stat);
    } finally {
      block.val.set(JAVA_LONG, MV_SIZE, size);
      block.val.set(JAVA_LONG, MV_DATA, data);
    }
  }

  /**
   * Points an <code>MDB_val</code> at a segment. A heap segment is refused by {@link
   * MemorySegment#set}.
   */
  static void in(final MemorySegment val, final MemorySegment data) {
    val.set(JAVA_LONG, MV_SIZE, data.byteSize());
    val.set(ADDRESS, MV_DATA, data);
  }

  @Override
  public String toString() {
    String name;
    try {
      name = getNameAsString();
    } catch (Exception e) {
      name = "?";
    }
    return "Dbi{" + "name='" + name + "', dbiFlagSet=" + dbiFlagSet + '}';
  }

  /** The specified DBI was changed unexpectedly. */
  public static final class BadDbiException extends LmdbNativeException {

    static final int MDB_BAD_DBI = -30_780;
    private static final long serialVersionUID = 1L;

    BadDbiException() {
      super(MDB_BAD_DBI, "The specified DBI was changed unexpectedly");
    }
  }

  /** Unsupported size of key/DB name/data, or wrong DUPFIXED size. */
  public static final class BadValueSizeException extends LmdbNativeException {

    static final int MDB_BAD_VALSIZE = -30_781;
    private static final long serialVersionUID = 1L;

    BadValueSizeException() {
      super(MDB_BAD_VALSIZE, "Unsupported size of key/DB name/data, or wrong DUPFIXED size");
    }
  }

  /** Environment maxdbs reached. */
  public static final class DbFullException extends LmdbNativeException {

    static final int MDB_DBS_FULL = -30_791;
    private static final long serialVersionUID = 1L;

    DbFullException() {
      super(MDB_DBS_FULL, "Environment maxdbs reached");
    }
  }

  /**
   * Operation and DB incompatible, or DB type changed.
   *
   * <p>This can mean:
   *
   * <ul>
   *   <li>The operation expects an MDB_DUPSORT / MDB_DUPFIXED database.
   *   <li>Opening a named DB when the unnamed DB has MDB_DUPSORT / MDB_INTEGERKEY.
   *   <li>Accessing a data record as a database, or vice versa.
   *   <li>The database was dropped and recreated with different flags.
   * </ul>
   */
  public static final class IncompatibleException extends LmdbNativeException {

    static final int MDB_INCOMPATIBLE = -30_784;
    private static final long serialVersionUID = 1L;

    IncompatibleException() {
      super(MDB_INCOMPATIBLE, "Operation and DB incompatible, or DB type changed");
    }
  }

  /** Key/data pair already exists. */
  public static final class KeyExistsException extends LmdbNativeException {

    static final int MDB_KEYEXIST = -30_799;
    private static final long serialVersionUID = 1L;

    KeyExistsException() {
      super(MDB_KEYEXIST, "key/data pair already exists");
    }
  }

  /** Key/data pair not found (EOF). */
  public static final class KeyNotFoundException extends LmdbNativeException {

    static final int MDB_NOTFOUND = -30_798;
    private static final long serialVersionUID = 1L;

    KeyNotFoundException() {
      super(MDB_NOTFOUND, "key/data pair not found (EOF)");
    }
  }

  /** Database contents grew beyond environment mapsize. */
  public static final class MapResizedException extends LmdbNativeException {

    static final int MDB_MAP_RESIZED = -30_785;
    private static final long serialVersionUID = 1L;

    MapResizedException() {
      super(MDB_MAP_RESIZED, "Database contents grew beyond environment mapsize");
    }
  }
}
