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
import static org.lmdbjava2.MaskedFlag.mask;
import static org.lmdbjava2.PutFlags.MDB_MULTIPLE;
import static org.lmdbjava2.PutFlags.MDB_NODUPDATA;
import static org.lmdbjava2.PutFlags.MDB_NOOVERWRITE;
import static org.lmdbjava2.PutFlags.MDB_RESERVE;
import static org.lmdbjava2.ResultCodeMapper.checkRc;
import static org.lmdbjava2.internal.Library.MDB_STAT;
import static org.lmdbjava2.internal.Library.MV_DATA;
import static org.lmdbjava2.internal.Library.MV_SIZE;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.ref.Reference;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.lmdbjava2.internal.Library;
import org.lmdbjava2.internal.SlotPool;

/**
 * An LMDB database handle, opened with {@link Env#createDbi()}.
 *
 * <p>Keys and values passed in must be native segments. Values returned point into the memory map
 * and are valid until the transaction ends or its next write.
 */
public final class Dbi {

  private final Env env;
  private final byte[] name;
  private final int handle;
  private final DbiFlagSet dbiFlagSet;

  Dbi(final Env env, final Txn txn, final byte[] name, final DbiFlagSet dbiFlagSet) {
    if (SHOULD_CHECK) {
      requireNonNull(env);
      requireNonNull(txn);
      requireNonNull(dbiFlagSet);
      txn.checkReady();
      txn.checkEnv(env);
      checkNoNul(name);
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
  }

  /**
   * Deletes a key in its own transaction.
   *
   * @param key key to delete
   * @return true if the key was found
   */
  public boolean delete(final MemorySegment key) {
    try (Txn txn = env.txnWrite()) {
      final boolean ret = delete(txn, key);
      txn.commit();
      return ret;
    }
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
  }

  /**
   * Gets a key's value, or its first value in a <code>MDB_DUPSORT</code> database.
   *
   * @param txn transaction
   * @param key key to find
   * @return the value, in the memory map, or null if the key is not found
   */
  public MemorySegment get(final Txn txn, final MemorySegment key) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(key);
      env.checkNotClosed();
      checkTxn(txn);
    }
    final SlotPool.Block block = txn.block();
    in(block.key, key);
    // Critical: phase 2 has no callback comparators, so LMDB never calls back into Java here.
    // Phase 3 must use the normal handle for a database with a callback comparator.
    final int rc = Library.mdb_get_critical(txn.pointer(), handle, block.key, block.val);
    Reference.reachabilityFence(key);
    if (rc == MDB_NOTFOUND) {
      return null;
    }
    checkRc(rc);
    return Library.data(block.val);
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
   * Opens a cursor, which must be closed before its transaction ends unless it is read-only.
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
    return Cursor.open(txn, handle, env);
  }

  /**
   * Stores a key and value in their own transaction.
   *
   * @param key key
   * @param val value
   */
  public void put(final MemorySegment key, final MemorySegment val) {
    try (Txn txn = env.txnWrite()) {
      put(txn, key, val, PutFlagSet.EMPTY);
      txn.commit();
    }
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
   * <p>With <code>MDB_NOOVERWRITE</code>, if the key exists this returns false and {@link
   * Txn#val()} is its existing value. With <code>MDB_NODUPDATA</code>, if the pair exists this
   * returns false.
   *
   * @param txn read-write transaction
   * @param key key
   * @param val value
   * @param flags put flags, or null for none; not <code>MDB_RESERVE</code>
   * @return true if stored
   */
  public boolean put(
      final Txn txn, final MemorySegment key, final MemorySegment val, final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(key);
      requireNonNull(val);
      env.checkNotClosed();
      checkTxn(txn);
      txn.checkWritesAllowed();
      if (flags != null && flags.isSet(MDB_RESERVE)) {
        throw new IllegalArgumentException("Use reserve for " + MDB_RESERVE);
      }
    }
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.EMPTY;
    final SlotPool.Block block = txn.block();
    in(block.key, key);
    in(block.val, val);
    final int rc =
        Library.mdb_put(txn.pointer(), handle, block.key, block.val, putFlagSet.getMask());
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
   * Reserves space for a value, to be written before the transaction's next write.
   *
   * @param txn read-write transaction
   * @param key key
   * @param size bytes to reserve
   * @param op put flags; <code>MDB_RESERVE</code> is added
   * @return the reserved space, in the memory map
   */
  public MemorySegment reserve(
      final Txn txn, final MemorySegment key, final int size, final PutFlags... op) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(key);
      env.checkNotClosed();
      checkTxn(txn);
      txn.checkWritesAllowed();
    }
    final SlotPool.Block block = txn.block();
    in(block.key, key);
    if (SHOULD_CHECK && size < 0) {
      throw new IllegalArgumentException("Negative size " + size);
    }
    block.val.set(JAVA_LONG, MV_SIZE, size);
    block.val.set(JAVA_LONG, MV_DATA, 0L);
    final int flags = mask(op) | MDB_RESERVE.getMask();
    if (SHOULD_CHECK && (flags & MDB_MULTIPLE.getMask()) != 0) {
      throw new IllegalArgumentException("Use Cursor.putMultiple for " + MDB_MULTIPLE);
    }
    checkRc(Library.mdb_put(txn.pointer(), handle, block.key, block.val, flags));
    Reference.reachabilityFence(key);
    return Library.data(block.val);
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
    try (Arena temp = Arena.ofConfined()) {
      final MemorySegment stat = temp.allocate(MDB_STAT);
      checkRc(Library.mdb_stat(txn.pointer(), handle, stat));
      return Env.stat(stat);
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
