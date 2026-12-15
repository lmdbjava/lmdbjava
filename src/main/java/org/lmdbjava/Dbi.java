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

import static java.util.Objects.requireNonNull;
import static jnr.ffi.Memory.allocateDirect;
import static jnr.ffi.NativeType.ADDRESS;
import static org.lmdbjava.Dbi.KeyExistsException.MDB_KEYEXIST;
import static org.lmdbjava.Dbi.KeyNotFoundException.MDB_NOTFOUND;
import static org.lmdbjava.Env.SHOULD_CHECK;
import static org.lmdbjava.KeyRange.all;
import static org.lmdbjava.Library.LIB;
import static org.lmdbjava.Library.RUNTIME;
import static org.lmdbjava.Library.outSlot;
import static org.lmdbjava.MaskedFlag.isSet;
import static org.lmdbjava.MaskedFlag.mask;
import static org.lmdbjava.PutFlags.MDB_NODUPDATA;
import static org.lmdbjava.PutFlags.MDB_NOOVERWRITE;
import static org.lmdbjava.PutFlags.MDB_RESERVE;
import static org.lmdbjava.ResultCodeMapper.checkRc;

import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import jnr.ffi.Pointer;
import org.lmdbjava.DbiBuilder.ComparatorFactory;
import org.lmdbjava.Library.ComparatorCallback;
import org.lmdbjava.Library.MDB_stat;

/**
 * LMDB Database.
 *
 * @param <T> buffer type
 */
public final class Dbi<T> {

  private boolean cleaned;
  // Used for CursorIterable KeyRange testing and/or native callbacks
  private final Comparator<T> comparator;
  // Whether keys are in LMDB's default order, which prefix ranges rely on
  private final boolean defaultKeyOrder;
  // Whether keys are native-order integers, which the long key overloads rely on
  private final boolean integerKey;
  // Whether comparator is LmdbJava's own default for the stored flags, rather than a user's, so a
  // long range may compare keys as unsigned longs instead of as buffers
  private final boolean defaultComparator;
  private final Env<T> env;
  private final byte[] name;
  private final int handle;
  private final BufferProxy<T> proxy;
  private final DbiFlagSet dbiFlagSet;

  Dbi(
      final Env<T> env,
      final Txn<T> txn,
      final byte[] name,
      final BufferProxy<T> proxy,
      final DbiFlagSet dbiFlagSet) {
    this(env, txn, name, null, false, false, proxy, dbiFlagSet);
  }

  Dbi(
      final Env<T> env,
      final Txn<T> txn,
      final byte[] name,
      final ComparatorFactory<T> comparatorFactory,
      final boolean nativeCb,
      final boolean defaultComparator,
      final BufferProxy<T> proxy,
      final DbiFlagSet dbiFlagSet) {

    if (SHOULD_CHECK) {
      if (nativeCb && comparatorFactory == null) {
        throw new IllegalArgumentException("Is nativeCb is true, you must supply a comparator");
      }
      requireNonNull(env);
      requireNonNull(txn);
      requireNonNull(proxy);
      requireNonNull(dbiFlagSet);
      txn.checkReady();
      txn.checkEnv(env);
      checkNoNul(name);
    }
    this.env = env;
    this.name = name == null ? null : Arrays.copyOf(name, name.length);
    this.proxy = proxy;
    this.dbiFlagSet = dbiFlagSet;
    final Pointer dbiSlot = allocateDirect(RUNTIME, ADDRESS);
    checkRc(LIB.mdb_dbi_open(txn.pointer(), name, this.dbiFlagSet.getMask(), dbiSlot));
    handle = dbiSlot.getInt(0);
    // An existing database keeps the flags it was created with, whatever flags were requested,
    // so its comparator must be chosen from the flags LMDB stored
    final List<DbiFlags> storedFlags = storedFlags(txn);
    this.comparator =
        comparatorFactory == null ? null : comparatorFactory.create(DbiFlagSet.of(storedFlags));
    this.integerKey = storedFlags.contains(DbiFlags.MDB_INTEGERKEY);
    this.defaultComparator = defaultComparator;
    this.defaultKeyOrder =
        !nativeCb && !storedFlags.contains(DbiFlags.MDB_REVERSEKEY) && !this.integerKey;
    if (nativeCb) {
      // LMDB will call back to this comparator for insertion/iteration order
      final ComparatorCallback callback = createCallbackComparator(proxy);
      LIB.mdb_set_compare(txn.pointer(), handle, callback);
      env.keepComparator(handle, callback);
    }
  }

  private void checkTxn(final Txn<T> txn) {
    txn.checkReady();
    txn.checkEnv(env);
  }

  boolean isIntegerKey() {
    return integerKey;
  }

  boolean hasDefaultComparator() {
    return defaultComparator;
  }

  /**
   * LMDB does not validate key sizes for {@link DbiFlags#MDB_INTEGERKEY}, so a long key given to a
   * database that orders keys as bytes is stored and compared wrongly rather than rejected. This
   * check is therefore always made, regardless of {@link Env#SHOULD_CHECK}.
   */
  static void checkIntegerKey(final boolean integerKey, final Object dbi) {
    if (!integerKey) {
      throw new IllegalStateException(
          "Long keys require " + DbiFlags.MDB_INTEGERKEY + ", which " + dbi + " does not have");
    }
  }

  private void checkIntegerKey() {
    checkIntegerKey(integerKey, this);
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

  private ComparatorCallback createCallbackComparator(final BufferProxy<T> proxy) {
    return (keyA, keyB) -> {
      final T compKeyA = proxy.out(proxy.allocate(), keyA);
      final T compKeyB = proxy.out(proxy.allocate(), keyB);
      final int result = this.comparator.compare(compKeyA, compKeyB);
      proxy.deallocate(compKeyA);
      proxy.deallocate(compKeyB);
      return result;
    };
  }

  int handle() {
    return handle;
  }

  /**
   * Close the database handle (normally unnecessary; use with caution).
   *
   * <p>It is very rare that closing a database handle is useful. There are also many
   * warnings/restrictions if closing a database handle (refer to the LMDB C documentation). As such
   * this is non-routine usage and this class does not track the open/closed state of the {@link
   * Dbi}. Advanced users are expected to have specific reasons for using this method and will
   * manage their own state accordingly.
   */
  public void close() {
    clean();
    if (SHOULD_CHECK) {
      env.checkNotClosed();
    }
    LIB.mdb_dbi_close(env.pointer(), handle);
    // LMDB never closes the unnamed DB, so it keeps calling its comparator
    if (name != null) {
      env.releaseComparator(handle);
    }
  }

  /**
   * Starts a new read-write transaction and deletes the key.
   *
   * @param key key to delete from the database (not null)
   * @return true if the key/data pair was found, false otherwise
   * @see #delete(org.lmdbjava.Txn, java.lang.Object, java.lang.Object)
   */
  public boolean delete(final T key) {
    try (Txn<T> txn = env.txnWrite()) {
      final boolean ret = delete(txn, key);
      txn.commit();
      return ret;
    }
  }

  /**
   * Deletes the key using the passed transaction.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to delete from the database (not null)
   * @return true if the key/data pair was found, false otherwise
   * @see #delete(org.lmdbjava.Txn, java.lang.Object, java.lang.Object)
   */
  public boolean delete(final Txn<T> txn, final T key) {
    return delete(txn, key, null);
  }

  /**
   * Removes key/data pairs from the database.
   *
   * <p>If the database does not support sorted duplicate data items ({@link DbiFlags#MDB_DUPSORT})
   * the value parameter is ignored. If the database supports sorted duplicates and the value
   * parameter is null, all of the duplicate data items for the key will be deleted. Otherwise, if
   * the data parameter is non-null only the matching data item will be deleted.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to delete from the database (not null)
   * @param val value to delete from the database (null permitted)
   * @return true if the key/data pair was found, false otherwise
   */
  public boolean delete(final Txn<T> txn, final T key, final T val) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(key);
      checkTxn(txn);
      txn.checkWritesAllowed();
    }

    final Pointer transientKey = txn.kv().keyIn(key);
    final boolean deleted = deleteKeySet(txn, val);
    ReferenceUtil.reachabilityFence0(transientKey);
    ReferenceUtil.reachabilityFence0(key);
    return deleted;
  }

  /**
   * Starts a new read-write transaction and deletes the native-order integer key.
   *
   * @param key key to delete from the database
   * @return true if the key/data pair was found, false otherwise
   * @throws IllegalStateException if this database does not have {@link DbiFlags#MDB_INTEGERKEY}
   * @see #delete(org.lmdbjava.Txn, long, java.lang.Object)
   */
  public boolean delete(final long key) {
    try (Txn<T> txn = env.txnWrite()) {
      final boolean ret = delete(txn, key);
      txn.commit();
      return ret;
    }
  }

  /**
   * Deletes the native-order integer key using the passed transaction.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to delete from the database
   * @return true if the key/data pair was found, false otherwise
   * @throws IllegalStateException if this database does not have {@link DbiFlags#MDB_INTEGERKEY}
   * @see #delete(org.lmdbjava.Txn, long, java.lang.Object)
   */
  public boolean delete(final Txn<T> txn, final long key) {
    return delete(txn, key, null);
  }

  /**
   * Removes key/data pairs from the database, for a key held in a {@link DbiFlags#MDB_INTEGERKEY}
   * database as a native-order integer.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to delete from the database
   * @param val value to delete from the database (null permitted)
   * @return true if the key/data pair was found, false otherwise
   * @throws IllegalStateException if this database does not have {@link DbiFlags#MDB_INTEGERKEY}
   * @see #delete(org.lmdbjava.Txn, java.lang.Object, java.lang.Object)
   */
  public boolean delete(final Txn<T> txn, final long key, final T val) {
    checkIntegerKey();
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      checkTxn(txn);
      txn.checkWritesAllowed();
    }
    txn.kv().keyIn(key);
    return deleteKeySet(txn, val);
  }

  /** Deletes using whatever key is already set on the transaction's <code>MDB_val</code>. */
  private boolean deleteKeySet(final Txn<T> txn, final T val) {
    Pointer data = null;
    Pointer transientVal = null;
    if (val != null) {
      transientVal = txn.kv().valIn(val);
      data = txn.kv().pointerVal();
    }
    final int rc = LIB.mdb_del(txn.pointer(), handle, txn.kv().pointerKey(), data);
    if (rc == MDB_NOTFOUND) {
      return false;
    }
    checkRc(rc);
    ReferenceUtil.reachabilityFence0(transientVal);
    ReferenceUtil.reachabilityFence0(val);
    return true;
  }

  /**
   * Drops the data in this database, leaving the database open for further use.
   *
   * <p>This method slightly differs from the LMDB C API in that it does not provide support for
   * also closing the DB handle. If closing the DB handle is required, please see {@link #close()}.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   */
  public void drop(final Txn<T> txn) {
    drop(txn, false);
  }

  /**
   * Drops the database. If delete is set to true, the database will be deleted and handle will be
   * closed. See {@link #close()} for implication of handle close. Otherwise, only the data in this
   * database will be dropped.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param delete whether database should be deleted.
   */
  public void drop(final Txn<T> txn, final boolean delete) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
      txn.checkWritesAllowed();
    }
    if (delete) {
      clean();
    }
    final int del = delete ? 1 : 0;
    checkRc(LIB.mdb_drop(txn.pointer(), handle, del));
  }

  /**
   * Get items from a database, moving the {@link Txn#val()} to the value.
   *
   * <p>This function retrieves key/data pairs from the database. The address and length of the data
   * associated with the specified \b key are returned in the structure to which \b data refers. If
   * the database supports duplicate keys ({@link org.lmdbjava.DbiFlags#MDB_DUPSORT}) then the first
   * data item for the key will be returned. Retrieval of other items requires the use of
   * #mdb_cursor_get().
   *
   * @param txn transaction handle (not null; not committed)
   * @param key key to search for in the database (not null)
   * @return the data or null if not found
   */
  public T get(final Txn<T> txn, final T key) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(key);
      env.checkNotClosed();
      checkTxn(txn);
    }
    final Pointer transientKey = txn.kv().keyIn(key);
    final T result = getKeySet(txn);
    ReferenceUtil.reachabilityFence0(transientKey);
    ReferenceUtil.reachabilityFence0(key);
    return result;
  }

  /**
   * Get items from a database by a key held as a native-order integer, moving the {@link Txn#val()}
   * to the value.
   *
   * <p>Behaves as {@link #get(org.lmdbjava.Txn, java.lang.Object)}, but takes the key as a
   * primitive, so no buffer need be allocated or encoded by the caller.
   *
   * @param txn transaction handle (not null; not committed)
   * @param key key to search for in the database
   * @return the data or null if not found
   * @throws IllegalStateException if this database does not have {@link DbiFlags#MDB_INTEGERKEY}
   */
  public T get(final Txn<T> txn, final long key) {
    checkIntegerKey();
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
    }
    txn.kv().keyIn(key);
    return getKeySet(txn);
  }

  /** Gets using whatever key is already set on the transaction's <code>MDB_val</code>. */
  private T getKeySet(final Txn<T> txn) {
    final int rc = LIB.mdb_get(txn.pointer(), handle, txn.kv().pointerKey(), txn.kv().pointerVal());
    if (rc == MDB_NOTFOUND) {
      return null;
    }
    checkRc(rc);
    return txn.kv().valOut(); // marked as out in LMDB C docs
  }

  /**
   * Obtains the name of this database.
   *
   * @return The name (it maybe null)
   */
  public byte[] getName() {
    return name == null ? null : Arrays.copyOf(name, name.length);
  }

  /**
   * Convert the passed name into bytes using the default {@link Charset}.
   *
   * @param name The name to convert.
   * @return The name as a byte[] or null if name is null.
   */
  public static byte[] getNameBytes(final String name) {
    return name == null ? null : name.getBytes(Env.DEFAULT_NAME_CHARSET);
  }

  /**
   * Obtains the name of this database, using the {@link Env#DEFAULT_NAME_CHARSET} {@link Charset}.
   *
   * @return The name of this database, using the {@link Env#DEFAULT_NAME_CHARSET} {@link Charset}.
   */
  public String getNameAsString() {
    return getNameAsString(Env.DEFAULT_NAME_CHARSET);
  }

  /**
   * Obtains the name of this database, using the supplied {@link Charset}.
   *
   * @param charset The {@link Charset} to use when converting the DB from a byte[] to a {@link
   *     String}.
   * @return The name of the database. If this is the unnamed database an empty string will be
   *     returned.
   * @throws RuntimeException if the name can't be decoded.
   */
  public String getNameAsString(final Charset charset) {
    return getNameAsString(this.name, charset);
  }

  static String getNameAsString(final byte[] name, final Charset charset) {
    if (name == null) {
      return "";
    } else {
      // Assume a UTF8 encoding as we don't know, thus swallow if it fails
      try {
        return new String(name, requireNonNull(charset));
      } catch (Exception e) {
        throw new RuntimeException("Unable to decode database name using charset " + charset);
      }
    }
  }

  /**
   * Iterate the database from the first item and forwards.
   *
   * @param txn transaction handle (not null; not committed)
   * @return iterator
   */
  public CursorIterable<T> iterate(final Txn<T> txn) {
    return iterate(txn, all());
  }

  /**
   * Iterate the database in accordance with the provided {@link KeyRange}.
   *
   * <p>The range's keys are compared with this {@link Dbi}'s Java comparator if it has one, or
   * otherwise by LMDB. LMDB keeps one comparator per database, so every {@link Dbi} opened on a
   * database must use the same comparator setup: if one sets a callback comparator, the others'
   * range comparisons will not follow the order LMDB uses.
   *
   * @param txn transaction handle (not null; not committed)
   * @param range range of acceptable keys (not null)
   * @return iterator (never null)
   * @throws IllegalArgumentException if the range is a prefix range and this database does not use
   *     LMDB's default key order: it has {@link DbiFlags#MDB_REVERSEKEY} or {@link
   *     DbiFlags#MDB_INTEGERKEY}, or this {@link Dbi} set a callback comparator. LMDB keeps one
   *     comparator per database, so a callback comparator set by another {@link Dbi} on the same
   *     database is not detected, and prefix ranges must not be used on such a database.
   * @throws IllegalStateException if the range {@link KeyRange#hasLongKeys()} and this database
   *     does not have {@link DbiFlags#MDB_INTEGERKEY}
   */
  public CursorIterable<T> iterate(final Txn<T> txn, final KeyRange<T> range) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(range);
      env.checkNotClosed();
      checkTxn(txn);
    }
    if (range.hasLongKeys()) {
      checkIntegerKey();
    }
    if (!defaultKeyOrder && range.getType().isPrefix()) {
      throw new IllegalArgumentException(
          "Prefix ranges need LMDB's default key order, so are not supported for databases with "
              + "MDB_REVERSEKEY, MDB_INTEGERKEY or a callback comparator");
    }
    return new CursorIterable<>(txn, this, range, comparator, proxy);
  }

  /**
   * Pass every entry in this database, forwards, to {@code entryConsumer}. See {@link #forEach(Txn,
   * KeyRange, EntryConsumer)}.
   *
   * @param txn transaction handle (not null; not committed)
   * @param entryConsumer receives each key and value (not null)
   */
  public void forEach(final Txn<T> txn, final EntryConsumer<T> entryConsumer) {
    forEach(txn, KeyRange.all(), entryConsumer);
  }

  /**
   * Pass each entry in this database within the given {@link KeyRange}, in the range's order, to
   * {@code entryConsumer}.
   *
   * <p>This iterates as {@link #iterate(Txn, KeyRange)} does, but opens and closes the cursor
   * itself, so there is nothing to close. The key and value buffers passed to {@code entryConsumer}
   * are reused for every entry and only valid during that call; copy them if they are needed
   * afterwards. If {@code entryConsumer} throws, iteration stops and the exception propagates.
   *
   * @param txn transaction handle (not null; not committed)
   * @param range range of keys to visit (not null)
   * @param entryConsumer receives each key and value (not null)
   */
  public void forEach(
      final Txn<T> txn, final KeyRange<T> range, final EntryConsumer<T> entryConsumer) {
    requireNonNull(entryConsumer);
    try (CursorIterable<T> iterable = iterate(txn, range)) {
      for (final CursorIterable.KeyVal<T> entry : iterable) {
        entryConsumer.accept(entry.key(), entry.val());
      }
    }
  }

  /**
   * Pass every entry in this database, forwards, to {@code entryConsumer} with its key as a
   * primitive {@code long}. See {@link #forEachLongKey(Txn, KeyRange, LongKeyEntryConsumer)}.
   *
   * @param txn transaction handle (not null; not committed)
   * @param entryConsumer receives each key and value (not null)
   */
  public void forEachLongKey(final Txn<T> txn, final LongKeyEntryConsumer<T> entryConsumer) {
    forEachLongKey(txn, KeyRange.all(), entryConsumer);
  }

  /**
   * Pass each entry in this database within the given {@link KeyRange}, in the range's order, to
   * {@code entryConsumer} with its key as a primitive {@code long}, as {@link #forEach(Txn,
   * KeyRange, EntryConsumer)} does with its key as a buffer.
   *
   * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes. The value buffer
   * is reused for every entry and only valid during the call; the key is a primitive, so it may be
   * kept.
   *
   * <p>This is a separate method rather than an overload of {@link #forEach(Txn, KeyRange,
   * EntryConsumer)} because a lambda without declared parameter types would match both.
   *
   * @param txn transaction handle (not null; not committed)
   * @param range range of keys to visit (not null)
   * @param entryConsumer receives each key and value (not null)
   * @throws IllegalStateException if this database does not have {@link DbiFlags#MDB_INTEGERKEY},
   *     or a key is not 8 bytes
   */
  public void forEachLongKey(
      final Txn<T> txn, final KeyRange<T> range, final LongKeyEntryConsumer<T> entryConsumer) {
    requireNonNull(entryConsumer);
    checkIntegerKey();
    try (CursorIterable<T> iterable = iterate(txn, range)) {
      for (final CursorIterable.KeyVal<T> entry : iterable) {
        entryConsumer.accept(entry.keyAsLong(), entry.val());
      }
    }
  }

  /**
   * Stream every entry in this database, forwards. See {@link #stream(Txn, KeyRange)}.
   *
   * @param txn transaction handle (not null; not committed)
   * @return a stream that must be closed (never null)
   */
  public Stream<CursorIterable.KeyVal<T>> stream(final Txn<T> txn) {
    return stream(txn, KeyRange.all());
  }

  /**
   * Stream the entries in this database within the given {@link KeyRange}, in the range's order.
   *
   * <p>The stream iterates as {@link #iterate(Txn, KeyRange)} does and holds a cursor open, so it
   * must be closed, ideally with try-with-resources, and before {@code txn} is committed or
   * aborted. It is valid only within {@code txn}.
   *
   * <p>Every element is the same {@link CursorIterable.KeyVal} holder, whose key and value change
   * as the stream advances, so copy any key or value needed beyond the current element. In
   * particular, map each holder to a copy before any operation that keeps elements, such as {@link
   * Stream#sorted()} or {@link Stream#collect}. For the same reason, do not call {@link
   * Stream#parallel()}: the stream never splits, but a parallel stream still buffers elements for
   * operations such as {@link Stream#skip} and {@link Stream#limit}, which then all see the same
   * holder. It is {@code ORDERED} but not {@code SORTED}.
   *
   * @param txn transaction handle (not null; not committed)
   * @param range range of keys to stream (not null)
   * @return a stream that must be closed (never null)
   */
  public Stream<CursorIterable.KeyVal<T>> stream(final Txn<T> txn, final KeyRange<T> range) {
    final CursorIterable<T> iterable = iterate(txn, range);
    try {
      return StreamSupport.stream(new CursorSpliterator<>(iterable.iterator()), false)
          .onClose(iterable::close);
    } catch (final RuntimeException | Error e) {
      iterable.close();
      throw e;
    }
  }

  /**
   * Return DbiFlags for this Dbi.
   *
   * @param txn transaction handle (not null; not committed)
   * @return the list of flags this Dbi was created with
   */
  public List<DbiFlags> listFlags(final Txn<T> txn) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
    }
    return storedFlags(txn);
  }

  private List<DbiFlags> storedFlags(final Txn<T> txn) {
    final Pointer flagsSlot = outSlot();
    checkRc(LIB.mdb_dbi_flags(txn.pointer(), handle, flagsSlot));

    final int flags = flagsSlot.getInt(0);

    final List<DbiFlags> result = new ArrayList<>();

    for (final DbiFlags flag : DbiFlags.values()) {
      if (isSet(flags, flag)) {
        result.add(flag);
      }
    }

    return result;
  }

  /**
   * Create a cursor handle.
   *
   * <p>A cursor is associated with a specific transaction and database. A cursor cannot be used
   * when its database handle is closed. Nor when its transaction has ended, except with {@link
   * Cursor#renew(org.lmdbjava.Txn)}. It can be discarded with {@link Cursor#close()}. A cursor in a
   * write-transaction can be closed before its transaction ends, and will otherwise be closed when
   * its transaction ends. A cursor in a read-only transaction must be closed explicitly, before or
   * after its transaction ends. It can be reused with {@link Cursor#renew(org.lmdbjava.Txn)} before
   * finally closing it.
   *
   * @param txn transaction handle (not null; not committed)
   * @return cursor handle
   */
  public Cursor<T> openCursor(final Txn<T> txn) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
    }
    // The new cursor's KeyVal holds direct memory, so its key slot receives the MDB_cursor*
    // without jnr-ffi copying a heap out slot back, as Txn does for mdb_txn_begin.
    final KeyVal<T> kv = txn.newKeyVal();
    final Pointer cursorSlot = kv.pointerKey();
    try {
      checkRc(LIB.mdb_cursor_open(txn.pointer(), handle, cursorSlot));
    } catch (final RuntimeException e) {
      kv.close();
      throw e;
    }
    return new Cursor<>(cursorSlot.getAddress(0), txn, env, kv, integerKey);
  }

  /**
   * Starts a new read-write transaction and puts the key/data pair.
   *
   * @param key key to store in the database (not null)
   * @param val value to store in the database (not null)
   * @see #put(Txn, Object, Object, PutFlagSet)
   */
  public void put(final T key, final T val) {
    try (Txn<T> txn = env.txnWrite()) {
      put(txn, key, val, PutFlagSet.EMPTY);
      txn.commit();
    }
  }

  /**
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to store in the database (not null)
   * @param val value to store in the database (not null)
   * @param flags Special options for this operation
   * @return true if the value was put, false if MDB_NOOVERWRITE or MDB_NODUPDATA were set and the
   *     key/value existed already.
   * @deprecated Use {@link Dbi#put(Txn, Object, Object, PutFlagSet)} instead, with a statically
   *     held {@link PutFlagSet}. <hr>
   *     <p>Store a key/value pair in the database.
   *     <p>This function stores key/data pairs in the database. The default behavior is to enter
   *     the new key/data pair, replacing any previously existing key if duplicates are disallowed,
   *     or adding a duplicate data item if duplicates are allowed ({@link DbiFlags#MDB_DUPSORT}).
   */
  @Deprecated
  public boolean put(final Txn<T> txn, final T key, final T val, final PutFlags... flags) {
    return put(txn, key, val, PutFlagSet.of(flags));
  }

  /**
   * Store a key/value pair in the database.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to store in the database (not null)
   * @param val value to store in the database (not null)
   * @return true if the value was put, false if MDB_NOOVERWRITE or MDB_NODUPDATA were set and the
   *     key/value existed already.
   * @see #put(Txn, Object, Object, PutFlagSet)
   */
  public boolean put(final Txn<T> txn, final T key, final T val) {
    return put(txn, key, val, PutFlagSet.EMPTY);
  }

  /**
   * Store a key/value pair in the database.
   *
   * <p>This function stores key/data pairs in the database. The default behavior is to enter the
   * new key/data pair, replacing any previously existing key if duplicates are disallowed, or
   * adding a duplicate data item if duplicates are allowed ({@link DbiFlags#MDB_DUPSORT}).
   *
   * <p>With {@link PutFlags#MDB_APPEND}, LMDB reports a key that is not greater than the last key
   * in the same way as an existing key. When {@link PutFlags#MDB_NOOVERWRITE} or {@link
   * PutFlags#MDB_NODUPDATA} is also set, false may therefore mean the key was out of order and
   * nothing was stored.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to store in the database (not null)
   * @param val value to store in the database (not null)
   * @param flags Special options for this operation (may be null).
   * @return true if the value was put, false if MDB_NOOVERWRITE or MDB_NODUPDATA were set and the
   *     key/value existed already.
   */
  public boolean put(final Txn<T> txn, final T key, final T val, final PutFlagSet flags) {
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
    final Pointer transientKey = txn.kv().keyIn(key);
    final boolean stored = putKeySet(txn, val, flags);
    ReferenceUtil.reachabilityFence0(transientKey);
    ReferenceUtil.reachabilityFence0(key);
    return stored;
  }

  /**
   * Starts a new read-write transaction and puts the key/data pair, for a key held as a
   * native-order integer.
   *
   * @param key key to store in the database
   * @param val value to store in the database (not null)
   * @throws IllegalStateException if this database does not have {@link DbiFlags#MDB_INTEGERKEY}
   * @see #put(Txn, long, Object, PutFlagSet)
   */
  public void put(final long key, final T val) {
    try (Txn<T> txn = env.txnWrite()) {
      put(txn, key, val, PutFlagSet.EMPTY);
      txn.commit();
    }
  }

  /**
   * Store a key/value pair in the database, for a key held as a native-order integer.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to store in the database
   * @param val value to store in the database (not null)
   * @return true if the value was put, false if MDB_NOOVERWRITE or MDB_NODUPDATA were set and the
   *     key/value existed already.
   * @throws IllegalStateException if this database does not have {@link DbiFlags#MDB_INTEGERKEY}
   * @see #put(Txn, long, Object, PutFlagSet)
   */
  public boolean put(final Txn<T> txn, final long key, final T val) {
    return put(txn, key, val, PutFlagSet.EMPTY);
  }

  /**
   * Store a key/value pair in the database, for a key held in a {@link DbiFlags#MDB_INTEGERKEY}
   * database as a native-order integer.
   *
   * <p>Behaves as {@link #put(Txn, Object, Object, PutFlagSet)}, but takes the key as a primitive,
   * so no buffer need be allocated or encoded by the caller. Note that LMDB compares integer keys
   * as <strong>unsigned</strong>, so negative keys sort after positive ones, and {@link
   * PutFlags#MDB_APPEND} requires keys ascending in that unsigned order.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to store in the database
   * @param val value to store in the database (not null)
   * @param flags Special options for this operation (may be null).
   * @return true if the value was put, false if MDB_NOOVERWRITE or MDB_NODUPDATA were set and the
   *     key/value existed already.
   * @throws IllegalStateException if this database does not have {@link DbiFlags#MDB_INTEGERKEY}
   */
  public boolean put(final Txn<T> txn, final long key, final T val, final PutFlagSet flags) {
    checkIntegerKey();
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(val);
      env.checkNotClosed();
      checkTxn(txn);
      txn.checkWritesAllowed();
      if (flags != null && flags.isSet(MDB_RESERVE)) {
        throw new IllegalArgumentException("Use reserve for " + MDB_RESERVE);
      }
    }
    txn.kv().keyIn(key);
    return putKeySet(txn, val, flags);
  }

  /** Puts using whatever key is already set on the transaction's <code>MDB_val</code>. */
  private boolean putKeySet(final Txn<T> txn, final T val, final PutFlagSet flags) {
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.EMPTY;
    final Pointer transientVal = txn.kv().valIn(val);
    final int rc =
        LIB.mdb_put(
            txn.pointer(),
            handle,
            txn.kv().pointerKey(),
            txn.kv().pointerVal(),
            putFlagSet.getMask());
    if (rc == MDB_KEYEXIST) {
      if (putFlagSet.isSet(MDB_NOOVERWRITE)) {
        txn.kv().valOut(); // marked as in,out in LMDB C docs
      } else if (!putFlagSet.isSet(MDB_NODUPDATA)) {
        checkRc(rc);
      }
      return false;
    }
    checkRc(rc);
    ReferenceUtil.reachabilityFence0(transientVal);
    ReferenceUtil.reachabilityFence0(val);
    return true;
  }

  /**
   * Reserve space for data of the given size, but don't copy the given val. Instead, return a
   * pointer to the reserved space, which the caller can fill in later - before the next update
   * operation or the transaction ends. This saves an extra memcpy if the data is being generated
   * later. LMDB does nothing else with this memory, the caller is expected to modify all of the
   * space requested.
   *
   * <p>This flag must not be specified if the database was opened with MDB_DUPSORT
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to store in the database (not null)
   * @param size size of the value to be stored in the database
   * @param op options for this operation
   * @return a buffer that can be used to modify the value
   */
  public T reserve(final Txn<T> txn, final T key, final int size, final PutFlags... op) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(key);
      env.checkNotClosed();
      checkTxn(txn);
      txn.checkWritesAllowed();
    }
    final Pointer transientKey = txn.kv().keyIn(key);
    final T reserved = reserveKeySet(txn, size, op);
    ReferenceUtil.reachabilityFence0(transientKey);
    ReferenceUtil.reachabilityFence0(key);
    return reserved;
  }

  /**
   * Reserve space for data of the given size, for a key held in a {@link DbiFlags#MDB_INTEGERKEY}
   * database as a native-order integer.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to store in the database
   * @param size size of the value to be stored in the database
   * @param op options for this operation
   * @return a buffer that can be used to modify the value
   * @throws IllegalStateException if this database does not have {@link DbiFlags#MDB_INTEGERKEY}
   * @see #reserve(org.lmdbjava.Txn, java.lang.Object, int, org.lmdbjava.PutFlags...)
   */
  public T reserve(final Txn<T> txn, final long key, final int size, final PutFlags... op) {
    checkIntegerKey();
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
      txn.checkWritesAllowed();
    }
    txn.kv().keyIn(key);
    return reserveKeySet(txn, size, op);
  }

  /** Reserves using whatever key is already set on the transaction's <code>MDB_val</code>. */
  private T reserveKeySet(final Txn<T> txn, final int size, final PutFlags... op) {
    final Pointer transientVal = txn.kv().valIn(size);
    final int flags = mask(op) | MDB_RESERVE.getMask();
    checkRc(
        LIB.mdb_put(txn.pointer(), handle, txn.kv().pointerKey(), txn.kv().pointerVal(), flags));
    txn.kv().valOut(); // marked as in,out in LMDB C docs
    ReferenceUtil.reachabilityFence0(transientVal);
    return txn.val();
  }

  /**
   * Return statistics about this database.
   *
   * @param txn transaction handle (not null; not committed)
   * @return an immutable statistics object.
   */
  public Stat stat(final Txn<T> txn) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
    }
    final MDB_stat stat = new MDB_stat(RUNTIME);
    checkRc(LIB.mdb_stat(txn.pointer(), handle, stat));
    return new Stat(
        stat.f0_ms_psize.intValue(),
        stat.f1_ms_depth.intValue(),
        stat.f2_ms_branch_pages.longValue(),
        stat.f3_ms_leaf_pages.longValue(),
        stat.f4_ms_overflow_pages.longValue(),
        stat.f5_ms_entries.longValue());
  }

  private void clean() {
    if (cleaned) {
      return;
    }
    cleaned = true;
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
