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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.ref.Reference.reachabilityFence;
import static java.util.Objects.requireNonNull;
import static org.lmdbjava.Dbi.KeyExistsException.MDB_KEYEXIST;
import static org.lmdbjava.Dbi.KeyNotFoundException.MDB_NOTFOUND;
import static org.lmdbjava.Env.SHOULD_CHECK;
import static org.lmdbjava.KeyRange.all;
import static org.lmdbjava.Library.LIB;
import static org.lmdbjava.MaskedFlag.isSet;
import static org.lmdbjava.PutFlags.MDB_NODUPDATA;
import static org.lmdbjava.PutFlags.MDB_NOOVERWRITE;
import static org.lmdbjava.PutFlags.MDB_RESERVE;
import static org.lmdbjava.ResultCodeMapper.checkRc;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.function.Consumer;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.lmdbjava.DbiBuilder.ComparatorFactory;

/** LMDB Database. */
public final class Dbi {

  private static final MethodHandle CALLBACK = callbackHandle();

  // Used for CursorIterable KeyRange testing and/or native callbacks
  private static final ThreadLocal<Throwable> COMPARATOR_FAILURE = new ThreadLocal<>();
  // Set once any callback comparator has thrown, so ending transactions only look after that.
  private static volatile boolean comparatorThrew;

  private final Comparator<MemorySegment> comparator;
  // Whether keys are in LMDB's default order, which prefix ranges rely on
  private final boolean defaultKeyOrder;
  // Whether this database was opened with MDB_INTEGERKEY
  private final boolean integerKey;
  // Whether a long/int KeyRange's bounds can be compared as unsigned numbers without
  // materializing a segment: MDB_INTEGERKEY is set, and either no Java comparator is in use
  // (LMDB's own native order) or the Java comparator is the one that matches it exactly.
  private final boolean integerKeyOrder;
  private final Env env;
  private final byte[] name;
  private final int ptr;
  private final DbiFlagSet dbiFlagSet;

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
        throw new IllegalArgumentException("Is nativeCb is true, you must supply a comparator");
      }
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
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment nativeName =
          name == null ? MemorySegment.NULL : nulTerminated(arena, name);
      final MemorySegment dbiPtr = arena.allocate(JAVA_INT);
      checkRc(LIB.mdb_dbi_open(txn.pointer(), nativeName, this.dbiFlagSet.mask(), dbiPtr));
      ptr = dbiPtr.get(JAVA_INT, 0);
    }
    // An existing database keeps the flags it was created with, whatever flags were requested,
    // so its comparator must be chosen from the flags LMDB stored
    final List<DbiFlags> storedFlags = storedFlags(txn);
    // LMDB keeps a callback comparator an earlier Dbi set on this database for the whole Env, so
    // keys are in its order and ranges must be checked in it too
    final Comparator<MemorySegment> inherited = nativeCb ? null : env.callbackOrder(ptr);
    if (inherited != null && name == null) {
      // Opening the unnamed DB resets its comparator, so restore the callback LMDB had
      checkRc(LIB.mdb_set_compare(txn.pointer(), ptr, env.callbackUpcall(ptr)));
    }
    if (inherited != null) {
      this.comparator = inherited;
    } else {
      this.comparator =
          comparatorFactory == null ? null : comparatorFactory.create(DbiFlagSet.of(storedFlags));
    }
    this.integerKey = storedFlags.contains(DbiFlags.MDB_INTEGERKEY);
    this.integerKeyOrder =
        integerKey && (this.comparator == null || KeyComparators.isIntegerKeys(this.comparator));
    this.defaultKeyOrder =
        !nativeCb
            && inherited == null
            && !storedFlags.contains(DbiFlags.MDB_REVERSEKEY)
            && !integerKey;
    if (nativeCb) {
      // LMDB will call back to this comparator for insertion/iteration order
      final MemorySegment callback = Library.upcall(CALLBACK.bindTo(this), Arena.ofAuto());
      checkRc(LIB.mdb_set_compare(txn.pointer(), ptr, callback));
      env.keepComparator(ptr, callback, comparator);
    }
  }

  private static MethodHandle callbackHandle() {
    try {
      return MethodHandles.lookup()
          .findVirtual(
              Dbi.class,
              "compareCallback",
              MethodType.methodType(int.class, MemorySegment.class, MemorySegment.class));
    } catch (final ReflectiveOperationException e) {
      throw new LmdbException("Comparator callback unavailable", e);
    }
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

  private static MemorySegment nulTerminated(final Arena arena, final byte[] name) {
    final MemorySegment segment = arena.allocate(name.length + 1L);
    MemorySegment.copy(name, 0, segment, JAVA_BYTE, 0, name.length);
    return segment;
  }

  private int compareCallback(final MemorySegment keyA, final MemorySegment keyB) {
    try {
      return comparator.compare(Segments.out(keyA), Segments.out(keyB));
    } catch (final Throwable t) {
      // An exception cannot unwind through LMDB, so the transaction rethrows it when it ends.
      if (COMPARATOR_FAILURE.get() == null) {
        COMPARATOR_FAILURE.set(t);
      }
      comparatorThrew = true;
      return 0;
    }
  }

  /** Takes what a callback comparator threw on this thread, if anything. */
  static Throwable takeComparatorFailure() {
    if (!comparatorThrew) {
      return null;
    }
    final Throwable failure = COMPARATOR_FAILURE.get();
    COMPARATOR_FAILURE.remove();
    return failure;
  }

  int pointer() {
    return ptr;
  }

  boolean integerKey() {
    return integerKey;
  }

  boolean integerKeyOrder() {
    return integerKeyOrder;
  }

  /**
   * Checks a long/int key overload is only used on a database opened with {@link
   * DbiFlags#MDB_INTEGERKEY}. LMDB does not itself validate a key's size for that flag, so a
   * wrong-mode call would otherwise silently corrupt the database's order instead of failing.
   */
  static void checkIntegerKey(final boolean integerKey) {
    if (!integerKey) {
      throw new IllegalStateException("Database was not opened with " + DbiFlags.MDB_INTEGERKEY);
    }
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
    if (SHOULD_CHECK) {
      env.checkNotClosed();
    }
    LIB.mdb_dbi_close(env.pointer(), ptr);
    // LMDB never closes the unnamed DB, so it keeps calling its comparator
    if (name != null) {
      env.releaseComparator(ptr);
    }
  }

  /**
   * Starts a new read-write transaction and deletes the key.
   *
   * @param key key to delete from the database (not null)
   * @return true if the key/data pair was found, false otherwise
   * @see #delete(Txn, MemorySegment, MemorySegment)
   */
  public boolean delete(final MemorySegment key) {
    try (Txn txn = env.txnWrite()) {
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
   * @see #delete(Txn, MemorySegment, MemorySegment)
   */
  public boolean delete(final Txn txn, final MemorySegment key) {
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
  public boolean delete(final Txn txn, final MemorySegment key, final MemorySegment val) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(key);
      checkTxn(txn);
      txn.checkWritesAllowed();
    }

    final KeyVal kv = txn.kv();
    MemorySegment data = MemorySegment.NULL;
    if (val == null) {
      kv.keyIn(key);
    } else {
      kv.in(key, val);
      data = kv.pointerVal();
    }
    final int rc = LIB.mdb_del(txn.pointer(), ptr, kv.pointerKey().address(), data.address());
    reachabilityFence(kv);
    if (rc == MDB_NOTFOUND) {
      return false;
    }
    checkRc(rc);
    reachabilityFence(key);
    reachabilityFence(val);
    return true;
  }

  /**
   * Starts a new read-write transaction and deletes the long key.
   *
   * @param key key to delete from the database
   * @return true if the key/data pair was found, false otherwise
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}
   * @see #delete(Txn, long, MemorySegment)
   */
  public boolean delete(final long key) {
    try (Txn txn = env.txnWrite()) {
      final boolean ret = delete(txn, key);
      txn.commit();
      return ret;
    }
  }

  /**
   * Deletes the long key using the passed transaction.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to delete from the database
   * @return true if the key/data pair was found, false otherwise
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}
   * @see #delete(Txn, long, MemorySegment)
   */
  public boolean delete(final Txn txn, final long key) {
    return delete(txn, key, null);
  }

  /**
   * Removes key/data pairs from the database, as {@link #delete(Txn, MemorySegment,
   * MemorySegment)}, with a native-order long key.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to delete from the database
   * @param val value to delete from the database (null permitted)
   * @return true if the key/data pair was found, false otherwise
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}
   */
  public boolean delete(final Txn txn, final long key, final MemorySegment val) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      checkTxn(txn);
      txn.checkWritesAllowed();
    }
    checkIntegerKey(integerKey);

    final KeyVal kv = txn.kv();
    kv.keyIn(key);
    MemorySegment data = MemorySegment.NULL;
    if (val != null) {
      kv.valIn(val);
      data = kv.pointerVal();
    }
    final int rc = LIB.mdb_del(txn.pointer(), ptr, kv.pointerKey().address(), data.address());
    reachabilityFence(kv);
    if (rc == MDB_NOTFOUND) {
      return false;
    }
    checkRc(rc);
    reachabilityFence(val);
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
  public void drop(final Txn txn) {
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
  public void drop(final Txn txn, final boolean delete) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
      txn.checkWritesAllowed();
    }
    final int del = delete ? 1 : 0;
    checkRc(LIB.mdb_drop(txn.pointer(), ptr, del));
    // Deleting closes the handle, and LMDB never deletes the unnamed DB
    if (delete && name != null) {
      env.releaseComparator(ptr);
    }
  }

  /**
   * Get items from a database.
   *
   * <p>If the database supports duplicate keys ({@link DbiFlags#MDB_DUPSORT}) then the first data
   * item for the key will be returned. Retrieval of other items requires a {@link Cursor}.
   *
   * @param txn transaction handle (not null; not committed)
   * @param key key to search for in the database (not null)
   * @return the data or null if not found
   */
  public MemorySegment get(final Txn txn, final MemorySegment key) {
    // Small enough to inline into the caller, so the returned segment need not be allocated.
    return find(txn, key) ? txn.val() : null;
  }

  /**
   * Copies the value of a key into memory the caller owns, so nothing returned refers to LMDB's
   * memory and nothing is allocated. If the value is larger than {@code into}, nothing is copied.
   *
   * @param txn transaction handle (not null; not committed)
   * @param key key to search for in the database (not null)
   * @param into where to copy the value (not null)
   * @return the size of the value, or -1 if the key was not found
   */
  public long get(final Txn txn, final MemorySegment key, final MemorySegment into) {
    return find(txn, key) ? txn.kv().copyVal(into) : -1;
  }

  private boolean find(final Txn txn, final MemorySegment key) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(key);
      env.checkNotClosed();
      checkTxn(txn);
    }
    final KeyVal kv = txn.kv();
    kv.keyIn(key);
    final int rc =
        LIB.mdb_get(txn.pointer(), ptr, kv.pointerKey().address(), kv.pointerVal().address());
    reachabilityFence(kv);
    reachabilityFence(key);
    if (rc == MDB_NOTFOUND) {
      return false;
    }
    checkRc(rc);
    return true;
  }

  /**
   * Get items from a database, as {@link #get(Txn, MemorySegment)}, with a native-order long key.
   *
   * @param txn transaction handle (not null; not committed)
   * @param key key to search for in the database
   * @return the data or null if not found
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}
   */
  public MemorySegment get(final Txn txn, final long key) {
    return find(txn, key) ? txn.val() : null;
  }

  /**
   * Copies the value of a long key into memory the caller owns, as {@link #get(Txn, MemorySegment,
   * MemorySegment)}.
   *
   * @param txn transaction handle (not null; not committed)
   * @param key key to search for in the database
   * @param into where to copy the value (not null)
   * @return the size of the value, or -1 if the key was not found
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}
   */
  public long get(final Txn txn, final long key, final MemorySegment into) {
    return find(txn, key) ? txn.kv().copyVal(into) : -1;
  }

  private boolean find(final Txn txn, final long key) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
    }
    checkIntegerKey(integerKey);
    final KeyVal kv = txn.kv();
    kv.keyIn(key);
    final int rc =
        LIB.mdb_get(txn.pointer(), ptr, kv.pointerKey().address(), kv.pointerVal().address());
    reachabilityFence(kv);
    if (rc == MDB_NOTFOUND) {
      return false;
    }
    checkRc(rc);
    return true;
  }

  /**
   * Obtains the name of this database.
   *
   * @return The name (it maybe null)
   */
  public byte[] name() {
    return name == null ? null : Arrays.copyOf(name, name.length);
  }

  static byte[] nameBytes(final String name) {
    return name == null ? null : name.getBytes(Env.DEFAULT_NAME_CHARSET);
  }

  /**
   * Obtains the name of this database, using the {@link Env#DEFAULT_NAME_CHARSET} {@link Charset}.
   *
   * @return The name of this database, using the {@link Env#DEFAULT_NAME_CHARSET} {@link Charset}.
   */
  public String nameAsString() {
    return nameAsString(Env.DEFAULT_NAME_CHARSET);
  }

  /**
   * Obtains the name of this database, using the supplied {@link Charset}.
   *
   * @param charset The {@link Charset} to use when converting the DB from a byte[] to a {@link
   *     String}.
   * @return The name of the database. If this is the unnamed database an empty string will be
   *     returned.
   */
  public String nameAsString(final Charset charset) {
    return nameAsString(this.name, charset);
  }

  static String nameAsString(final byte[] name, final Charset charset) {
    requireNonNull(charset);
    return name == null ? "" : new String(name, charset);
  }

  /**
   * Iterate the database from the first item and forwards.
   *
   * @param txn transaction handle (not null; not committed)
   * @return iterator
   */
  public CursorIterable iterate(final Txn txn) {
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
   *     comparator per database, so a callback comparator set by a {@link Dbi} opened later on the
   *     same database is not detected, and prefix ranges must not be used on such a database: there
   *     a prefix range can stop early or, once a long range is ended by key address, return keys
   *     without the prefix.
   */
  public CursorIterable iterate(final Txn txn, final KeyRange range) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(range);
      env.checkNotClosed();
      checkTxn(txn);
    }
    if (!defaultKeyOrder && range.type().isPrefix()) {
      throw new IllegalArgumentException(
          "Prefix ranges need LMDB's default key order, so are not supported for databases with "
              + "MDB_REVERSEKEY, MDB_INTEGERKEY or a callback comparator");
    }
    if (range.longKeys()) {
      checkIntegerKey(integerKey);
    }
    return new CursorIterable(txn, this, range, comparator);
  }

  /**
   * Pass every entry in this database, forwards, to {@code entryConsumer}. See {@link #forEach(Txn,
   * KeyRange, EntryConsumer)}.
   *
   * @param txn transaction handle (not null; not committed)
   * @param entryConsumer receives each key and value (not null)
   */
  public void forEach(final Txn txn, final EntryConsumer entryConsumer) {
    forEach(txn, KeyRange.all(), entryConsumer);
  }

  /**
   * Pass every entry in this database, forwards, to {@code action}. See {@link #forEach(Txn,
   * KeyRange, Consumer)}.
   *
   * @param txn transaction handle (not null; not committed)
   * @param action receives each entry (not null)
   */
  public void forEach(final Txn txn, final Consumer<CursorIterable.KeyVal> action) {
    forEach(txn, KeyRange.all(), action);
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
  public void forEach(final Txn txn, final KeyRange range, final EntryConsumer entryConsumer) {
    requireNonNull(entryConsumer);
    try (CursorIterable iterable = iterate(txn, range)) {
      for (final CursorIterable.KeyVal entry : iterable) {
        entryConsumer.accept(entry.key(), entry.val());
      }
    }
  }

  /**
   * Pass each entry in this database within the given {@link KeyRange}, in the range's order, to
   * {@code action} as the iteration's reused {@link CursorIterable.KeyVal}.
   *
   * <p>As {@link #forEach(Txn, KeyRange, EntryConsumer)}, but the action reads only the key and
   * value it needs, so nothing is allocated per entry even where the JIT cannot inline the action.
   * The entry is the same instance each time and only valid during the call.
   *
   * @param txn transaction handle (not null; not committed)
   * @param range range of keys to visit (not null)
   * @param action receives each entry (not null)
   */
  public void forEach(
      final Txn txn, final KeyRange range, final Consumer<CursorIterable.KeyVal> action) {
    requireNonNull(action);
    try (CursorIterable iterable = iterate(txn, range)) {
      for (final CursorIterable.KeyVal entry : iterable) {
        action.accept(entry);
      }
    }
  }

  /**
   * Stream every entry in this database, forwards. See {@link #stream(Txn, KeyRange)}.
   *
   * @param txn transaction handle (not null; not committed)
   * @return a stream that must be closed (never null)
   */
  public Stream<CursorIterable.KeyVal> stream(final Txn txn) {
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
  public Stream<CursorIterable.KeyVal> stream(final Txn txn, final KeyRange range) {
    final CursorIterable iterable = iterate(txn, range);
    try {
      return StreamSupport.stream(new CursorSpliterator(iterable.iterator()), false)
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
  public List<DbiFlags> listFlags(final Txn txn) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
    }
    return storedFlags(txn);
  }

  private List<DbiFlags> storedFlags(final Txn txn) {
    final int flags;
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment resultPtr = arena.allocate(JAVA_INT);
      checkRc(LIB.mdb_dbi_flags(txn.pointer(), ptr, resultPtr));
      flags = resultPtr.get(JAVA_INT, 0);
    }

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
  public Cursor openCursor(final Txn txn) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
    }
    final MemorySegment cursorPtr = txn.kv().pointerHandle();
    checkRc(LIB.mdb_cursor_open(txn.pointer(), ptr, cursorPtr.address()));
    reachabilityFence(cursorPtr);
    return new Cursor(cursorPtr.get(JAVA_LONG, 0), ptr, txn, env, integerKey);
  }

  /**
   * Starts a new read-write transaction and puts the key/data pair.
   *
   * @param key key to store in the database (not null)
   * @param val value to store in the database (not null)
   * @see #put(Txn, MemorySegment, MemorySegment, PutFlagSet)
   */
  public void put(final MemorySegment key, final MemorySegment val) {
    try (Txn txn = env.txnWrite()) {
      put(txn, key, val, PutFlagSet.empty());
      txn.commit();
    }
  }

  /**
   * Store a key/value pair in the database.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to store in the database (not null)
   * @param val value to store in the database (not null)
   * @return true if the value was put, false if MDB_NOOVERWRITE or MDB_NODUPDATA were set and the
   *     key/value existed already.
   * @see #put(Txn, MemorySegment, MemorySegment, PutFlagSet)
   */
  public boolean put(final Txn txn, final MemorySegment key, final MemorySegment val) {
    return put(txn, key, val, PutFlagSet.empty());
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
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.empty();
    final KeyVal kv = txn.kv();
    kv.in(key, val);
    final int rc =
        LIB.mdb_put(
            txn.pointer(),
            ptr,
            kv.pointerKey().address(),
            kv.pointerVal().address(),
            putFlagSet.mask());
    reachabilityFence(kv);
    if (rc == MDB_KEYEXIST) {
      if (!putFlagSet.isSet(MDB_NOOVERWRITE) && !putFlagSet.isSet(MDB_NODUPDATA)) {
        checkRc(rc);
      }
      return false;
    }
    checkRc(rc);
    reachabilityFence(key);
    reachabilityFence(val);
    return true;
  }

  /**
   * Starts a new read-write transaction and puts the long key/data pair.
   *
   * @param key key to store in the database
   * @param val value to store in the database (not null)
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}
   * @see #put(Txn, long, MemorySegment, PutFlagSet)
   */
  public void put(final long key, final MemorySegment val) {
    try (Txn txn = env.txnWrite()) {
      put(txn, key, val, PutFlagSet.empty());
      txn.commit();
    }
  }

  /**
   * Store a long key/value pair in the database.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to store in the database
   * @param val value to store in the database (not null)
   * @return true if the value was put, false if MDB_NOOVERWRITE or MDB_NODUPDATA were set and the
   *     key/value existed already.
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}
   * @see #put(Txn, long, MemorySegment, PutFlagSet)
   */
  public boolean put(final Txn txn, final long key, final MemorySegment val) {
    return put(txn, key, val, PutFlagSet.empty());
  }

  /**
   * Store a long key/value pair in the database, as {@link #put(Txn, MemorySegment, MemorySegment,
   * PutFlagSet)}, with a native-order long key.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to store in the database
   * @param val value to store in the database (not null)
   * @param flags Special options for this operation (may be null).
   * @return true if the value was put, false if MDB_NOOVERWRITE or MDB_NODUPDATA were set and the
   *     key/value existed already.
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}
   */
  public boolean put(
      final Txn txn, final long key, final MemorySegment val, final PutFlagSet flags) {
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
    checkIntegerKey(integerKey);
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.empty();
    final KeyVal kv = txn.kv();
    kv.keyIn(key);
    kv.valIn(val);
    final int rc =
        LIB.mdb_put(
            txn.pointer(),
            ptr,
            kv.pointerKey().address(),
            kv.pointerVal().address(),
            putFlagSet.mask());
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
   * Reserve space for data of the given size, but don't copy the given val. Instead, return a
   * pointer to the reserved space, which the caller can fill in later - before the next update
   * operation or the transaction ends. This saves an extra memcpy if the data is being generated
   * later. LMDB does nothing else with this memory, the caller is expected to modify all of the
   * space requested.
   *
   * <p>The database must not have been opened with {@link DbiFlags#MDB_DUPSORT}.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to store in the database (not null)
   * @param size size of the value to be stored in the database
   * @return a buffer that can be used to modify the value
   */
  public MemorySegment reserve(final Txn txn, final MemorySegment key, final int size) {
    return reserve(txn, key, size, PutFlagSet.empty());
  }

  /**
   * Reserve space for data of the given size, as {@link #reserve(Txn, MemorySegment, int)}, with
   * flags. {@link PutFlags#MDB_RESERVE} is added to them.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to store in the database (not null)
   * @param size size of the value to be stored in the database
   * @param flags options for this operation, either a {@link PutFlagSet} or a single {@link
   *     PutFlags} (may be null for none)
   * @return a buffer that can be used to modify the value
   */
  public MemorySegment reserve(
      final Txn txn, final MemorySegment key, final int size, final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      requireNonNull(key);
      env.checkNotClosed();
      checkTxn(txn);
      txn.checkWritesAllowed();
    }
    final KeyVal kv = txn.kv();
    kv.keyIn(key);
    kv.valIn(size);
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.empty();
    final int rc =
        LIB.mdb_put(
            txn.pointer(),
            ptr,
            kv.pointerKey().address(),
            kv.pointerVal().address(),
            putFlagSet.maskWith(MDB_RESERVE));
    reachabilityFence(kv);
    checkRc(rc);
    reachabilityFence(key);
    return txn.reserved();
  }

  /**
   * Reserve space for data of the given size, as {@link #reserve(Txn, MemorySegment, int)}, with a
   * native-order long key.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to store in the database
   * @param size size of the value to be stored in the database
   * @return a buffer that can be used to modify the value
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}
   */
  public MemorySegment reserve(final Txn txn, final long key, final int size) {
    return reserve(txn, key, size, PutFlagSet.empty());
  }

  /**
   * Reserve space for data of the given size, as {@link #reserve(Txn, long, int)}, with flags.
   * {@link PutFlags#MDB_RESERVE} is added to them.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param key key to store in the database
   * @param size size of the value to be stored in the database
   * @param flags options for this operation, either a {@link PutFlagSet} or a single {@link
   *     PutFlags} (may be null for none)
   * @return a buffer that can be used to modify the value
   * @throws IllegalStateException if this database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}
   */
  public MemorySegment reserve(
      final Txn txn, final long key, final int size, final PutFlagSet flags) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
      txn.checkWritesAllowed();
    }
    checkIntegerKey(integerKey);
    final KeyVal kv = txn.kv();
    kv.keyIn(key);
    kv.valIn(size);
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.empty();
    final int rc =
        LIB.mdb_put(
            txn.pointer(),
            ptr,
            kv.pointerKey().address(),
            kv.pointerVal().address(),
            putFlagSet.maskWith(MDB_RESERVE));
    reachabilityFence(kv);
    checkRc(rc);
    return txn.reserved();
  }

  /**
   * Return statistics about this database.
   *
   * @param txn transaction handle (not null; not committed)
   * @return an immutable statistics object.
   */
  public Stat stat(final Txn txn) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
    }
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment stat = arena.allocate(Library.MDB_STAT);
      checkRc(LIB.mdb_stat(txn.pointer(), ptr, stat));
      return Stat.of(stat);
    }
  }

  @Override
  public String toString() {
    String name;
    try {
      name = nameAsString();
    } catch (Exception e) {
      name = "?";
    }
    return "Dbi{" + "name='" + name + "', dbiFlagSet=" + dbiFlagSet + '}';
  }

  /** A callback comparator threw, so its transaction was aborted. */
  public static final class ComparatorException extends LmdbException {

    private static final long serialVersionUID = 1L;

    ComparatorException(final Throwable cause) {
      super("Comparator threw, so the transaction was aborted", cause);
    }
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
