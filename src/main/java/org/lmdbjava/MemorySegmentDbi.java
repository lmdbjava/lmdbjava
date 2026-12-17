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

import static java.lang.ref.Reference.reachabilityFence;
import static java.util.Objects.requireNonNull;
import static org.lmdbjava.Dbi.KeyExistsException.MDB_KEYEXIST;
import static org.lmdbjava.Dbi.KeyNotFoundException.MDB_NOTFOUND;
import static org.lmdbjava.Env.SHOULD_CHECK;
import static org.lmdbjava.Library.LIB;
import static org.lmdbjava.MemorySegmentKeyRange.all;
import static org.lmdbjava.PutFlags.MDB_NODUPDATA;
import static org.lmdbjava.PutFlags.MDB_NOOVERWRITE;
import static org.lmdbjava.PutFlags.MDB_RESERVE;
import static org.lmdbjava.ResultCodeMapper.checkRc;

import java.lang.foreign.MemorySegment;
import java.util.function.Consumer;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.lmdbjava.DbiBuilder.ComparatorFactory;

/** A {@link Dbi} whose keys and values are arbitrary {@link MemorySegment}s. */
public final class MemorySegmentDbi extends AbstractDbi {

  MemorySegmentDbi(final Env env, final Txn txn, final byte[] name, final DbiFlagSet dbiFlagSet) {
    super(env, txn, name, dbiFlagSet);
  }

  MemorySegmentDbi(
      final Env env,
      final Txn txn,
      final byte[] name,
      final ComparatorFactory comparatorFactory,
      final boolean nativeCb,
      final DbiFlagSet dbiFlagSet) {
    super(env, txn, name, comparatorFactory, nativeCb, dbiFlagSet);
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

    final MdbVal kv = txn.kv();
    MemorySegment data = MemorySegment.NULL;
    if (val == null) {
      kv.keyIn(key);
    } else {
      kv.in(key, val);
      data = kv.pointerVal();
    }
    final int rc = LIB.mdb_del(txn.pointer(), pointer(), kv.pointerKey().address(), data.address());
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

    final MdbVal kv = txn.kv();
    kv.keyIn(key);
    MemorySegment data = MemorySegment.NULL;
    if (val != null) {
      kv.valIn(val);
      data = kv.pointerVal();
    }
    final int rc = LIB.mdb_del(txn.pointer(), pointer(), kv.pointerKey().address(), data.address());
    reachabilityFence(kv);
    if (rc == MDB_NOTFOUND) {
      return false;
    }
    checkRc(rc);
    reachabilityFence(val);
    return true;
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
    final MdbVal kv = txn.kv();
    kv.keyIn(key);
    final int rc =
        LIB.mdb_get(txn.pointer(), pointer(), kv.pointerKey().address(), kv.pointerVal().address());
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
    final MdbVal kv = txn.kv();
    kv.keyIn(key);
    final int rc =
        LIB.mdb_get(txn.pointer(), pointer(), kv.pointerKey().address(), kv.pointerVal().address());
    reachabilityFence(kv);
    if (rc == MDB_NOTFOUND) {
      return false;
    }
    checkRc(rc);
    return true;
  }

  /**
   * Iterate the database from the first item and forwards.
   *
   * @param txn transaction handle (not null; not committed)
   * @return iterator
   */
  public MemorySegmentCursorIterable iterate(final Txn txn) {
    return iterate(txn, all());
  }

  /**
   * Iterate the database in accordance with the provided {@link MemorySegmentKeyRange}.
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
  public MemorySegmentCursorIterable iterate(final Txn txn, final MemorySegmentKeyRange range) {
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
    return new MemorySegmentCursorIterable(txn, this, range, comparator);
  }

  /**
   * Pass every entry in this database, forwards, to {@code entryConsumer}. See {@link #forEach(Txn,
   * MemorySegmentKeyRange, EntryConsumer)}.
   *
   * @param txn transaction handle (not null; not committed)
   * @param entryConsumer receives each key and value (not null)
   */
  public void forEach(final Txn txn, final EntryConsumer entryConsumer) {
    forEach(txn, MemorySegmentKeyRange.all(), entryConsumer);
  }

  /**
   * Pass every entry in this database, forwards, to {@code action}. See {@link #forEach(Txn,
   * MemorySegmentKeyRange, Consumer)}.
   *
   * @param txn transaction handle (not null; not committed)
   * @param action receives each entry (not null)
   */
  public void forEach(final Txn txn, final Consumer<MemorySegmentKeyVal> action) {
    forEach(txn, MemorySegmentKeyRange.all(), action);
  }

  /**
   * Pass each entry in this database within the given {@link MemorySegmentKeyRange}, in the range's
   * order, to {@code entryConsumer}.
   *
   * <p>This iterates as {@link #iterate(Txn, MemorySegmentKeyRange)} does, but opens and closes the
   * cursor itself, so there is nothing to close. The key and value buffers passed to {@code
   * entryConsumer} are reused for every entry and only valid during that call; copy them if they
   * are needed afterwards. If {@code entryConsumer} throws, iteration stops and the exception
   * propagates.
   *
   * @param txn transaction handle (not null; not committed)
   * @param range range of keys to visit (not null)
   * @param entryConsumer receives each key and value (not null)
   */
  public void forEach(
      final Txn txn, final MemorySegmentKeyRange range, final EntryConsumer entryConsumer) {
    requireNonNull(entryConsumer);
    try (MemorySegmentCursorIterable iterable = iterate(txn, range)) {
      for (final MemorySegmentKeyVal entry : iterable) {
        entryConsumer.accept(entry.key(), entry.val());
      }
    }
  }

  /**
   * Pass each entry in this database within the given {@link MemorySegmentKeyRange}, in the range's
   * order, to {@code action} as the iteration's reused {@link MemorySegmentKeyVal}.
   *
   * <p>As {@link #forEach(Txn, MemorySegmentKeyRange, EntryConsumer)}, but the action reads only
   * the key and value it needs, so nothing is allocated per entry even where the JIT cannot inline
   * the action. The entry is the same instance each time and only valid during the call.
   *
   * @param txn transaction handle (not null; not committed)
   * @param range range of keys to visit (not null)
   * @param action receives each entry (not null)
   */
  public void forEach(
      final Txn txn,
      final MemorySegmentKeyRange range,
      final Consumer<MemorySegmentKeyVal> action) {
    requireNonNull(action);
    try (MemorySegmentCursorIterable iterable = iterate(txn, range)) {
      for (final MemorySegmentKeyVal entry : iterable) {
        action.accept(entry);
      }
    }
  }

  /**
   * Stream every entry in this database, forwards. See {@link #stream(Txn, MemorySegmentKeyRange)}.
   *
   * @param txn transaction handle (not null; not committed)
   * @return a stream that must be closed (never null)
   */
  public Stream<MemorySegmentKeyVal> stream(final Txn txn) {
    return stream(txn, MemorySegmentKeyRange.all());
  }

  /**
   * Stream the entries in this database within the given {@link MemorySegmentKeyRange}, in the
   * range's order.
   *
   * <p>The stream iterates as {@link #iterate(Txn, MemorySegmentKeyRange)} does and holds a cursor
   * open, so it must be closed, ideally with try-with-resources, and before {@code txn} is
   * committed or aborted. It is valid only within {@code txn}.
   *
   * <p>Every element is the same {@link MemorySegmentKeyVal} holder, whose key and value change as
   * the stream advances, so copy any key or value needed beyond the current element. In particular,
   * map each holder to a copy before any operation that keeps elements, such as {@link
   * Stream#sorted()} or {@link Stream#collect}. For the same reason, do not call {@link
   * Stream#parallel()}: the stream never splits, but a parallel stream still buffers elements for
   * operations such as {@link Stream#skip} and {@link Stream#limit}, which then all see the same
   * holder. It is {@code ORDERED} but not {@code SORTED}.
   *
   * @param txn transaction handle (not null; not committed)
   * @param range range of keys to stream (not null)
   * @return a stream that must be closed (never null)
   */
  public Stream<MemorySegmentKeyVal> stream(final Txn txn, final MemorySegmentKeyRange range) {
    final MemorySegmentCursorIterable iterable = iterate(txn, range);
    try {
      return StreamSupport.stream(new CursorSpliterator(iterable.iterator()), false)
          .onClose(iterable::close);
    } catch (final RuntimeException | Error e) {
      iterable.close();
      throw e;
    }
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
    final MdbVal kv = txn.kv();
    kv.in(key, val);
    final int rc =
        LIB.mdb_put(
            txn.pointer(),
            pointer(),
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
    final MdbVal kv = txn.kv();
    kv.keyIn(key);
    kv.valIn(val);
    final int rc =
        LIB.mdb_put(
            txn.pointer(),
            pointer(),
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
    final MdbVal kv = txn.kv();
    kv.keyIn(key);
    kv.valIn(size);
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.empty();
    final int rc =
        LIB.mdb_put(
            txn.pointer(),
            pointer(),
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
    final MdbVal kv = txn.kv();
    kv.keyIn(key);
    kv.valIn(size);
    final PutFlagSet putFlagSet = flags != null ? flags : PutFlagSet.empty();
    final int rc =
        LIB.mdb_put(
            txn.pointer(),
            pointer(),
            kv.pointerKey().address(),
            kv.pointerVal().address(),
            putFlagSet.maskWith(MDB_RESERVE));
    reachabilityFence(kv);
    checkRc(rc);
    return txn.reserved();
  }
}
