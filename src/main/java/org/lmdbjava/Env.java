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

import static java.lang.Boolean.getBoolean;
import static java.util.Objects.requireNonNull;
import static org.lmdbjava.ByteBufferProxy.PROXY_OPTIMAL;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.EnvFlags.MDB_RDONLY_ENV;
import static org.lmdbjava.Library.LIB;
import static org.lmdbjava.Library.RUNTIME;
import static org.lmdbjava.Library.nativePath;
import static org.lmdbjava.Library.outSlot;
import static org.lmdbjava.ResultCodeMapper.checkRc;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import jnr.ffi.Pointer;
import org.lmdbjava.DbiBuilder.ComparatorFactory;
import org.lmdbjava.Library.ComparatorCallback;
import org.lmdbjava.Library.MDB_envinfo;
import org.lmdbjava.Library.MDB_stat;

/**
 * An LMDB environment, holding one or more databases ({@link Dbi}s). It supports one write
 * transaction at a time and many concurrent read transactions.
 *
 * <p><strong>Warning:</strong> LMDB's performance comes from direct memory access, which requires
 * strict adherence to the contracts of environments, databases, transactions and cursors. Misusing
 * them can crash the JVM rather than throw an exception.
 *
 * <p>By default LmdbJava checks some of these contracts, for example refusing to close an
 * environment with open transactions. These checks are a diagnostic aid, not a guarantee, and may
 * be disabled with the {@link #DISABLE_CHECKS_PROP} system property. The caller remains responsible
 * for not closing an environment while it is in use.
 *
 * @param <T> buffer type
 */
public final class Env<T> implements AutoCloseable {

  /** Java system property name that can be set to disable optional checks. */
  public static final String DISABLE_CHECKS_PROP = "lmdbjava.disable.checks";

  /**
   * Java system property name for how many entries of a range with a stop key are compared with
   * that key, in a read-only transaction, before the rest of the range is ended by key address
   * instead.
   *
   * <ul>
   *   <li>Not set: 32.
   *   <li>0: off for every such range, whatever a range sets; a deployment-time off switch.
   *   <li>N &gt; 0: the default for every such range. A range can set its own value, including 0
   *       for off, with {@link KeyRange.RangeBuilder#addressThreshold(int)}.
   * </ul>
   *
   * <p>A negative or non-numeric value makes every {@link Dbi#iterate} call throw an {@link
   * IllegalArgumentException} that names this property, whatever the native library version. Ending
   * by address is used only with LMDB 0.9.x and 1.x, whose read-only transactions keep keys at
   * fixed addresses, so it is off with any other native library version.
   */
  public static final String RANGE_THRESHOLD_PROP = "lmdbjava.range.threshold";

  /**
   * Java system property name for how many entries of a prefix range are tested for the prefix, in
   * a read-only transaction, before the rest of the range is ended by key address instead. As
   * {@link #RANGE_THRESHOLD_PROP}, but not set: 128, as testing an entry for a prefix costs less
   * than comparing it with a stop key, so a prefix range needs more entries left to repay finding
   * its end. A range can set its own value with {@link
   * KeyRange.PrefixBuilder#addressThreshold(int)}.
   */
  public static final String PREFIX_THRESHOLD_PROP = "lmdbjava.prefix.threshold";

  /**
   * The default {@link Charset} used to convert DB names from a byte[] to a String or to encode a
   * String as a byte[]. Only used if not explicit {@link Charset} is provided.
   */
  public static final Charset DEFAULT_NAME_CHARSET = StandardCharsets.UTF_8;

  /**
   * Indicates whether optional checks should be applied in LmdbJava. Optional checks are only
   * disabled in critical paths (see package-level JavaDocs). Non-critical paths have optional
   * checks performed at all times, regardless of this property.
   */
  public static final boolean SHOULD_CHECK = !getBoolean(DISABLE_CHECKS_PROP);

  private static final int MAIN_DBI = 1;
  // LMDB 1.x stores the terminating NUL of each database name in the unnamed database
  private static final boolean NAMES_END_WITH_NUL = Meta.version().major >= 1;

  private boolean closed;
  private final TxnCounter txnCounter = new TxnCounter();
  private final Map<Integer, ComparatorCallback> comparators = new ConcurrentHashMap<>();
  private final int maxKeySize;
  private final boolean noSubDir;
  private final BufferProxy<T> proxy;
  private final long ptr;
  private final boolean readOnly;
  private final Path path;
  private final EnvFlagSet envFlagSet;

  private Env(
      final BufferProxy<T> proxy,
      final long ptr,
      final boolean readOnly,
      final boolean noSubDir,
      final Path path,
      final EnvFlagSet envFlagSet) {
    this.proxy = proxy;
    this.readOnly = readOnly;
    this.noSubDir = noSubDir;
    this.ptr = ptr;
    // cache max key size to avoid further JNI calls
    this.maxKeySize = LIB.mdb_env_get_maxkeysize(ptr);
    this.path = path;
    this.envFlagSet = envFlagSet;
  }

  /**
   * Create an {@link Env} using the {@link ByteBufferProxy#PROXY_OPTIMAL}.
   *
   * @return the environment (never null)
   */
  public static Builder<ByteBuffer> builder() {
    return new Builder<>(PROXY_OPTIMAL);
  }

  /**
   * Create an {@link Env} using the passed {@link BufferProxy}.
   *
   * @param <T> buffer type
   * @param proxy the proxy to use (required)
   * @return the environment (never null)
   */
  public static <T> Builder<T> builder(final BufferProxy<T> proxy) {
    return new Builder<>(proxy);
  }

  /**
   * Create an {@link Env} using the {@link ByteBufferProxy#PROXY_OPTIMAL}.
   *
   * @return the environment (never null)
   * @deprecated use {@link #builder()}
   */
  @Deprecated
  public static Builder<ByteBuffer> create() {
    return builder();
  }

  /**
   * Create an {@link Env} using the passed {@link BufferProxy}.
   *
   * @param <T> buffer type
   * @param proxy the proxy to use (required)
   * @return the environment (never null)
   * @deprecated use {@link #builder(BufferProxy)}
   */
  @Deprecated
  public static <T> Builder<T> create(final BufferProxy<T> proxy) {
    return builder(proxy);
  }

  /**
   * @param path file system destination
   * @param size size in megabytes
   * @param flags the flags for this new environment
   * @return env the environment (never null)
   * @deprecated Instead use {@link Env#builder()} or {@link Env#builder(BufferProxy)}
   *     <p>Opens an environment with a single default database in 0664 mode using the {@link
   *     ByteBufferProxy#PROXY_OPTIMAL}.
   *     <p>If this method is on the hot path, then it is recommended to create and hold a {@link
   *     EnvFlagSet} as a static variable then pass that in, rather than passing in multiple {@link
   *     EnvFlags}.
   */
  @Deprecated
  public static Env<ByteBuffer> open(final File path, final int size, final EnvFlags... flags) {
    return new Builder<>(PROXY_OPTIMAL).mapSize(size, ByteUnit.MEBIBYTES).open(path, flags);
  }

  private static <T> ComparatorFactory<T> factory(final Comparator<T> comparator) {
    return comparator == null ? null : flags -> comparator;
  }

  void keepComparator(final int dbi, final ComparatorCallback comparator) {
    comparators.put(dbi, comparator);
  }

  void releaseComparator(final int dbi) {
    comparators.remove(dbi);
  }

  /**
   * Close the handle.
   *
   * <p>Will silently return if already closed or never opened. Concurrent calls close the native
   * environment once.
   *
   * <p>Before and during this call, the caller must ensure that:
   *
   * <ul>
   *   <li>every {@link Txn} obtained from this environment has been closed, and when one was closed
   *       on another thread, that close happens-before this call
   *   <li>no other thread is using this environment or any handle derived from it, including
   *       opening a transaction or reading with {@link Dbi#get}
   * </ul>
   *
   * <p>Breaking this contract is undefined behaviour that can crash the JVM, possibly later and on
   * another thread, rather than throw an exception. {@code mdb_env_close} unmaps the memory map, so
   * a transaction still starting or in use on another thread reads freed memory. If an environment
   * must be closed while readers may be active, serialise the close against them in the
   * application, for example with a read-write lock where each reader holds the read lock for the
   * whole of its transaction and the close holds the write lock.
   *
   * <p>{@link AlreadyClosedException} and {@link EnvInUseException} report some misuse when checks
   * are enabled, but they are a diagnostic, not a guarantee.
   *
   * @throws EnvInUseException if checks are enabled and transactions are still open
   */
  @Override
  public synchronized void close() {
    if (closed) {
      return;
    }
    if (SHOULD_CHECK) {
      txnCounter.close();
    }
    closed = true;
    LIB.mdb_env_close(ptr);
  }

  /**
   * Copies an LMDB environment to the specified destination path.
   *
   * <p>This function may be used to make a backup of an existing environment. No lockfile is
   * created, since it gets recreated at need.
   *
   * <p>If this environment was created using {@link EnvFlags#MDB_NOSUBDIR}, the destination path
   * must be a directory that exists but contains no files. If {@link EnvFlags#MDB_NOSUBDIR} was
   * used, the destination path must not exist, but it must be possible to create a file at the
   * provided path.
   *
   * <p>Note: This call can trigger significant file size growth if run in parallel with write
   * transactions, because it employs a read-only transaction. See long-lived transactions under
   * "Caveats" in the LMDB native documentation.
   *
   * @param path writable destination path as described above
   * @param flags special options for this copy
   * @deprecated Use {@link Env#copy(Path, CopyFlagSet)}
   */
  @Deprecated
  public void copy(final File path, final CopyFlags... flags) {
    requireNonNull(path);
    copy(path.toPath(), CopyFlagSet.of(flags));
  }

  /**
   * Copies an LMDB environment to the specified destination path.
   *
   * <p>This function may be used to make a backup of an existing environment. No lockfile is
   * created, since it gets recreated at need.
   *
   * <p>If this environment was created using {@link EnvFlags#MDB_NOSUBDIR}, the destination path
   * must be a directory that exists but contains no files. If {@link EnvFlags#MDB_NOSUBDIR} was
   * used, the destination path must not exist, but it must be possible to create a file at the
   * provided path.
   *
   * <p>Note: This call can trigger significant file size growth if run in parallel with write
   * transactions, because it employs a read-only transaction. See long-lived transactions under
   * "Caveats" in the LMDB native documentation.
   *
   * @param path writable destination path as described above
   */
  public void copy(final Path path) {
    copy(path, CopyFlagSet.empty());
  }

  /**
   * Copies an LMDB environment to the specified destination path.
   *
   * <p>This function may be used to make a backup of an existing environment. No lockfile is
   * created, since it gets recreated at need.
   *
   * <p>If this environment was created using {@link EnvFlags#MDB_NOSUBDIR}, the destination path
   * must be a directory that exists but contains no files. If {@link EnvFlags#MDB_NOSUBDIR} was
   * used, the destination path must not exist, but it must be possible to create a file at the
   * provided path.
   *
   * <p>Note: This call can trigger significant file size growth if run in parallel with write
   * transactions, because it employs a read-only transaction. See long-lived transactions under
   * "Caveats" in the LMDB native documentation.
   *
   * @param path writable destination path as described above
   * @param flags special options for this copy
   */
  public void copy(final Path path, final CopyFlagSet flags) {
    checkNotClosed();
    requireNonNull(path);
    requireNonNull(flags);
    validatePath(path);
    checkRc(LIB.mdb_env_copy2(ptr, nativePath(path), flags.mask()));
  }

  /**
   * Obtain the DBI names.
   *
   * <p>This method is only compatible with {@link Env}s that use named databases. If an unnamed
   * {@link Dbi} is being used to store data, this method will attempt to return all such keys from
   * the unnamed database.
   *
   * <p>This method must not be called from concurrent threads.
   *
   * @return a list of DBI names (never null)
   */
  public List<byte[]> dbiNames() {
    final List<byte[]> result = new ArrayList<>();
    // The unnamed DB is special so the names of the named DBs are held as keys in it.
    // Opening the unnamed DB would reset its callback comparator, so use LMDB's handle for it
    try (final Txn<T> readTxn = txnRead()) {
      final Pointer cursorSlot = outSlot();
      checkRc(LIB.mdb_cursor_open(readTxn.pointer(), MAIN_DBI, cursorSlot));
      try (final Cursor<T> cursor =
          new Cursor<>(cursorSlot.getAddress(0), readTxn, this, readTxn.newKeyVal())) {
        if (!cursor.first()) {
          return Collections.emptyList();
        }
        do {
          final byte[] name = proxy.getBytes(cursor.key());
          result.add(withoutNul(name));
        } while (cursor.next());
      }
    }
    return Collections.unmodifiableList(result);
  }

  private static byte[] withoutNul(final byte[] name) {
    final int last = name.length - 1;
    return NAMES_END_WITH_NUL && last >= 0 && name[last] == 0 ? Arrays.copyOf(name, last) : name;
  }

  /**
   * Obtain the DBI names.
   *
   * <p>This method is only compatible with {@link Env}s that use named databases. If an unnamed
   * {@link Dbi} is being used to store data, this method will attempt to return all such keys from
   * the unnamed database.
   *
   * <p>This method must not be called from concurrent threads.
   *
   * @param charset the {@link Charset} used to decode the names
   * @return a list of DBI names (never null)
   */
  public List<String> dbiNames(final Charset charset) {
    return dbiNames().stream()
        .map(nameBytes -> Dbi.getNameAsString(nameBytes, charset))
        .collect(Collectors.toList());
  }

  /**
   * Set the size of the data memory map.
   *
   * @param mapSize the new size, in bytes
   */
  public void setMapSize(final long mapSize) {
    checkNotClosed();
    if (mapSize < 0) {
      throw new IllegalArgumentException("Negative value; overflow?");
    }
    checkRc(LIB.mdb_env_set_mapsize(ptr, mapSize));
  }

  /**
   * Set the size of the data memory map.
   *
   * @param mapSize new map size in the units of byteUnit.
   * @param byteUnit The unit that mapSize is in.
   */
  public void setMapSize(final long mapSize, final ByteUnit byteUnit) {
    requireNonNull(byteUnit);
    setMapSize(byteUnit.toBytes(mapSize));
  }

  /**
   * Get the maximum size of keys and MDB_DUPSORT data we can write.
   *
   * @return the maximum size of keys.
   */
  public int maxKeySize() {
    return maxKeySize;
  }

  /**
   * Get the maximum size of keys and MDB_DUPSORT data we can write.
   *
   * @return the maximum size of keys.
   * @deprecated use {@link #maxKeySize()}
   */
  @Deprecated
  public int getMaxKeySize() {
    return maxKeySize();
  }

  /**
   * Obtain the DBI names.
   *
   * @return a list of DBI names (never null)
   * @deprecated use {@link #dbiNames()}
   */
  @Deprecated
  public List<byte[]> getDbiNames() {
    return new ArrayList<>(dbiNames());
  }

  /**
   * Return information about this environment.
   *
   * @return an immutable information object.
   */
  public EnvInfo info() {
    if (closed) {
      throw new AlreadyClosedException();
    }
    final MDB_envinfo info = new MDB_envinfo(RUNTIME);
    checkRc(LIB.mdb_env_info(ptr, info));

    final long mapAddress;
    if (info.f0_me_mapaddr.get() == null) {
      mapAddress = 0;
    } else {
      mapAddress = info.f0_me_mapaddr.get().address();
    }

    return new EnvInfo(
        mapAddress,
        info.f1_me_mapsize.longValue(),
        info.f2_me_last_pgno.longValue(),
        info.f3_me_last_txnid.longValue(),
        info.f4_me_maxreaders.intValue(),
        info.f5_me_numreaders.intValue());
  }

  /**
   * Indicates whether this environment has been closed.
   *
   * @return true if closed
   */
  public boolean isClosed() {
    return closed;
  }

  /**
   * Indicates if this environment was opened with {@link EnvFlags#MDB_RDONLY_ENV}.
   *
   * @return true if read-only
   */
  public boolean isReadOnly() {
    return readOnly;
  }

  /**
   * Returns a builder for creating and opening a {@link Dbi} instance in this {@link Env}.
   *
   * <p>The flag {@link DbiFlags#MDB_CREATE} needs to be set on the builder if you need to create a
   * new database before opening it.
   *
   * @return A new builder instance for creating/opening a {@link Dbi}.
   */
  public DbiBuilder<T> dbiBuilder() {
    return new DbiBuilder<>(this, proxy, readOnly);
  }

  /**
   * @param name name of the database (or null if no name is required)
   * @param flags to open the database with
   * @return a database that is ready to use
   * @deprecated Instead use {@link Env#dbiBuilder()}
   *     <p>Convenience method that opens a {@link Dbi} with a UTF-8 database name and default
   *     {@link Comparator} that is not invoked from native code, as {@link
   *     DbiBuilder.Stage2#defaultComparator()} does.
   *     <p>The comparator is chosen from the flags LMDB stored for the database. LMDB compares the
   *     keys of an {@link DbiFlags#MDB_REVERSEKEY} database, as there is no Java comparator for its
   *     order.
   *     <p>If this method is on the hot path, then it is recommended to create and hold a {@link
   *     DbiFlagSet} as a static variable then pass that in, rather than passing in multiple {@link
   *     DbiFlags}.
   */
  @Deprecated()
  public Dbi<T> openDbi(final String name, final DbiFlags... flags) {
    return openDbi(Dbi.nameBytes(name), flags);
  }

  /**
   * @param name name of the database (or null if no name is required)
   * @param comparator custom comparator for cursor start/stop key comparisons. If null, LMDB's
   *     comparator will be used.
   * @param flags to open the database with
   * @return a database that is ready to use
   * @deprecated Instead use {@link Env#dbiBuilder()}
   *     <p>Convenience method that opens a {@link Dbi} with a UTF-8 database name and associated
   *     {@link Comparator} for use by {@link CursorIterable} when comparing start/stop keys.
   *     <p>It is very important that the passed comparator behaves in the same way as the
   *     comparator LMDB uses for its insertion order (for the type of data that will be stored in
   *     the database), or you fully understand the implications of them behaving differently.
   *     LMDB's comparator is unsigned lexicographical, unless {@link DbiFlags#MDB_INTEGERKEY} is
   *     used.
   *     <p>If this method is on the hot path, then it is recommended to create and hold a {@link
   *     DbiFlagSet} as a static variable then pass that in, rather than passing in multiple {@link
   *     DbiFlags}.
   */
  @Deprecated()
  public Dbi<T> openDbi(
      final String name, final Comparator<T> comparator, final DbiFlags... flags) {
    return openDbi(Dbi.nameBytes(name), comparator, false, flags);
  }

  /**
   * @param name name of the database (or null if no name is required)
   * @param comparator custom comparator for cursor start/stop key comparisons and optionally for
   *     LMDB to call back to. If null, LMDB's comparator will be used.
   * @param nativeCb whether LMDB native code calls back to the Java comparator
   * @param flags to open the database with
   * @return a database that is ready to use
   * @deprecated Instead use {@link Env#dbiBuilder()}
   *     <p>Convenience method that opens a {@link Dbi} with a UTF-8 database name and associated
   *     {@link Comparator}. The comparator will be used by {@link CursorIterable} when comparing
   *     start/stop keys as a minimum. If nativeCb is {@code true}, this comparator will also be
   *     called by LMDB to determine insertion/iteration order. Calling back to a java comparator
   *     may significantly impact performance.
   *     <p>If this method is on the hot path, then it is recommended to create and hold a {@link
   *     DbiFlagSet} as a static variable then pass that in, rather than passing in multiple {@link
   *     DbiFlags}.
   */
  @Deprecated()
  public Dbi<T> openDbi(
      final String name,
      final Comparator<T> comparator,
      final boolean nativeCb,
      final DbiFlags... flags) {
    return openDbi(Dbi.nameBytes(name), comparator, nativeCb, flags);
  }

  /**
   * @param name name of the database (or null if no name is required)
   * @param flags to open the database with
   * @return a database that is ready to use
   * @deprecated Instead use {@link Env#dbiBuilder()}
   *     <p>Convenience method that opens a {@link Dbi} with a default {@link Comparator} that is
   *     not invoked from native code, as {@link DbiBuilder.Stage2#defaultComparator()} does.
   *     <p>The comparator is chosen from the flags LMDB stored for the database. LMDB compares the
   *     keys of an {@link DbiFlags#MDB_REVERSEKEY} database, as there is no Java comparator for its
   *     order.
   *     <p>If this method is on the hot path, then it is recommended to create and hold a {@link
   *     DbiFlagSet} as a static variable then pass that in, rather than passing in multiple {@link
   *     DbiFlags}.
   */
  @Deprecated()
  public Dbi<T> openDbi(final byte[] name, final DbiFlags... flags) {
    return openDbiInOwnTxn(name, DbiBuilder.defaultComparatorFactory(proxy), false, flags);
  }

  /**
   * @param name name of the database (or null if no name is required)
   * @param comparator custom iterator comparator (or null to use LMDB default)
   * @param flags to open the database with
   * @return a database that is ready to use
   * @deprecated Instead use {@link Env#dbiBuilder()}
   *     <p>Convenience method that opens a {@link Dbi} with an associated {@link Comparator} that
   *     is not invoked from native code.
   *     <p>If this method is on the hot path, then it is recommended to create and hold a {@link
   *     DbiFlagSet} as a static variable then pass that in, rather than passing in multiple {@link
   *     DbiFlags}.
   */
  @Deprecated()
  public Dbi<T> openDbi(
      final byte[] name, final Comparator<T> comparator, final DbiFlags... flags) {
    return openDbi(name, comparator, false, flags);
  }

  /**
   * @param name name of the database (or null if no name is required)
   * @param comparator custom comparator callback (or null to use LMDB default)
   * @param nativeCb whether native code calls back to the Java comparator
   * @param flags to open the database with
   * @return a database that is ready to use
   * @deprecated Instead use {@link Env#dbiBuilder()}
   *     <p>Convenience method that opens a {@link Dbi} with an associated {@link Comparator} that
   *     may be invoked from native code if specified.
   *     <p>This method will automatically commit the private transaction before returning. This
   *     ensures the <code>Dbi</code> is available in the <code>Env</code>.
   *     <p>If this method is on the hot path, then it is recommended to create and hold a {@link
   *     DbiFlagSet} as a static variable then pass that in, rather than passing in multiple {@link
   *     DbiFlags}.
   */
  @Deprecated()
  public Dbi<T> openDbi(
      final byte[] name,
      final Comparator<T> comparator,
      final boolean nativeCb,
      final DbiFlags... flags) {
    return openDbiInOwnTxn(name, factory(comparator), nativeCb, flags);
  }

  private Dbi<T> openDbiInOwnTxn(
      final byte[] name,
      final ComparatorFactory<T> comparatorFactory,
      final boolean nativeCb,
      final DbiFlags... flags) {
    try (Txn<T> txn = readOnly ? txnRead() : txnWrite()) {
      final Dbi<T> dbi =
          new Dbi<>(this, txn, name, comparatorFactory, nativeCb, proxy, DbiFlagSet.of(flags));
      txn.commit(); // even RO Txns require a commit to retain Dbi in Env
      return dbi;
    }
  }

  /**
   * @param txn transaction to use (required; not closed)
   * @param name name of the database (or null if no name is required)
   * @param comparator custom comparator callback (or null to use LMDB default)
   * @param nativeCb whether native LMDB code should call back to the Java comparator
   * @param flags to open the database with
   * @return a database that is ready to use
   * @deprecated Instead use {@link Env#dbiBuilder()}
   *     <p>Open the {@link Dbi} using the passed {@link Txn}.
   *     <p>The caller must commit the transaction after this method returns in order to retain the
   *     <code>Dbi</code> in the <code>Env</code>.
   *     <p>A {@link Comparator} may be provided when calling this method. Such comparator is
   *     primarily used by {@link CursorIterable} instances. A secondary (but uncommon) use of the
   *     comparator is to act as a callback from the native library if <code>nativeCb</code> is
   *     <code>true</code>. This is usually avoided due to the overhead of native code calling back
   *     into Java. It is instead highly recommended to set the correct {@link DbiFlags} to allow
   *     the native library to correctly order the intended keys.
   *     <p>If <code>null</code> is passed as the comparator, LMDB compares start/stop keys. If a
   *     custom comparator is provided, it must strictly match the lexicographical order of keys in
   *     the native LMDB database.
   *     <p>This method (and its overloaded convenience variants) must not be called from concurrent
   *     threads.
   *     <p>If this method is on the hot path, then it is recommended to create and hold a {@link
   *     DbiFlagSet} as a static variable then pass that in, rather than passing in multiple {@link
   *     DbiFlags}.
   */
  @Deprecated()
  public Dbi<T> openDbi(
      final Txn<T> txn,
      final byte[] name,
      final Comparator<T> comparator,
      final boolean nativeCb,
      final DbiFlags... flags) {
    return new Dbi<>(this, txn, name, factory(comparator), nativeCb, proxy, DbiFlagSet.of(flags));
  }

  /**
   * Return statistics about this environment.
   *
   * @return an immutable statistics object.
   */
  public Stat stat() {
    if (closed) {
      throw new AlreadyClosedException();
    }
    final MDB_stat stat = new MDB_stat(RUNTIME);
    checkRc(LIB.mdb_env_stat(ptr, stat));
    return new Stat(
        stat.f0_ms_psize.intValue(),
        stat.f1_ms_depth.intValue(),
        stat.f2_ms_branch_pages.longValue(),
        stat.f3_ms_leaf_pages.longValue(),
        stat.f4_ms_overflow_pages.longValue(),
        stat.f5_ms_entries.longValue());
  }

  /**
   * Flushes the data buffers to disk.
   *
   * @param force force a synchronous flush (otherwise if the environment has the MDB_NOSYNC flag
   *     set the flushes will be omitted, and with MDB_MAPASYNC they will be asynchronous)
   */
  public void sync(final boolean force) {
    if (closed) {
      throw new AlreadyClosedException();
    }
    final int f = force ? 1 : 0;
    checkRc(LIB.mdb_env_sync(ptr, f));
  }

  /**
   * @param parent parent transaction (may be null if no parent)
   * @param flags applicable flags (eg for a reusable, read-only transaction)
   * @return a transaction (never null)
   * @deprecated Instead use {@link Env#txn(Txn, TxnFlagSet)}
   *     <p>Obtain a transaction with the requested parent and flags.
   */
  @Deprecated
  public Txn<T> txn(final Txn<T> parent, final TxnFlags... flags) {
    checkNotClosed();
    return new Txn<>(this, parent, proxy, TxnFlagSet.of(flags));
  }

  /**
   * Obtain a transaction with the requested parent and flags.
   *
   * <p>A parent must be ready. LMDB frees a committed or aborted transaction, and the next
   * transaction may reuse its memory, so a child begun on it would be nested in that unrelated
   * transaction.
   *
   * @param parent parent transaction (may be null if no parent)
   * @return a transaction (never null)
   * @throws Txn.NotReadyException if the parent has been committed or aborted
   */
  public Txn<T> txn(final Txn<T> parent) {
    checkNotClosed();
    return new Txn<>(this, parent, proxy, TxnFlagSet.empty());
  }

  /**
   * Obtain a transaction with the requested parent and flags.
   *
   * <p>A parent must be ready. LMDB frees a committed or aborted transaction, and the next
   * transaction may reuse its memory, so a child begun on it would be nested in that unrelated
   * transaction.
   *
   * @param parent parent transaction (may be null if no parent)
   * @param flags applicable flags, may be null (e.g. for a reusable, read-only transaction). If the
   *     set of flags is used frequently it is recommended to hold a static instance of the {@link
   *     TxnFlagSet} for re-use.
   * @return a transaction (never null)
   * @throws Txn.NotReadyException if the parent has been committed or aborted
   */
  public Txn<T> txn(final Txn<T> parent, final TxnFlagSet flags) {
    checkNotClosed();
    return new Txn<>(this, parent, proxy, flags != null ? flags : TxnFlagSet.empty());
  }

  /**
   * Obtain a read-only transaction.
   *
   * @return a read-only transaction
   */
  public Txn<T> txnRead() {
    checkNotClosed();
    return new Txn<>(this, null, proxy, TxnFlags.MDB_RDONLY_TXN);
  }

  /**
   * Obtain a read-write transaction.
   *
   * @return a read-write transaction
   */
  public Txn<T> txnWrite() {
    checkNotClosed();
    return new Txn<>(this, null, proxy, TxnFlagSet.empty());
  }

  /**
   * Runs {@code work} in a new read-only transaction, which is closed when {@code work} returns or
   * throws.
   *
   * <p>Buffers obtained from the transaction, such as the value returned by {@link Dbi#get(Txn,
   * Object)}, point into LMDB-owned memory that is only valid until the transaction closes, so copy
   * any data needed afterwards inside {@code work}. {@code byte[]} buffers are already copies.
   *
   * @param work the work to run (not null)
   */
  public void read(final Consumer<Txn<T>> work) {
    requireNonNull(work);
    try (Txn<T> txn = txnRead()) {
      work.accept(txn);
    }
  }

  /**
   * Runs {@code work} in a new read-only transaction, which is closed when {@code work} returns or
   * throws, and returns its result.
   *
   * <p>The result must not be, or contain, a buffer obtained from the transaction, such as the
   * value returned by {@link Dbi#get(Txn, Object)}: that memory is only valid until the transaction
   * closes, which happens before this method returns. Return a copy instead. {@code byte[]} buffers
   * are already copies.
   *
   * @param work the work to run (not null)
   * @param <R> result type
   * @return the result of {@code work}
   */
  public <R> R readValue(final Function<Txn<T>, R> work) {
    requireNonNull(work);
    try (Txn<T> txn = txnRead()) {
      return work.apply(txn);
    }
  }

  /**
   * Runs {@code work} in a new read-write transaction, then commits it.
   *
   * <p>If {@code work} throws, the transaction is aborted and the exception propagates, so throwing
   * is the way to discard the writes. If {@code work} commits or aborts the transaction itself, it
   * is not committed again.
   *
   * @param work the work to run (not null)
   */
  public void write(final Consumer<Txn<T>> work) {
    requireNonNull(work);
    try (Txn<T> txn = txnWrite()) {
      work.accept(txn);
      commitIfReady(txn);
    }
  }

  /**
   * Runs {@code work} in a new read-write transaction, commits it and returns the result of {@code
   * work}.
   *
   * <p>If {@code work} throws, the transaction is aborted and the exception propagates, so throwing
   * is the way to discard the writes. If {@code work} commits or aborts the transaction itself, it
   * is not committed again. As with {@link #readValue(Function)}, the result must not be, or
   * contain, a buffer obtained from the transaction.
   *
   * @param work the work to run (not null)
   * @param <R> result type
   * @return the result of {@code work}
   */
  public <R> R writeValue(final Function<Txn<T>, R> work) {
    requireNonNull(work);
    try (Txn<T> txn = txnWrite()) {
      final R result = work.apply(txn);
      commitIfReady(txn);
      return result;
    }
  }

  private static void commitIfReady(final Txn<?> txn) {
    if (txn.getState() == Txn.State.READY) {
      txn.commit();
    }
  }

  TxnCounter txnCounter() {
    return txnCounter;
  }

  long pointer() {
    return ptr;
  }

  void checkNotClosed() {
    if (closed) {
      throw new AlreadyClosedException();
    }
  }

  private void validateDirectoryEmpty(final Path path) {
    if (!Files.exists(path)) {
      throw new InvalidCopyDestination("Path does not exist");
    }
    if (!Files.isDirectory(path)) {
      throw new InvalidCopyDestination("Path must be a directory");
    }
    final long fileCount = FileUtil.count(path);
    if (fileCount > 0) {
      throw new InvalidCopyDestination("Path must contain no files");
    }
  }

  private void validatePath(final Path path) {
    if (noSubDir) {
      if (Files.exists(path)) {
        throw new InvalidCopyDestination("Path must not exist for MDB_NOSUBDIR");
      }
      return;
    }
    validateDirectoryEmpty(path);
  }

  /**
   * Check for stale entries in the reader lock table.
   *
   * @return 0 on success, non-zero on failure
   */
  public int readerCheck() {
    checkNotClosed();
    final Pointer deadSlot = outSlot();
    checkRc(LIB.mdb_reader_check(ptr, deadSlot));
    return deadSlot.getInt(0);
  }

  /** For testing use. */
  EnvFlagSet getEnvFlagSet() {
    return envFlagSet;
  }

  @Override
  public String toString() {
    return "Env{"
        + "closed="
        + closed
        + ", maxKeySize="
        + maxKeySize
        + ", noSubDir="
        + noSubDir
        + ", readOnly="
        + readOnly
        + ", path="
        + path
        + ", envFlagSet="
        + envFlagSet
        + '}';
  }

  /**
   * The environment cannot close while its transactions are open.
   *
   * <p>Thrown only when checks are enabled. A transaction closed on another thread counts as open
   * until that close happens-before {@link Env#close()}, for example through {@link Thread#join()}
   * or {@link java.util.concurrent.ExecutorService#awaitTermination}.
   */
  public static final class EnvInUseException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /**
     * Creates a new instance.
     *
     * @param open number of open transactions
     */
    public EnvInUseException(final long open) {
      super("Environment has " + open + " open transactions");
    }
  }

  /**
   * Object has already been closed and the operation is therefore prohibited.
   *
   * <p>Detection is best-effort: it is not reliable when another thread closes the {@link Env}, and
   * does not occur when checks are disabled.
   */
  public static final class AlreadyClosedException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public AlreadyClosedException() {
      super("Environment has already been closed");
    }
  }

  /** Object has already been opened and the operation is therefore prohibited. */
  public static final class AlreadyOpenException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public AlreadyOpenException() {
      super("Environment has already been opened");
    }
  }

  /**
   * Builder for configuring and opening Env.
   *
   * @param <T> buffer type
   */
  public static final class Builder<T> {

    static final int MAX_READERS_DEFAULT = 126;
    static final long MAP_SIZE_DEFAULT = ByteUnit.MEBIBYTES.toBytes(1);
    static final int POSIX_MODE_DEFAULT = 0664;

    private long mapSize = MAP_SIZE_DEFAULT;
    private int maxDbs = 1;
    private int maxReaders = MAX_READERS_DEFAULT;
    private boolean opened;
    private final BufferProxy<T> proxy;
    private int mode = POSIX_MODE_DEFAULT;
    private final AbstractFlagSet.Builder<EnvFlags, EnvFlagSet> flagSetBuilder =
        EnvFlagSetImpl.builder();

    Builder(final BufferProxy<T> proxy) {
      requireNonNull(proxy);
      this.proxy = proxy;
    }

    /**
     * Opens the environment.
     *
     * @param path file system destination
     * @param mode Unix permissions to set on created files and semaphores
     * @param flags the flags for this new environment
     * @return an environment ready for use
     * @deprecated Instead use {@link Builder#open(Path)}, {@link Builder#filePermissions(int)} and
     *     {@link Builder#flags(EnvFlags...)}.
     *     <p>If this method is on the hot path, then it is recommended to create and hold a {@link
     *     EnvFlagSet} as a static variable then pass that in, rather than passing in multiple
     *     {@link EnvFlags}.
     */
    @Deprecated
    public Env<T> open(final File path, final int mode, final EnvFlags... flags) {
      filePermissions(mode);
      flags(flags);
      return open(requireNonNull(path).toPath());
    }

    /**
     * Opens the environment.
     *
     * @param path file system destination
     * @return an environment ready for use
     * @deprecated Instead use {@link Builder#open(Path)}
     */
    @Deprecated
    public Env<T> open(final File path) {
      return open(requireNonNull(path).toPath());
    }

    /**
     * Opens the environment with 0664 mode.
     *
     * @param path file system destination
     * @param flags the flags for this new environment
     * @return an environment ready for use
     * @deprecated Instead use {@link Builder#open(Path)} and {@link Builder#flags(EnvFlags...)}.
     *     <p>If this method is on the hot path, then it is recommended to create and hold a {@link
     *     EnvFlagSet} as a static variable then pass that in, rather than passing in multiple
     *     {@link EnvFlags}.
     */
    @Deprecated
    public Env<T> open(final File path, final EnvFlags... flags) {
      flags(flags);
      return open(requireNonNull(path).toPath());
    }

    /**
     * Opens the environment.
     *
     * @param path file system destination
     * @return an environment ready for use
     */
    public Env<T> open(final Path path) {
      requireNonNull(path);
      if (opened) {
        throw new AlreadyOpenException();
      }
      opened = true;
      final Pointer envSlot = outSlot();
      checkRc(LIB.mdb_env_create(envSlot));
      final long ptr = envSlot.getAddress(0);
      try {
        checkRc(LIB.mdb_env_set_mapsize(ptr, mapSize));
        checkRc(LIB.mdb_env_set_maxdbs(ptr, maxDbs));
        checkRc(LIB.mdb_env_set_maxreaders(ptr, maxReaders));
        final EnvFlagSet flags = flagSetBuilder.build();
        final boolean readOnly = flags.isSet(MDB_RDONLY_ENV);
        final boolean noSubDir = flags.isSet(MDB_NOSUBDIR);
        checkRc(LIB.mdb_env_open(ptr, nativePath(path), flags.mask(), mode));
        return new Env<>(proxy, ptr, readOnly, noSubDir, path, flags);
      } catch (final RuntimeException | Error e) {
        LIB.mdb_env_close(ptr);
        throw e;
      }
    }

    /**
     * Sets the map size in bytes.
     *
     * @param mapSize new limit in bytes
     * @return the builder
     */
    public Builder<T> mapSize(final long mapSize) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      if (mapSize < 0) {
        throw new IllegalArgumentException("Negative value; overflow?");
      }
      this.mapSize = mapSize;
      return this;
    }

    /**
     * Sets the map size in the supplied unit.
     *
     * @param mapSize new map size in the units of byteUnit.
     * @param byteUnit The unit that mapSize is in.
     * @return the builder
     */
    public Builder<T> mapSize(final long mapSize, final ByteUnit byteUnit) {
      requireNonNull(byteUnit);
      if (mapSize < 0) {
        throw new IllegalArgumentException("Negative value; overflow?");
      }
      return mapSize(byteUnit.toBytes(mapSize));
    }

    /**
     * Sets the maximum number of databases (ie {@link Dbi}s permitted.
     *
     * @param dbs new limit
     * @return the builder
     */
    public Builder<T> maxDbs(final int dbs) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      this.maxDbs = dbs;
      return this;
    }

    /**
     * Sets the maximum number of readers permitted.
     *
     * @param readers new limit
     * @return the builder
     */
    public Builder<T> maxReaders(final int readers) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      this.maxReaders = readers;
      return this;
    }

    /**
     * Sets the map size in bytes.
     *
     * @param mapSize new limit in bytes
     * @return the builder
     * @deprecated use {@link #mapSize(long)}
     */
    @Deprecated
    public Builder<T> setMapSize(final long mapSize) {
      return mapSize(mapSize);
    }

    /**
     * Sets the maximum number of databases (ie {@link Dbi}s permitted.
     *
     * @param dbs new limit
     * @return the builder
     * @deprecated use {@link #maxDbs(int)}
     */
    @Deprecated
    public Builder<T> setMaxDbs(final int dbs) {
      return maxDbs(dbs);
    }

    /**
     * Sets the maximum number of readers permitted.
     *
     * @param readers new limit
     * @return the builder
     * @deprecated use {@link #maxReaders(int)}
     */
    @Deprecated
    public Builder<T> setMaxReaders(final int readers) {
      return maxReaders(readers);
    }

    /**
     * Sets the Unix file permissions to use on created files and semaphores, e.g. {@code 0664}. If
     * this method is not called, the default of {@code 0664} will be used.
     *
     * @param mode Unix permissions to set on created files and semaphores
     * @return the builder
     */
    public Builder<T> filePermissions(final int mode) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      this.mode = mode;
      return this;
    }

    /**
     * Sets the flags used to open this {@link Env}, replacing any set before.
     *
     * <p>If this method is on the hot path, then it is recommended to create and hold a {@link
     * EnvFlagSet} as a static variable then pass that in, rather than passing in multiple {@link
     * EnvFlags}.
     *
     * @param envFlags the flags to use. A null array clears them, and null items are ignored.
     * @return this builder instance.
     */
    public Builder<T> flags(final EnvFlags... envFlags) {
      flagSetBuilder.clear();
      if (envFlags != null) {
        Arrays.stream(envFlags).filter(Objects::nonNull).forEach(this.flagSetBuilder::addFlag);
      }
      return this;
    }

    /**
     * Sets the flags used to open this {@link Env}, replacing any set before. Flags chosen
     * conditionally can be collected and passed as {@link EnvFlagSet#of(java.util.Collection)}.
     *
     * @param envFlagSet the flags to use. A null value clears them.
     * @return this builder instance.
     */
    public Builder<T> flags(final EnvFlagSet envFlagSet) {
      flagSetBuilder.clear();
      if (envFlagSet != null) {
        this.flagSetBuilder.setFlags(envFlagSet.flags());
      }
      return this;
    }
  }

  /** File is not a valid LMDB file. */
  public static final class FileInvalidException extends LmdbNativeException {

    static final int MDB_INVALID = -30_793;
    private static final long serialVersionUID = 1L;

    FileInvalidException() {
      super(MDB_INVALID, "File is not a valid LMDB file");
    }
  }

  /** The specified copy destination is invalid. */
  public static final class InvalidCopyDestination extends LmdbException {

    private static final long serialVersionUID = 1L;

    /**
     * Creates a new instance.
     *
     * @param message the reason
     */
    public InvalidCopyDestination(final String message) {
      super(message);
    }
  }

  /** Environment mapsize reached. */
  public static final class MapFullException extends LmdbNativeException {

    static final int MDB_MAP_FULL = -30_792;
    private static final long serialVersionUID = 1L;

    MapFullException() {
      super(MDB_MAP_FULL, "Environment mapsize reached");
    }
  }

  /** Environment maxreaders reached. */
  public static final class ReadersFullException extends LmdbNativeException {

    static final int MDB_READERS_FULL = -30_790;
    private static final long serialVersionUID = 1L;

    ReadersFullException() {
      super(MDB_READERS_FULL, "Environment maxreaders reached");
    }
  }

  /** Environment version mismatch. */
  public static final class VersionMismatchException extends LmdbNativeException {

    static final int MDB_VERSION_MISMATCH = -30_794;
    private static final long serialVersionUID = 1L;

    VersionMismatchException() {
      super(MDB_VERSION_MISMATCH, "Environment version mismatch");
    }
  }
}
