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

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.ref.Reference.reachabilityFence;
import static java.util.Objects.requireNonNull;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.EnvFlags.MDB_RDONLY_ENV;
import static org.lmdbjava.Library.LIB;
import static org.lmdbjava.ResultCodeMapper.checkRc;

import java.io.Serial;
import java.lang.foreign.Arena;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.VarHandle;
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
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Function;

/// An LMDB environment, holding one or more databases ([Dbi]s). It supports one write transaction
/// at a time and many concurrent read transactions.
///
/// <strong>Warning:</strong> LMDB's performance comes from direct memory access, which requires
/// strict adherence to the contracts of environments, databases, transactions and cursors. Misusing
/// them can crash the JVM rather than throw an exception.
///
/// By default, LmdbJava checks some of these contracts, for example refusing to close an
/// environment with open transactions. These checks are a diagnostic aid, not a guarantee, and may
/// be disabled with the [SystemProperties#CHECKS] system property. The caller remains responsible
/// for not closing an environment while it is in use.
public final class Env implements AutoCloseable {

  /// The default [Charset] used to convert DB names from a byte[] to a String or to encode a String
  /// as a byte[]. Only used if not explicit [Charset] is provided.
  public static final Charset DEFAULT_NAME_CHARSET = StandardCharsets.UTF_8;

  /// Indicates whether optional checks should be applied in LmdbJava. Optional checks are only
  /// disabled in critical paths (see package-level Javadocs). Non-critical paths have optional
  /// checks performed at all times, regardless of this property.
  static final boolean SHOULD_CHECK = SystemProperties.allChecks();

  private static final int MAIN_DBI = 1;
  // LMDB 1.x stores the terminating NUL of each database name in the unnamed database
  private static final boolean NAMES_END_WITH_NUL = Meta.version().major() >= 1;

  private static final VarHandle ME_MAPADDR = envInfoHandle("me_mapaddr");
  private static final VarHandle ME_MAPSIZE = envInfoHandle("me_mapsize");
  private static final VarHandle ME_LAST_PGNO = envInfoHandle("me_last_pgno");
  private static final VarHandle ME_LAST_TXNID = envInfoHandle("me_last_txnid");
  private static final VarHandle ME_MAXREADERS = envInfoHandle("me_maxreaders");
  private static final VarHandle ME_NUMREADERS = envInfoHandle("me_numreaders");

  private boolean closed;
  private final TxnCounter txnCounter = new TxnCounter();
  // Scope shared by transactions that do not own one, replaced on remapping and closed with this
  // environment, so their segments never outlive the memory map they point into.
  private volatile Arena sharedScope = SHOULD_CHECK ? Arena.ofShared() : null;
  private final Map<Integer, Callback> comparators = new ConcurrentHashMap<>();
  // Named database slots LMDB keeps for the whole Env, as their opening transaction committed
  private final Set<Integer> openSlots = ConcurrentHashMap.newKeySet();
  // Named database slots opened by each open transaction, by its pointer, which LMDB frees unless
  // the transaction commits. Kept here rather than in Txn, as few transactions open a database.
  private final Map<Long, List<Integer>> newSlots = new ConcurrentHashMap<>();
  private final int maxKeySize;
  private final boolean noSubDir;
  private final MemorySegment ptr;
  private final boolean readOnly;
  private final Path path;
  private final EnvFlagSet envFlagSet;

  private Env(
      final MemorySegment ptr,
      final boolean readOnly,
      final boolean noSubDir,
      final Path path,
      final EnvFlagSet envFlagSet) {
    this.readOnly = readOnly;
    this.noSubDir = noSubDir;
    this.ptr = ptr;
    this.maxKeySize = LIB.mdb_env_get_maxkeysize(ptr);
    this.path = path;
    this.envFlagSet = envFlagSet;
  }

  /// Create a [Builder] for an [Env].
  ///
  /// @return the builder (never null)
  /// @throws IllegalStateException if a [SystemProperties] value is retired or invalid
  public static Builder builder() {
    SystemProperties.requireValid();
    return new Builder();
  }

  void keepComparator(
      final int dbi, final MemorySegment upcall, final Comparator<MemorySegment> order) {
    comparators.put(dbi, new Callback(upcall, order));
  }

  /// The order of the callback comparator LMDB uses for a database, set by an earlier [Dbi], or
  /// null if it has none.
  Comparator<MemorySegment> callbackOrder(final int dbi) {
    final Callback callback = comparators.get(dbi);
    return callback == null ? null : callback.order();
  }

  /// The upcall LMDB was given as a database's callback comparator, or null if it has none.
  MemorySegment callbackUpcall(final int dbi) {
    final Callback callback = comparators.get(dbi);
    return callback == null ? null : callback.upcall();
  }

  void releaseComparator(final int dbi) {
    comparators.remove(dbi);
  }

  boolean isSlotOpen(final int dbi) {
    return openSlots.contains(dbi);
  }

  boolean hasNewSlots() {
    return !newSlots.isEmpty();
  }

  List<Integer> newSlots(final long txn) {
    return newSlots.get(txn);
  }

  void addNewSlots(final long txn, final List<Integer> dbis) {
    newSlots.computeIfAbsent(txn, ignored -> new ArrayList<>()).addAll(dbis);
  }

  List<Integer> takeNewSlots(final long txn) {
    return newSlots.remove(txn);
  }

  void slotsCommitted(final List<Integer> dbis) {
    openSlots.addAll(dbis);
  }

  /// LMDB has freed a named database's slot, so the next database opened may reuse it.
  void slotFreed(final int dbi) {
    openSlots.remove(dbi);
    comparators.remove(dbi);
  }

  /// Close the handle.
  ///
  /// Will silently return if already closed or never opened. Concurrent calls close the native
  /// environment once.
  ///
  /// Before and during this call, the caller must ensure that:
  ///
  /// - every [Txn] obtained from this environment has been closed, and when one was closed on
  ///   another thread, that close happens-before this call
  /// - no other thread is using this environment or any handle derived from it, including opening a
  ///   transaction or reading with [Dbi#get]
  ///
  /// Breaking this contract is undefined behaviour that can crash the JVM, possibly later and on
  /// another thread, rather than throw an exception. `mdb_env_close` unmaps the memory map, so a
  /// transaction still starting or in use on another thread reads freed memory. If an environment
  /// must be closed while readers may be active, serialise the close against them in the
  /// application, for example with a read-write lock where each reader holds the read lock for the
  /// whole of its transaction and the close holds the write lock.
  ///
  /// [AlreadyClosedException] and [EnvInUseException] report some misuse when checks are enabled,
  /// but they are a diagnostic, not a guarantee.
  ///
  /// @throws EnvInUseException if checks are enabled and transactions are still open
  @Override
  public synchronized void close() {
    if (closed) {
      return;
    }
    if (SHOULD_CHECK) {
      txnCounter.close();
      sharedScope.close();
    }
    closed = true;
    LIB.mdb_env_close(ptr);
  }

  Arena sharedScope() {
    return sharedScope;
  }

  /// Copies an LMDB environment to the specified destination path.
  ///
  /// This function may be used to make a backup of an existing environment. No lockfile is created,
  /// since it gets recreated at need.
  ///
  /// If this environment was created using [EnvFlags#MDB_NOSUBDIR], the destination path must not
  /// exist, but it must be possible to create a file at the provided path. Otherwise, the
  /// destination path must be a directory that exists but contains no files.
  ///
  /// Note: This call can trigger significant file size growth if run in parallel with write
  /// transactions, because it employs a read-only transaction. See long-lived transactions under
  /// "Caveats" in the LMDB native documentation.
  ///
  /// @param path writable destination path as described above
  public void copy(final Path path) {
    copy(path, CopyFlagSet.empty());
  }

  /// Copies an LMDB environment to the specified destination path.
  ///
  /// This function may be used to make a backup of an existing environment. No lockfile is created,
  /// since it gets recreated at need.
  ///
  /// If this environment was created using [EnvFlags#MDB_NOSUBDIR], the destination path must not
  /// exist, but it must be possible to create a file at the provided path. Otherwise, the
  /// destination path must be a directory that exists but contains no files.
  ///
  /// Note: This call can trigger significant file size growth if run in parallel with write
  /// transactions, because it employs a read-only transaction. See long-lived transactions under
  /// "Caveats" in the LMDB native documentation.
  ///
  /// @param path writable destination path as described above
  /// @param flags special options for this copy
  public void copy(final Path path, final CopyFlagSet flags) {
    checkNotClosed();
    requireNonNull(path);
    requireNonNull(flags);
    validatePath(path);
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment nativePath = arena.allocateFrom(path.toAbsolutePath().toString());
      checkRc(LIB.mdb_env_copy2(ptr, nativePath, flags.mask()));
    }
  }

  /// Obtain the DBI names.
  ///
  /// This method is only compatible with [Env]s that use named databases. If an unnamed [Dbi] is
  /// being used to store data, this method will attempt to return all such keys from the unnamed
  /// database.
  ///
  /// This method must not be called from concurrent threads.
  ///
  /// @return a list of DBI names (never null)
  public List<byte[]> dbiNames() {
    final List<byte[]> result = new ArrayList<>();
    // The unnamed DB is special so the names of the named DBs are held as keys in it.
    // Opening the unnamed DB would reset its callback comparator, so use LMDB's handle for it
    try (final Txn readTxn = txnRead()) {
      final MemorySegment cursorPtr = Arena.ofAuto().allocate(ADDRESS);
      checkRc(LIB.mdb_cursor_open(readTxn.pointer(), MAIN_DBI, cursorPtr.address()));
      reachabilityFence(cursorPtr);
      try (final Cursor cursor = new Cursor(cursorPtr.get(JAVA_LONG, 0), MAIN_DBI, readTxn, this)) {
        if (!cursor.first()) {
          return Collections.emptyList();
        }
        do {
          final byte[] name = cursor.key().toArray(JAVA_BYTE);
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

  /// Obtain the DBI names.
  ///
  /// This method is only compatible with [Env]s that use named databases. If an unnamed [Dbi] is
  /// being used to store data, this method will attempt to return all such keys from the unnamed
  /// database.
  ///
  /// This method must not be called from concurrent threads.
  ///
  /// @param charset the [Charset] used to decode the names
  /// @return a list of DBI names (never null)
  public List<String> dbiNames(final Charset charset) {
    final List<byte[]> dbiNames = dbiNames();
    return dbiNames.stream().map(nameBytes -> Dbi.nameAsString(nameBytes, charset)).toList();
  }

  /// Set the size of the data memory map.
  ///
  /// LMDB requires that no transaction is open in this process, as the map may move and leave their
  /// keys and values pointing at memory that is no longer mapped. With checks enabled, this method
  /// refuses while any is open. With checks disabled, nothing stops the call, and reading a key or
  /// value that an open transaction returned may then crash the JVM.
  ///
  /// @param mapSize the new size, in bytes
  /// @throws EnvInUseException if checks are enabled and transactions are still open
  public void setMapSize(final long mapSize) {
    checkNotClosed();
    if (SHOULD_CHECK) {
      final long open = txnCounter.open();
      if (open != 0) {
        throw new EnvInUseException(open);
      }
    }
    if (mapSize < 0) {
      throw new IllegalArgumentException("Negative value; overflow?");
    }
    final Arena old = sharedScope;
    if (old != null) {
      old.close();
    }
    try {
      checkRc(LIB.mdb_env_set_mapsize(ptr, mapSize));
    } finally {
      if (old != null) {
        sharedScope = Arena.ofShared();
      }
    }
  }

  /// Set the size of the data memory map. No transaction may be open in this process, as for
  /// [#setMapSize(long)].
  ///
  /// @param mapSize new map size in the units of byteUnit.
  /// @param byteUnit The unit that mapSize is in.
  public void setMapSize(final long mapSize, final ByteUnit byteUnit) {
    requireNonNull(byteUnit);
    setMapSize(byteUnit.toBytes(mapSize));
  }

  /// Get the maximum size of keys and [DbiFlags#MDB_DUPSORT] data we can write.
  ///
  /// @return the maximum size of keys.
  public int maxKeySize() {
    return maxKeySize;
  }

  private static VarHandle envInfoHandle(final String field) {
    return Library.MDB_ENVINFO.varHandle(MemoryLayout.PathElement.groupElement(field));
  }

  /// Return information about this environment.
  ///
  /// @return an immutable information object.
  public EnvInfo info() {
    checkNotClosed();
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment info = arena.allocate(Library.MDB_ENVINFO);
      checkRc(LIB.mdb_env_info(ptr, info));
      return new EnvInfo(
          (long) ME_LAST_PGNO.get(info, 0L),
          (long) ME_LAST_TXNID.get(info, 0L),
          ((MemorySegment) ME_MAPADDR.get(info, 0L)).address(),
          (long) ME_MAPSIZE.get(info, 0L),
          (int) ME_MAXREADERS.get(info, 0L),
          (int) ME_NUMREADERS.get(info, 0L));
    }
  }

  /// Indicates whether this environment has been closed.
  ///
  /// @return true if closed
  public boolean isClosed() {
    return closed;
  }

  /// Indicates if this environment was opened with [EnvFlags#MDB_RDONLY_ENV].
  ///
  /// @return true if read-only
  public boolean isReadOnly() {
    return readOnly;
  }

  /// Returns a builder for creating and opening a [Dbi] instance in this [Env].
  ///
  /// The flag [DbiFlags#MDB_CREATE] needs to be set on the builder if you need to create a new
  /// database before opening it.
  ///
  /// @return A new builder instance for creating/opening a [Dbi].
  public DbiBuilder dbiBuilder() {
    return new DbiBuilder(this, readOnly);
  }

  /// Return statistics about this environment.
  ///
  /// @return an immutable statistics object.
  public Stat stat() {
    checkNotClosed();
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment stat = arena.allocate(Library.MDB_STAT);
      checkRc(LIB.mdb_env_stat(ptr, stat));
      return Stat.of(stat);
    }
  }

  /// Flushes the data buffers to disk.
  ///
  /// @param force force a synchronous flush (otherwise if the environment has the
  ///   [EnvFlags#MDB_NOSYNC] flag set the flushes will be omitted, and with [EnvFlags#MDB_MAPASYNC]
  ///   they will be asynchronous)
  public void sync(final boolean force) {
    checkNotClosed();
    final int f = force ? 1 : 0;
    checkRc(LIB.mdb_env_sync(ptr, f));
  }

  /// Obtain a read-write transaction with the requested parent.
  ///
  /// A parent must be ready. LMDB frees a committed or aborted transaction, and the next
  /// transaction may reuse its memory, so a child begun on it would be nested in that unrelated
  /// transaction.
  ///
  /// @param parent parent transaction (it may be null if no parent)
  /// @return a transaction (never null)
  /// @throws Txn.NotReadyException if the parent has been committed or aborted
  public Txn txn(final Txn parent) {
    checkNotClosed();
    return new Txn(this, parent, TxnFlagSet.empty());
  }

  /// Obtain a transaction with the requested parent and flags.
  ///
  /// A parent must be ready. LMDB frees a committed or aborted transaction, and the next
  /// transaction may reuse its memory, so a child begun on it would be nested in that unrelated
  /// transaction.
  ///
  /// @param parent parent transaction (it may be null if no parent)
  /// @param flags applicable flags, may be null for none. If the set of flags is used frequently it
  ///   is recommended to hold a static instance of the [TxnFlagSet] for re-use.
  /// @return a transaction (never null)
  /// @throws Txn.NotReadyException if the parent has been committed or aborted
  public Txn txn(final Txn parent, final TxnFlagSet flags) {
    checkNotClosed();
    return new Txn(this, parent, flags != null ? flags : TxnFlagSet.empty());
  }

  /// Obtain a read-only transaction.
  ///
  /// @return a read-only transaction
  public Txn txnRead() {
    checkNotClosed();
    return new Txn(this, null, TxnFlags.MDB_RDONLY_TXN);
  }

  /// Obtain a read-write transaction.
  ///
  /// @return a read-write transaction
  public Txn txnWrite() {
    checkNotClosed();
    return new Txn(this, null, TxnFlagSet.empty());
  }

  /// Runs `work` in a new read-only transaction, which is closed when `work` returns or throws.
  ///
  /// Segments obtained from the transaction, such as the value returned by [Dbi#get(Txn,
  /// MemorySegment)], point into LMDB-owned memory that is only valid until the transaction closes,
  /// so copy any data needed afterwards inside `work`.
  ///
  /// @param work the work to run (not null)
  public void read(final Consumer<Txn> work) {
    requireNonNull(work);
    try (Txn txn = txnRead()) {
      work.accept(txn);
    }
  }

  /// Runs `work` in a new read-only transaction, which is closed when `work` returns or throws, and
  /// returns its result.
  ///
  /// The result must not be, or contain, a buffer obtained from the transaction, such as the value
  /// returned by [Dbi#get(Txn, MemorySegment)]: that memory is only valid until the transaction
  /// closes, which happens before this method returns. Return a copy instead.
  ///
  /// @param work the work to run (not null)
  /// @param <R> result type
  /// @return the result of `work`
  public <R> R readValue(final Function<Txn, R> work) {
    requireNonNull(work);
    try (Txn txn = txnRead()) {
      return work.apply(txn);
    }
  }

  /// Runs `work` in a new read-write transaction, then commits it.
  ///
  /// If `work` throws, the transaction is aborted and the exception propagates, so throwing is the
  /// way to discard the writes. If `work` commits or aborts the transaction itself, it is not
  /// committed again.
  ///
  /// @param work the work to run (not null)
  public void write(final Consumer<Txn> work) {
    requireNonNull(work);
    try (Txn txn = txnWrite()) {
      work.accept(txn);
      commitIfReady(txn);
    }
  }

  /// Runs `work` in a new read-write transaction, commits it and returns the result of `work`.
  ///
  /// If `work` throws, the transaction is aborted and the exception propagates, so throwing is the
  /// way to discard the writes. If `work` commits or aborts the transaction itself, it is not
  /// committed again. As with [#readValue(Function)], the result must not be, or contain, a buffer
  /// obtained from the transaction.
  ///
  /// @param work the work to run (not null)
  /// @param <R> result type
  /// @return the result of `work`
  public <R> R writeValue(final Function<Txn, R> work) {
    requireNonNull(work);
    try (Txn txn = txnWrite()) {
      final R result = work.apply(txn);
      commitIfReady(txn);
      return result;
    }
  }

  private static void commitIfReady(final Txn txn) {
    if (txn.getState() == Txn.State.READY) {
      txn.commit();
    }
  }

  TxnCounter txnCounter() {
    return txnCounter;
  }

  MemorySegment pointer() {
    return ptr;
  }

  void checkNotClosed() {
    if (closed) {
      throw new AlreadyClosedException();
    }
  }

  private void validateDirectoryEmpty(final Path path) {
    if (!Files.exists(path)) {
      throw new InvalidCopyDestinationException("Path does not exist");
    }
    if (!Files.isDirectory(path)) {
      throw new InvalidCopyDestinationException("Path must be a directory");
    }
    final long fileCount = FileUtil.count(path);
    if (fileCount > 0) {
      throw new InvalidCopyDestinationException("Path must contain no files");
    }
  }

  private void validatePath(final Path path) {
    if (noSubDir) {
      if (Files.exists(path)) {
        throw new InvalidCopyDestinationException(
            "Path must not exist for " + EnvFlags.MDB_NOSUBDIR.name());
      }
      return;
    }
    validateDirectoryEmpty(path);
  }

  /// Check for stale entries in the reader lock table, and clear them.
  ///
  /// @return the number of stale entries cleared
  public int readerCheck() {
    checkNotClosed();
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment dead = arena.allocate(JAVA_INT);
      checkRc(LIB.mdb_reader_check(ptr, dead));
      return dead.get(JAVA_INT, 0);
    }
  }

  /// For testing use.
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

  /// The environment cannot close while its transactions are open.
  ///
  /// Thrown only when checks are enabled. A transaction closed on another thread counts as open
  /// until that close happens-before [Env#close()], for example through [Thread#join()] or
  /// [java.util.concurrent.ExecutorService#awaitTermination].
  public static final class EnvInUseException extends LmdbException {

    @Serial private static final long serialVersionUID = 1L;

    /// Creates a new instance.
    ///
    /// @param open number of open transactions
    public EnvInUseException(final long open) {
      super("Environment has " + open + " open transactions");
    }
  }

  /// Object has already been closed and the operation is therefore prohibited.
  ///
  /// Detection is best-effort: it is not reliable when another thread closes the [Env], and does
  /// not occur when checks are disabled.
  public static final class AlreadyClosedException extends LmdbException {

    @Serial private static final long serialVersionUID = 1L;

    /// Creates a new instance.
    public AlreadyClosedException() {
      super("Environment has already been closed");
    }
  }

  /// Object has already been opened and the operation is therefore prohibited.
  public static final class AlreadyOpenException extends LmdbException {

    @Serial private static final long serialVersionUID = 1L;

    /// Creates a new instance.
    public AlreadyOpenException() {
      super("Environment has already been opened");
    }
  }

  /// Builder for configuring and opening Env.
  public static final class Builder {

    static final int MAX_READERS_DEFAULT = 126;
    static final long MAP_SIZE_DEFAULT = ByteUnit.MEBIBYTES.toBytes(1);

    @SuppressWarnings("OctalInteger")
    static final int POSIX_MODE_DEFAULT = 0_664;

    private long mapSize = MAP_SIZE_DEFAULT;
    private int maxDbs = 1;
    private int maxReaders = MAX_READERS_DEFAULT;
    private boolean opened;
    private int mode = POSIX_MODE_DEFAULT;
    private final AbstractFlagSet.Builder<EnvFlags, EnvFlagSet> flagSetBuilder =
        EnvFlagSetImpl.builder();

    Builder() {}

    /// Opens the environment.
    ///
    /// @param path file system destination
    /// @return an environment ready for use
    public Env open(final Path path) {
      requireNonNull(path);
      if (opened) {
        throw new AlreadyOpenException();
      }
      final MemorySegment ptr;
      try (Arena arena = Arena.ofConfined()) {
        final MemorySegment envPtr = arena.allocate(ADDRESS);
        checkRc(LIB.mdb_env_create(envPtr));
        ptr = envPtr.get(ADDRESS, 0);
      }
      try {
        checkRc(LIB.mdb_env_set_mapsize(ptr, mapSize));
        checkRc(LIB.mdb_env_set_maxdbs(ptr, maxDbs));
        checkRc(LIB.mdb_env_set_maxreaders(ptr, maxReaders));
        final EnvFlagSet flags = flagSetBuilder.build();
        final boolean readOnly = flags.isSet(MDB_RDONLY_ENV);
        final boolean noSubDir = flags.isSet(MDB_NOSUBDIR);
        try (Arena arena = Arena.ofConfined()) {
          final MemorySegment nativePath = arena.allocateFrom(path.toAbsolutePath().toString());
          checkRc(LIB.mdb_env_open(ptr, nativePath, flags.mask(), mode));
        }
        final Env env = new Env(ptr, readOnly, noSubDir, path, flags);
        // Only now, so a failed open, such as on a missing directory, can be retried
        opened = true;
        return env;
      } catch (final RuntimeException | Error e) {
        LIB.mdb_env_close(ptr);
        throw e;
      }
    }

    /// Sets the map size in bytes.
    ///
    /// @param mapSize new limit in bytes
    /// @return the builder
    public Builder mapSize(final long mapSize) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      if (mapSize < 0) {
        throw new IllegalArgumentException("Negative value; overflow?");
      }
      this.mapSize = mapSize;
      return this;
    }

    /// Sets the map size in the supplied unit.
    ///
    /// @param mapSize new map size in the units of byteUnit.
    /// @param byteUnit The unit that mapSize is in.
    /// @return the builder
    public Builder mapSize(final long mapSize, final ByteUnit byteUnit) {
      requireNonNull(byteUnit);
      if (mapSize < 0) {
        throw new IllegalArgumentException("Negative value; overflow?");
      }
      return mapSize(byteUnit.toBytes(mapSize));
    }

    /// Sets the maximum number of databases (ie [Dbi]s) permitted.
    ///
    /// @param dbs new limit
    /// @return the builder
    public Builder maxDbs(final int dbs) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      this.maxDbs = dbs;
      return this;
    }

    /// Sets the maximum number of readers permitted.
    ///
    /// @param readers new limit
    /// @return the builder
    public Builder maxReaders(final int readers) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      this.maxReaders = readers;
      return this;
    }

    /// Sets the Unix file permissions to use on created files and semaphores, e.g. `0664`. If this
    /// method is not called, the default of `0664` will be used.
    ///
    /// @param mode Unix permissions to set on created files and semaphores
    /// @return the builder
    public Builder filePermissions(final int mode) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      this.mode = mode;
      return this;
    }

    /// Sets all the flags used to open this [Env].
    ///
    /// @param envFlags The flags to use. Clears any existing flags. A null value results in no
    ///   flags being set.
    /// @return this builder instance.
    public Builder flags(final EnvFlags... envFlags) {
      flagSetBuilder.clear();
      if (envFlags != null) {
        Arrays.stream(envFlags).filter(Objects::nonNull).forEach(this.flagSetBuilder::addFlag);
      }
      return this;
    }

    /// Sets the flags used to open this [Env], replacing any set before. Flags chosen conditionally
    /// can be collected and passed as [EnvFlagSet#of(java.util.Collection)].
    ///
    /// @param envFlagSet the flags to use. A null value clears them.
    /// @return this builder instance.
    public Builder flags(final EnvFlagSet envFlagSet) {
      flagSetBuilder.clear();
      if (envFlagSet != null) {
        this.flagSetBuilder.setFlags(envFlagSet.flags());
      }
      return this;
    }
  }

  /// File is not a valid LMDB file, or is in the file format of another LMDB major version.
  public static final class FileInvalidException extends LmdbNativeException {

    static final int MDB_INVALID = -30_793;
    @Serial private static final long serialVersionUID = 1L;

    FileInvalidException() {
      super(MDB_INVALID, message(Meta.version().major()));
    }

    static String message(final int major) {
      final String invalid = "File is not a valid LMDB file";
      if (major >= 1) {
        return invalid
            + ". If LMDB 0.9 wrote it, LMDB 1.x cannot open it: use a 0.9 release of"
            + " org.lmdbjava:native or set lmdbjava.library.path to an LMDB 0.9 library, or"
            + " migrate it with LMDB 0.9's mdb_dump and LMDB 1.x's mdb_load";
      }
      return invalid
          + ". If LMDB 1.x wrote it, LMDB 0.9 cannot open it: use a 1.x release of"
          + " org.lmdbjava:native";
    }
  }

  /// The specified copy destination is invalid.
  public static final class InvalidCopyDestinationException extends LmdbException {

    @Serial private static final long serialVersionUID = 1L;

    /// Creates a new instance.
    ///
    /// @param message the reason
    public InvalidCopyDestinationException(final String message) {
      super(message);
    }
  }

  /// Environment mapsize reached.
  public static final class MapFullException extends LmdbNativeException {

    static final int MDB_MAP_FULL = -30_792;
    @Serial private static final long serialVersionUID = 1L;

    MapFullException() {
      super(MDB_MAP_FULL, "Environment mapsize reached");
    }
  }

  /// Environment maxreaders reached.
  public static final class ReadersFullException extends LmdbNativeException {

    static final int MDB_READERS_FULL = -30_790;
    @Serial private static final long serialVersionUID = 1L;

    ReadersFullException() {
      super(MDB_READERS_FULL, "Environment maxreaders reached");
    }
  }

  /// Environment version mismatch.
  public static final class VersionMismatchException extends LmdbNativeException {

    static final int MDB_VERSION_MISMATCH = -30_794;
    @Serial private static final long serialVersionUID = 1L;

    VersionMismatchException() {
      super(MDB_VERSION_MISMATCH, "Environment version mismatch");
    }
  }

  /// A callback comparator's upcall, kept reachable while LMDB may call it, and its order.
  private record Callback(MemorySegment upcall, Comparator<MemorySegment> order) {}
}
