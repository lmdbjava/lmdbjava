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

import static java.lang.Boolean.getBoolean;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.util.Objects.requireNonNull;
import static org.lmdbjava2.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava2.EnvFlags.MDB_RDONLY_ENV;
import static org.lmdbjava2.ResultCodeMapper.checkRc;
import static org.lmdbjava2.internal.Library.MDB_ENVINFO;
import static org.lmdbjava2.internal.Library.MDB_STAT;

import java.lang.foreign.Arena;
import java.lang.foreign.MemoryLayout.PathElement;
import java.lang.foreign.MemorySegment;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.lmdbjava2.internal.Library;
import org.lmdbjava2.internal.SlotPool;

/**
 * An LMDB environment.
 *
 * <p>An environment is created with {@link #create(Arena)}, whose arena holds the native memory the
 * environment keeps for its lifetime: a pool of the slots its transactions and cursors pass to
 * LMDB. LMDB environments are used from many threads, so the arena must be shared: {@link
 * Arena#ofShared()}, {@link Arena#global()} or {@link Arena#ofAuto()}. The caller closes the arena,
 * after closing the environment.
 *
 * <p>Keys and values are {@link MemorySegment}s. Those passed in must be native segments. Those
 * returned point into LMDB's memory map, in the global scope: they are valid until the transaction
 * that returned them ends, or until the next write in it. Using one after that is undefined, as
 * with the <code>org.lmdbjava</code> buffers, and is not checked.
 *
 * <p>Restricted methods of the Foreign Function and Memory API are called, so the application must
 * be run with <code>--enable-native-access</code> for this module, or for <code>ALL-UNNAMED</code>
 * on the class path.
 */
public final class Env implements AutoCloseable {

  /**
   * Java system property name that can be set to disable optional checks, as in <code>
   * org.lmdbjava</code>.
   */
  public static final String DISABLE_CHECKS_PROP = "lmdbjava.disable.checks";

  /** Default {@link Charset} for database names. */
  public static final Charset DEFAULT_NAME_CHARSET = StandardCharsets.UTF_8;

  /**
   * Java system property for how many entries of a {@link CursorIterable} range with a stop key are
   * compared with that key, in a read-only transaction, before the rest of the range is ended by
   * key address instead. In a read-only transaction LMDB keeps each key at a fixed address, so the
   * end of a long range is found once, by a second cursor, and each entry is then recognised by its
   * key's address rather than compared.
   *
   * <ul>
   *   <li>Not set: 32.
   *   <li>0: off for every range, whatever a range sets; a deployment-time off switch.
   *   <li>N &gt; 0: the default for every range. A range can set its own value, including 0 for
   *       off, with {@link KeyRange.RangeBuilder#addressThreshold(int)}.
   * </ul>
   *
   * <p>A negative or non-numeric value makes every {@link Dbi#iterate} call throw an {@link
   * IllegalArgumentException} that names this property, whatever the native library version. Ending
   * by address is used only with LMDB 0.9.x and 1.x, whose read-only transactions keep keys at
   * fixed addresses, so it is off with any other native library version.
   */
  public static final String RANGE_ADDRESS_THRESHOLD_PROP = "lmdbjava.range.address.threshold";

  /** Whether optional checks are enabled. */
  public static final boolean SHOULD_CHECK = !getBoolean(DISABLE_CHECKS_PROP);

  private static final int MAIN_DBI = 1;
  // Field offsets, found once: a path lookup on each call allocates
  private static final long INFO_ME_MAPADDR = offset(MDB_ENVINFO, "me_mapaddr");
  private static final long INFO_ME_MAPSIZE = offset(MDB_ENVINFO, "me_mapsize");
  private static final long INFO_ME_LAST_PGNO = offset(MDB_ENVINFO, "me_last_pgno");
  private static final long INFO_ME_LAST_TXNID = offset(MDB_ENVINFO, "me_last_txnid");
  private static final long INFO_ME_MAXREADERS = offset(MDB_ENVINFO, "me_maxreaders");
  private static final long INFO_ME_NUMREADERS = offset(MDB_ENVINFO, "me_numreaders");
  private static final long STAT_MS_PSIZE = offset(MDB_STAT, "ms_psize");
  private static final long STAT_MS_DEPTH = offset(MDB_STAT, "ms_depth");
  private static final long STAT_MS_BRANCH_PAGES = offset(MDB_STAT, "ms_branch_pages");
  private static final long STAT_MS_LEAF_PAGES = offset(MDB_STAT, "ms_leaf_pages");
  private static final long STAT_MS_OVERFLOW_PAGES = offset(MDB_STAT, "ms_overflow_pages");
  private static final long STAT_MS_ENTRIES = offset(MDB_STAT, "ms_entries");
  // LMDB 1.x stores the terminating NUL of each database name in the unnamed database
  private static final boolean NAMES_END_WITH_NUL = Meta.version().major >= 1;

  // Volatile so that a close on one thread stops native calls through this Env on another
  private volatile boolean closed;
  private final TxnCounter txnCounter = new TxnCounter();
  private final int maxKeySize;
  private final boolean noSubDir;
  private final long ptr;
  private final boolean readOnly;
  private final Path path;
  private final EnvFlagSet envFlagSet;
  private final SlotPool slots;
  private final Arena arena;
  // How each open database was opened, by name (null for the unnamed database): its callback
  // comparator, or NO_CALLBACK. LMDB keeps one comparator per database, so every Dbi on a database
  // with a callback comparator must read through the normal bindings. Used only at open and close.
  private final Map<String, Object> dbiComparators = new HashMap<>();
  private static final Object NO_CALLBACK = new Object();

  private Env(
      final Arena arena,
      final SlotPool slots,
      final long ptr,
      final boolean readOnly,
      final boolean noSubDir,
      final Path path,
      final EnvFlagSet envFlagSet) {
    this.readOnly = readOnly;
    this.noSubDir = noSubDir;
    this.ptr = ptr;
    this.maxKeySize = Library.mdb_env_get_maxkeysize(ptr);
    this.path = path;
    this.envFlagSet = envFlagSet;
    this.slots = slots;
    this.arena = arena;
  }

  /**
   * Creates a builder for an environment whose native memory comes from <code>arena</code>.
   *
   * @param arena a shared arena, closed by the caller after the environment
   * @return a builder
   */
  public static Builder create(final Arena arena) {
    return new Builder(requireNonNull(arena));
  }

  /**
   * Closes this environment, after which no transaction, cursor or value from it may be used.
   *
   * <p>With checks enabled, throws {@link EnvInUseException} if a transaction is still open. The
   * arena is not closed: the caller closes it after this.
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
    Library.mdb_env_close(ptr);
  }

  /**
   * Copies this environment to a path, with no flags.
   *
   * @param path destination: a new file with <code>MDB_NOSUBDIR</code>, else an empty directory
   */
  public void copy(final Path path) {
    copy(path, CopyFlagSet.EMPTY);
  }

  /**
   * Copies this environment to a path.
   *
   * @param path destination: a new file with <code>MDB_NOSUBDIR</code>, else an empty directory
   * @param flags copy flags
   */
  public void copy(final Path path, final CopyFlagSet flags) {
    checkNotClosed();
    requireNonNull(path);
    requireNonNull(flags);
    validatePath(path);
    try (Arena temp = Arena.ofConfined()) {
      final MemorySegment cpath = temp.allocateFrom(path.toAbsolutePath().toString());
      checkRc(Library.mdb_env_copy2(ptr, cpath, flags.getMask()));
    }
  }

  /**
   * Returns the names of the named databases, as bytes.
   *
   * @return the names, in key order
   */
  public List<byte[]> getDbiNames() {
    final List<byte[]> result = new ArrayList<>();
    // The unnamed DB is special so the names of the named DBs are held as keys in it
    try (Txn readTxn = txnRead()) {
      try (Cursor cursor = Cursor.open(readTxn, MAIN_DBI, this, true)) {
        if (!cursor.first()) {
          return Collections.emptyList();
        }
        do {
          result.add(withoutNul(cursor.key().toArray(java.lang.foreign.ValueLayout.JAVA_BYTE)));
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
   * Returns the names of the named databases, decoded with a charset.
   *
   * @param charset the names' charset
   * @return the names, in key order
   */
  public List<String> getDbiNames(final Charset charset) {
    return getDbiNames().stream()
        .map(nameBytes -> Dbi.getNameAsString(nameBytes, charset))
        .collect(Collectors.toList());
  }

  /**
   * Sets the map size. No transaction may be open in this process.
   *
   * @param mapSize new size in bytes
   */
  public void setMapSize(final long mapSize) {
    checkNotClosed();
    if (mapSize < 0) {
      throw new IllegalArgumentException("Negative value; overflow?");
    }
    checkRc(Library.mdb_env_set_mapsize(ptr, mapSize));
  }

  /**
   * Sets the map size. No transaction may be open in this process.
   *
   * @param mapSize new size in <code>byteUnit</code>
   * @param byteUnit unit of <code>mapSize</code>
   */
  public void setMapSize(final long mapSize, final ByteUnit byteUnit) {
    requireNonNull(byteUnit);
    setMapSize(byteUnit.toBytes(mapSize));
  }

  /**
   * Returns the maximum size of a key, and of a value in a <code>MDB_DUPSORT</code> database.
   *
   * @return the maximum size in bytes
   */
  public int getMaxKeySize() {
    return maxKeySize;
  }

  /**
   * Returns information about this environment.
   *
   * @return the information
   */
  public EnvInfo info() {
    checkNotClosed();
    try (Arena temp = Arena.ofConfined()) {
      final MemorySegment info = temp.allocate(MDB_ENVINFO);
      checkRc(Library.mdb_env_info(ptr, info));
      return new EnvInfo(
          info.get(JAVA_LONG, INFO_ME_MAPADDR),
          info.get(JAVA_LONG, INFO_ME_MAPSIZE),
          info.get(JAVA_LONG, INFO_ME_LAST_PGNO),
          info.get(JAVA_LONG, INFO_ME_LAST_TXNID),
          info.get(JAVA_INT, INFO_ME_MAXREADERS),
          info.get(JAVA_INT, INFO_ME_NUMREADERS));
    }
  }

  private static long offset(final java.lang.foreign.StructLayout layout, final String field) {
    return layout.byteOffset(PathElement.groupElement(field));
  }

  static Stat stat(final MemorySegment stat) {
    return new Stat(
        stat.get(JAVA_INT, STAT_MS_PSIZE),
        stat.get(JAVA_INT, STAT_MS_DEPTH),
        stat.get(JAVA_LONG, STAT_MS_BRANCH_PAGES),
        stat.get(JAVA_LONG, STAT_MS_LEAF_PAGES),
        stat.get(JAVA_LONG, STAT_MS_OVERFLOW_PAGES),
        stat.get(JAVA_LONG, STAT_MS_ENTRIES));
  }

  /**
   * Returns whether this environment is closed.
   *
   * @return true if closed
   */
  public boolean isClosed() {
    return closed;
  }

  /**
   * Returns whether this environment was opened with <code>MDB_RDONLY_ENV</code>.
   *
   * @return true if read-only
   */
  public boolean isReadOnly() {
    return readOnly;
  }

  /**
   * Starts building a database handle.
   *
   * @return a builder
   */
  public DbiBuilder createDbi() {
    return new DbiBuilder(this, readOnly);
  }

  /**
   * Returns statistics about the unnamed database.
   *
   * @return the statistics
   */
  public Stat stat() {
    checkNotClosed();
    try (Arena temp = Arena.ofConfined()) {
      final MemorySegment stat = temp.allocate(MDB_STAT);
      checkRc(Library.mdb_env_stat(ptr, stat));
      return stat(stat);
    }
  }

  /**
   * Flushes the data buffers to disk.
   *
   * @param force flush even if the environment was opened with <code>MDB_NOSYNC</code> or <code>
   *     MDB_MAPASYNC</code>
   */
  public void sync(final boolean force) {
    checkNotClosed();
    checkRc(Library.mdb_env_sync(ptr, force ? 1 : 0));
  }

  /**
   * Begins a read-write transaction.
   *
   * @param parent parent transaction, or null for none
   * @return the transaction
   */
  public Txn txn(final Txn parent) {
    checkNotClosed();
    return new Txn(this, parent, TxnFlagSet.EMPTY);
  }

  /**
   * Begins a transaction.
   *
   * @param parent parent transaction, or null for none
   * @param flags transaction flags, or null for none
   * @return the transaction
   */
  public Txn txn(final Txn parent, final TxnFlagSet flags) {
    checkNotClosed();
    return new Txn(this, parent, flags != null ? flags : TxnFlagSet.EMPTY);
  }

  /**
   * Begins a read-only transaction.
   *
   * @return the transaction
   */
  public Txn txnRead() {
    checkNotClosed();
    return new Txn(this, null, TxnFlags.MDB_RDONLY_TXN);
  }

  /**
   * Begins a read-write transaction.
   *
   * @return the transaction
   */
  public Txn txnWrite() {
    checkNotClosed();
    return new Txn(this, null, TxnFlagSet.EMPTY);
  }

  /**
   * Runs work in a read-only transaction, closed afterwards.
   *
   * @param work the work
   */
  public void read(final Consumer<Txn> work) {
    requireNonNull(work);
    try (Txn txn = txnRead()) {
      work.accept(txn);
    }
  }

  /**
   * Runs work in a read-only transaction, closed afterwards, and returns its result.
   *
   * @param work the work
   * @param <R> result type
   * @return the work's result, which must not be a segment from the transaction
   */
  public <R> R readValue(final Function<Txn, R> work) {
    requireNonNull(work);
    try (Txn txn = txnRead()) {
      return work.apply(txn);
    }
  }

  /**
   * Runs work in a read-write transaction, committed afterwards unless the work ended it.
   *
   * @param work the work
   */
  public void write(final Consumer<Txn> work) {
    requireNonNull(work);
    try (Txn txn = txnWrite()) {
      work.accept(txn);
      commitIfReady(txn);
    }
  }

  /**
   * Runs work in a read-write transaction, committed afterwards unless the work ended it, and
   * returns its result.
   *
   * @param work the work
   * @param <R> result type
   * @return the work's result, which must not be a segment from the transaction
   */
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

  /**
   * Checks for stale reader slots and clears them.
   *
   * @return the number of stale slots cleared
   */
  public int readerCheck() {
    checkNotClosed();
    try (Arena temp = Arena.ofConfined()) {
      final MemorySegment dead = temp.allocate(JAVA_INT);
      checkRc(Library.mdb_reader_check(ptr, dead));
      return dead.get(JAVA_INT, 0);
    }
  }

  TxnCounter txnCounter() {
    return txnCounter;
  }

  SlotPool slots() {
    return slots;
  }

  /**
   * Records how a database is being opened and returns the callback comparator it already has. An
   * entry this open adds is recorded in <code>txn</code>, which removes it if it aborts, as LMDB
   * then closes the handle.
   *
   * @param txn the transaction opening the database
   * @param name the database name, or null for the unnamed database
   * @param callback the callback comparator this open sets, or null if it sets none
   * @return the callback comparator an earlier open set, or null if none did
   * @throws IllegalStateException if this open sets a callback comparator on a database already
   *     open without one, whose {@link Dbi} objects read through the critical bindings
   */
  Comparator<MemorySegment> registerDbi(
      final Txn txn, final byte[] name, final Comparator<MemorySegment> callback) {
    final String key = dbiKey(name);
    synchronized (dbiComparators) {
      final Object existing = dbiComparators.get(key);
      if (existing == null) {
        dbiComparators.put(key, callback == null ? NO_CALLBACK : callback);
        txn.openedDbi(key);
        return null;
      }
      if (existing == NO_CALLBACK) {
        if (callback != null) {
          throw new IllegalStateException(
              "Database "
                  + key
                  + " is already open without a callback comparator, so cannot be opened with"
                  + " one: close it first");
        }
        return null;
      }
      if (callback != null) {
        // LMDB now calls this comparator, so later opens take it
        dbiComparators.put(key, callback);
      }
      @SuppressWarnings("unchecked")
      final Comparator<MemorySegment> earlier = (Comparator<MemorySegment>) existing;
      return earlier;
    }
  }

  /** Forgets how a database was opened, once its handle is closed. */
  void unregisterDbi(final byte[] name) {
    unregisterDbiKey(dbiKey(name));
  }

  /** Forgets how databases were opened by a transaction that LMDB closed their handles with. */
  void unregisterDbiKeys(final List<String> keys) {
    synchronized (dbiComparators) {
      for (final String key : keys) {
        dbiComparators.remove(key);
      }
    }
  }

  private void unregisterDbiKey(final String key) {
    synchronized (dbiComparators) {
      dbiComparators.remove(key);
    }
  }

  private static String dbiKey(final byte[] name) {
    return name == null ? null : new String(name, StandardCharsets.ISO_8859_1);
  }

  /**
   * Returns the arena this environment was created with, which holds its native memory and outlives
   * it. It is shared, so it suits buffers reused across calls, such as a key buffer per thread.
   *
   * @return the arena
   */
  public Arena arena() {
    return arena;
  }

  long pointer() {
    return ptr;
  }

  EnvFlagSet getEnvFlagSet() {
    return envFlagSet;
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
    if (FileUtil.count(path) > 0) {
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

  /** Builds an {@link Env}. */
  public static final class Builder {

    static final int MAX_READERS_DEFAULT = 126;
    static final long MAP_SIZE_DEFAULT = ByteUnit.MEBIBYTES.toBytes(1);
    static final int POSIX_MODE_DEFAULT = 0664;

    private final Arena arena;
    private long mapSize = MAP_SIZE_DEFAULT;
    private int maxDbs = 1;
    private int maxReaders = MAX_READERS_DEFAULT;
    private boolean opened;
    private int mode = POSIX_MODE_DEFAULT;
    private final AbstractFlagSet.Builder<EnvFlags, EnvFlagSet> flagSetBuilder =
        EnvFlagSet.builder();

    Builder(final Arena arena) {
      this.arena = arena;
    }

    /**
     * Opens the environment.
     *
     * @param path a directory, or with <code>MDB_NOSUBDIR</code> a file
     * @return the environment
     * @throws IllegalArgumentException if the arena is confined to one thread
     */
    public Env open(final Path path) {
      requireNonNull(path);
      if (opened) {
        throw new AlreadyOpenException();
      }
      // Checked once here, on the pool's first block, which transactions reuse: an environment's
      // transactions may run on any thread
      final SlotPool slots = new SlotPool(arena);
      if (!slots.isShared()) {
        throw new IllegalArgumentException(
            "The arena must be shared: Arena.ofShared(), Arena.global() or Arena.ofAuto()");
      }
      opened = true;
      final long ptr;
      try (Arena temp = Arena.ofConfined()) {
        final MemorySegment envSlot = temp.allocate(JAVA_LONG);
        checkRc(Library.mdb_env_create(envSlot));
        ptr = envSlot.get(JAVA_LONG, 0);
        try {
          checkRc(Library.mdb_env_set_mapsize(ptr, mapSize));
          checkRc(Library.mdb_env_set_maxdbs(ptr, maxDbs));
          checkRc(Library.mdb_env_set_maxreaders(ptr, maxReaders));
          final EnvFlagSet flags = flagSetBuilder.build();
          final boolean readOnly = flags.isSet(MDB_RDONLY_ENV);
          final boolean noSubDir = flags.isSet(MDB_NOSUBDIR);
          final MemorySegment cpath = temp.allocateFrom(path.toAbsolutePath().toString());
          checkRc(Library.mdb_env_open(ptr, cpath, flags.getMask(), mode));
          return new Env(arena, slots, ptr, readOnly, noSubDir, path, flags);
        } catch (final RuntimeException | Error e) {
          Library.mdb_env_close(ptr);
          throw e;
        }
      }
    }

    /**
     * Sets the map size.
     *
     * @param mapSize size in bytes
     * @return this builder
     */
    public Builder setMapSize(final long mapSize) {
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
     * Sets the map size.
     *
     * @param mapSize size in <code>byteUnit</code>
     * @param byteUnit unit of <code>mapSize</code>
     * @return this builder
     */
    public Builder setMapSize(final long mapSize, final ByteUnit byteUnit) {
      requireNonNull(byteUnit);
      if (mapSize < 0) {
        throw new IllegalArgumentException("Negative value; overflow?");
      }
      return setMapSize(byteUnit.toBytes(mapSize));
    }

    /**
     * Sets the maximum number of named databases.
     *
     * @param dbs maximum number
     * @return this builder
     */
    public Builder setMaxDbs(final int dbs) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      this.maxDbs = dbs;
      return this;
    }

    /**
     * Sets the maximum number of reader slots.
     *
     * @param readers maximum number
     * @return this builder
     */
    public Builder setMaxReaders(final int readers) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      this.maxReaders = readers;
      return this;
    }

    /**
     * Sets the POSIX permissions of new files.
     *
     * @param mode permissions, such as <code>0664</code>
     * @return this builder
     */
    public Builder setFilePermissions(final int mode) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      this.mode = mode;
      return this;
    }

    /**
     * Replaces the environment flags.
     *
     * @param envFlags flags; nulls are ignored
     * @return this builder
     */
    public Builder setEnvFlags(final Collection<EnvFlags> envFlags) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      flagSetBuilder.clear();
      if (envFlags != null) {
        envFlags.stream().filter(Objects::nonNull).forEach(flagSetBuilder::addFlag);
      }
      return this;
    }

    /**
     * Replaces the environment flags.
     *
     * @param envFlags flags; nulls are ignored
     * @return this builder
     */
    public Builder setEnvFlags(final EnvFlags... envFlags) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      flagSetBuilder.clear();
      if (envFlags != null) {
        Arrays.stream(envFlags).filter(Objects::nonNull).forEach(flagSetBuilder::addFlag);
      }
      return this;
    }

    /**
     * Replaces the environment flags.
     *
     * @param envFlagSet flags, or null for none
     * @return this builder
     */
    public Builder setEnvFlags(final EnvFlagSet envFlagSet) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      flagSetBuilder.clear();
      if (envFlagSet != null) {
        flagSetBuilder.setFlags(envFlagSet.getFlags());
      }
      return this;
    }

    /**
     * Adds an environment flag.
     *
     * @param envFlag flag
     * @return this builder
     */
    public Builder addEnvFlag(final EnvFlags envFlag) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      flagSetBuilder.addFlag(envFlag);
      return this;
    }

    /**
     * Adds environment flags.
     *
     * @param envFlagSet flags, or null for none
     * @return this builder
     */
    public Builder addEnvFlags(final EnvFlagSet envFlagSet) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      if (envFlagSet != null) {
        flagSetBuilder.addFlags(envFlagSet.getFlags());
      }
      return this;
    }

    /**
     * Adds environment flags.
     *
     * @param envFlags flags, or null for none
     * @return this builder
     */
    public Builder addEnvFlags(final Collection<EnvFlags> envFlags) {
      if (opened) {
        throw new AlreadyOpenException();
      }
      if (envFlags != null) {
        flagSetBuilder.addFlags(envFlags);
      }
      return this;
    }
  }

  /**
   * The environment cannot close while its transactions are open.
   *
   * <p>Thrown only when checks are enabled. A transaction closed on another thread counts as open
   * until that close happens-before <code>Env.close()</code>, for example through {@link
   * Thread#join()} or {@link java.util.concurrent.ExecutorService#awaitTermination}.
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
