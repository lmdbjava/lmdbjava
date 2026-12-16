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
package org.lmdbjava.migrate;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static org.lmdbjava.migrate.Lmdb.MDB_APPEND;
import static org.lmdbjava.migrate.Lmdb.MDB_APPENDDUP;
import static org.lmdbjava.migrate.Lmdb.MDB_CREATE;
import static org.lmdbjava.migrate.Lmdb.MDB_DUPSORT;
import static org.lmdbjava.migrate.Lmdb.MDB_FIRST;
import static org.lmdbjava.migrate.Lmdb.MDB_KEYEXIST;
import static org.lmdbjava.migrate.Lmdb.MDB_MAP_FULL;
import static org.lmdbjava.migrate.Lmdb.MDB_NEXT;
import static org.lmdbjava.migrate.Lmdb.MDB_NEXT_DUP;
import static org.lmdbjava.migrate.Lmdb.MDB_NEXT_NODUP;
import static org.lmdbjava.migrate.Lmdb.MDB_NOSUBDIR;
import static org.lmdbjava.migrate.Lmdb.MDB_NOSYNC;
import static org.lmdbjava.migrate.Lmdb.MDB_RDONLY;
import static org.lmdbjava.migrate.Lmdb.PERSISTENT_DB_FLAGS;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Copies an LMDB 0.9 environment to a new LMDB 1.x environment, in this JVM.
 *
 * <p>LMDB 1.x cannot open LMDB 0.9 files. This class bundles both libraries, reads every database
 * of the old environment through LMDB 0.9 in one read transaction, and appends its entries in
 * stored order through LMDB 1.x. Every database is copied with its flags, including entries kept
 * directly in the unnamed database beside named ones.
 *
 * <p>A database the application opened with a callback comparator is stored in that comparator's
 * order, which LMDB cannot know. Pass the same comparator with {@link
 * Options#keyOrder(String, Comparator)}, and {@link Options#dupOrder(String, Comparator)} for one
 * set with {@code mdb_set_dupsort}. Without it the copy stops with {@link IllegalStateException}
 * naming the database, rather than writing it in the wrong order.
 *
 * <p>Stop writing to the old environment first: changes made during the copy are not copied. The
 * new environment is written beside the destination and moved into place only once complete and
 * synced, so a failed copy leaves nothing at the destination. Run the copy before the application
 * opens either environment, as LMDB does not allow one environment to be opened twice in a
 * process.
 *
 * <p>Run with {@code --enable-native-access=ALL-UNNAMED}.
 */
public final class Migrate {

  /** What to copy with. */
  public static final class Options {
    private final Map<String, Comparator<MemorySegment>> keyOrder = new HashMap<>();
    private final Map<String, Comparator<MemorySegment>> dupOrder = new HashMap<>();
    private long batch = 100_000;
    private long mapSize;

    /**
     * The order a database's keys are stored in, for one opened with a callback comparator.
     *
     * @param database its name decoded as UTF-8, or "" for the unnamed database
     * @param order the comparator, given each key's bytes
     * @return these options
     */
    public Options keyOrder(final String database, final Comparator<MemorySegment> order) {
      keyOrder.put(database, order);
      return this;
    }

    /**
     * The order a database's duplicate values are stored in, for one set with {@code
     * mdb_set_dupsort}.
     *
     * @param database its name, or "" for the unnamed database
     * @param order the comparator, given each value's bytes
     * @return these options
     */
    public Options dupOrder(final String database, final Comparator<MemorySegment> order) {
      dupOrder.put(database, order);
      return this;
    }

    /**
     * Entries written per transaction, 100,000 by default.
     *
     * @param entries a positive count
     * @return these options
     */
    public Options batch(final long entries) {
      if (entries <= 0) {
        throw new IllegalArgumentException("batch must be positive");
      }
      batch = entries;
      return this;
    }

    /**
     * The new environment's map size. By default it is the old one's, which a copy usually fits
     * in, as appending in order fills pages more fully than random writes did.
     *
     * @param bytes the size, as for {@code mdb_env_set_mapsize}
     * @return these options
     */
    public Options mapSize(final long bytes) {
      if (bytes <= 0) {
        throw new IllegalArgumentException("mapSize must be positive");
      }
      mapSize = bytes;
      return this;
    }
  }

  /**
   * A database that was copied.
   *
   * @param name its name decoded as UTF-8, or null for the unnamed database
   * @param flags its LMDB flags, such as {@code MDB_DUPSORT}
   * @param entries entries copied, counting each duplicate; for the unnamed database, those
   *     beside the names of named databases
   */
  public record Database(String name, int flags, long entries) {}

  private Migrate() {}

  /**
   * Returns new, empty options.
   *
   * @return options
   */
  public static Options options() {
    return new Options();
  }

  /**
   * Copies an environment with default options.
   *
   * @param from the LMDB 0.9 environment: a directory, or a file opened with {@code
   *     MDB_NOSUBDIR}
   * @param to where to create the LMDB 1.x environment, in the same layout; must not exist
   * @return the databases copied
   * @throws IllegalStateException if a database is not in LMDB's order and no comparator was given
   */
  public static List<Database> copy(final Path from, final Path to) {
    return copy(from, to, options());
  }

  /**
   * Copies an environment.
   *
   * @param from the LMDB 0.9 environment: a directory, or a file opened with {@code
   *     MDB_NOSUBDIR}
   * @param to where to create the LMDB 1.x environment, in the same layout; must not exist
   * @param options comparators and batch size
   * @return the databases copied
   * @throws IllegalStateException if a database is not in LMDB's order and no comparator was given
   */
  public static List<Database> copy(final Path from, final Path to, final Options options) {
    if (Files.exists(to)) {
      throw new IllegalArgumentException(to + " already exists");
    }
    final boolean noSubdir = !Files.isDirectory(from);
    final Path tmp = to.resolveSibling(to.getFileName() + ".migrating");
    delete(tmp, noSubdir);
    try {
      final List<Database> copied = copyTo(from, tmp, noSubdir, options);
      if (noSubdir) {
        Files.move(tmp, to, StandardCopyOption.ATOMIC_MOVE);
        Files.deleteIfExists(lockFile(tmp));
      } else {
        Files.deleteIfExists(tmp.resolve("lock.mdb"));
        Files.move(tmp, to, StandardCopyOption.ATOMIC_MOVE);
      }
      return copied;
    } catch (final IOException e) {
      delete(tmp, noSubdir);
      throw new java.io.UncheckedIOException(e);
    } catch (final RuntimeException | Error e) {
      delete(tmp, noSubdir);
      throw e;
    } catch (final Throwable t) {
      delete(tmp, noSubdir);
      throw new IllegalStateException(t);
    }
  }

  /**
   * Checks that an LMDB 1.x environment holds exactly what an LMDB 0.9 one does: every database,
   * its flags, and every entry with its value, in stored order.
   *
   * @param from the LMDB 0.9 environment
   * @param to the LMDB 1.x environment
   * @return the databases compared
   * @throws IllegalStateException at the first difference
   */
  public static List<Database> verify(final Path from, final Path to) {
    try {
      return Verifier.verify(Libraries.OLD, from, Libraries.NEW, to);
    } catch (final RuntimeException | Error e) {
      throw e;
    } catch (final Throwable t) {
      throw new IllegalStateException(t);
    }
  }

  /** The two libraries, loaded once and kept for the JVM's life. */
  static final class Libraries {
    static final Lmdb OLD = Lmdb.load("0.9", Arena.global());
    static final Lmdb NEW = Lmdb.load("1.0", Arena.global());

    private Libraries() {}
  }

  private static Path lockFile(final Path dataFile) {
    return dataFile.resolveSibling(dataFile.getFileName() + "-lock");
  }

  private static void delete(final Path tmp, final boolean noSubdir) {
    try {
      if (noSubdir) {
        Files.deleteIfExists(tmp);
        Files.deleteIfExists(lockFile(tmp));
      } else if (Files.isDirectory(tmp)) {
        try (Stream<Path> files = Files.list(tmp)) {
          for (final Path f : (Iterable<Path>) files::iterator) {
            Files.delete(f);
          }
        }
        Files.delete(tmp);
      }
    } catch (final IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  private static List<Database> copyTo(
      final Path src, final Path dst, final boolean noSubdir, final Options options)
      throws Throwable {
    final Lmdb from = Libraries.OLD;
    final Lmdb to = Libraries.NEW;
    final int layout = noSubdir ? MDB_NOSUBDIR : 0;
    final List<Database> copied = new ArrayList<>();
    try (Arena arena = Arena.ofConfined()) {
      final List<byte[]> names = databaseNames(from, src, layout, arena);
      final MemorySegment srcEnv = from.envCreate(arena);
      final MemorySegment dstEnv = to.envCreate(arena);
      try {
        from.envSetMaxdbs(srcEnv, Math.max(1, names.size()));
        from.envOpen(srcEnv, src, layout | MDB_RDONLY, arena);
        to.envSetMaxdbs(dstEnv, Math.max(1, names.size()));
        final long mapSize = options.mapSize > 0 ? options.mapSize : from.mapSize(srcEnv, arena);
        to.envSetMapsize(dstEnv, mapSize);
        if (!noSubdir) {
          Files.createDirectories(dst);
        }
        // No sync per commit: one sync at the end, and a failed copy is deleted
        to.envOpen(dstEnv, dst, layout | MDB_NOSYNC, arena);

        // One read transaction sees the whole source at one point in time
        final MemorySegment srcTxn = from.txnBegin(srcEnv, MDB_RDONLY, arena);
        try {
          // The unnamed database first: its own entries, skipping the names of databases
          final int main = from.dbiOpen(srcTxn, MemorySegment.NULL, 0, arena);
          final Set<ByteBuffer> nameSet = new HashSet<>();
          for (final byte[] name : names) {
            nameSet.add(ByteBuffer.wrap(name));
          }
          copied.add(copyDb(from, srcTxn, main, to, dstEnv, null, nameSet, options, arena));
          for (final byte[] name : names) {
            final int dbi = from.dbiOpen(srcTxn, cString(name, arena), 0, arena);
            copied.add(copyDb(from, srcTxn, dbi, to, dstEnv, name, Set.of(), options, arena));
          }
        } catch (final Lmdb.LmdbError e) {
          if (e.rc == MDB_MAP_FULL) {
            throw new IllegalStateException(
                "The new environment's map of "
                    + mapSize
                    + " bytes is full: pass a larger one with Options.mapSize",
                e);
          }
          throw e;
        } finally {
          from.txnAbort(srcTxn);
        }
        to.envSync(dstEnv);
      } finally {
        to.envClose(dstEnv);
        from.envClose(srcEnv);
      }
    }
    return Collections.unmodifiableList(copied);
  }

  /**
   * The named databases: keys of the unnamed database whose value is a database record and that
   * LMDB opens as a database. In LMDB 0.9 a name is stored without a terminating zero byte. Names
   * are bytes, as LmdbJava's {@code setDbName(byte[])} allows any.
   */
  static List<byte[]> databaseNames(
      final Lmdb lib, final Path path, final int layout, final Arena arena) throws Throwable {
    final List<byte[]> candidates = new ArrayList<>();
    final MemorySegment env = lib.envCreate(arena);
    try {
      lib.envOpen(env, path, layout | MDB_RDONLY, arena);
      final MemorySegment txn = lib.txnBegin(env, MDB_RDONLY, arena);
      try {
        final int main = lib.dbiOpen(txn, MemorySegment.NULL, 0, arena);
        final MemorySegment cursor = lib.cursorOpen(txn, main, arena);
        final MemorySegment key = arena.allocate(16);
        final MemorySegment val = arena.allocate(16);
        boolean more = lib.cursorGet(cursor, key, val, MDB_FIRST);
        while (more) {
          final byte[] bytes = Lmdb.bytes(key).toArray(JAVA_BYTE);
          // A database's record is its 48-byte MDB_db, and its name has no zero byte
          if (Lmdb.bytes(val).byteSize() == DB_RECORD_SIZE && indexOfZero(bytes) < 0) {
            candidates.add(bytes);
          }
          more = lib.cursorGet(cursor, key, val, MDB_NEXT);
        }
        lib.cursorClose(cursor);
      } finally {
        lib.txnAbort(txn);
      }
    } finally {
      lib.envClose(env);
    }
    if (candidates.isEmpty()) {
      return candidates;
    }
    // A plain entry can have a 48-byte value too: only names LMDB opens as databases count
    final List<byte[]> names = new ArrayList<>();
    final MemorySegment env2 = lib.envCreate(arena);
    try {
      lib.envSetMaxdbs(env2, candidates.size());
      lib.envOpen(env2, path, layout | MDB_RDONLY, arena);
      final MemorySegment txn = lib.txnBegin(env2, MDB_RDONLY, arena);
      try {
        for (final byte[] c : candidates) {
          if (lib.dbiOpen(txn, cString(c, arena), 0, arena) >= 0) {
            names.add(c);
          }
        }
      } finally {
        lib.txnAbort(txn);
      }
    } finally {
      lib.envClose(env2);
    }
    return names;
  }

  /** A name as the zero-terminated C string mdb_dbi_open takes. */
  static MemorySegment cString(final byte[] name, final Arena arena) {
    final MemorySegment s = arena.allocate(name.length + 1L);
    MemorySegment.copy(name, 0, s, JAVA_BYTE, 0, name.length);
    return s;
  }

  /** A name for messages and {@link Database#name()}, decoded as UTF-8. */
  static String display(final byte[] name) {
    return name == null ? null : new String(name, StandardCharsets.UTF_8);
  }

  /** The size of a named database's record in the unnamed database, an MDB_db. */
  static final long DB_RECORD_SIZE = 48;

  private static int indexOfZero(final byte[] bytes) {
    for (int i = 0; i < bytes.length; i++) {
      if (bytes[i] == 0) {
        return i;
      }
    }
    return -1;
  }

  private static Database copyDb(
      final Lmdb from,
      final MemorySegment srcTxn,
      final int srcDbi,
      final Lmdb to,
      final MemorySegment dstEnv,
      final byte[] name,
      final Set<ByteBuffer> names,
      final Options options,
      final Arena arena)
      throws Throwable {
    final int flags = from.dbiFlags(srcTxn, srcDbi, arena) & PERSISTENT_DB_FLAGS;
    final String key = name == null ? "" : display(name);
    final MemorySegment dstName = name == null ? MemorySegment.NULL : cString(name, arena);
    final Comparator<MemorySegment> keyOrder = options.keyOrder.get(key);
    final Comparator<MemorySegment> dupOrder = options.dupOrder.get(key);
    final MemorySegment keyFn = keyOrder == null ? null : Lmdb.upcall(keyOrder, arena);
    final MemorySegment dupFn = dupOrder == null ? null : Lmdb.upcall(dupOrder, arena);
    final boolean dupsort = (flags & MDB_DUPSORT) != 0;

    final MemorySegment k = arena.allocate(16);
    final MemorySegment v = arena.allocate(16);
    final MemorySegment srcCursor = from.cursorOpen(srcTxn, srcDbi, arena);
    final Batch out = new Batch(to, dstEnv, dstName, flags, keyFn, dupFn, options.batch, arena);
    long entries = 0;
    try {
      boolean more = from.cursorGet(srcCursor, k, v, MDB_FIRST);
      while (more) {
        if (!names.isEmpty() && isName(k, v, names)) {
          more = from.cursorGet(srcCursor, k, v, MDB_NEXT);
          continue;
        }
        out.put(k, v, MDB_APPEND);
        entries++;
        if (dupsort) {
          while (from.cursorGet(srcCursor, k, v, MDB_NEXT_DUP)) {
            out.put(k, v, MDB_APPENDDUP);
            entries++;
          }
          more = from.cursorGet(srcCursor, k, v, MDB_NEXT_NODUP);
        } else {
          more = from.cursorGet(srcCursor, k, v, MDB_NEXT);
        }
      }
      out.commit();
    } catch (final Lmdb.LmdbError e) {
      out.abort();
      if (e.rc == MDB_KEYEXIST) {
        throw new IllegalStateException(
            "Database "
                + (name == null ? "(unnamed)" : "\"" + display(name) + "\"")
                + " is not stored in LMDB's "
                + (dupsort ? "key or duplicate " : "")
                + "order, so it was likely written with a callback comparator: pass that"
                + " comparator with Options.keyOrder"
                + (dupsort ? " or Options.dupOrder" : ""),
            e);
      }
      throw e;
    } catch (final Throwable t) {
      out.abort();
      throw t;
    } finally {
      from.cursorClose(srcCursor);
    }
    return new Database(display(name), flags, entries);
  }

  private static boolean isName(
      final MemorySegment key, final MemorySegment val, final Set<ByteBuffer> names) {
    return Lmdb.bytes(val).byteSize() == DB_RECORD_SIZE
        && names.contains(ByteBuffer.wrap(Lmdb.bytes(key).toArray(JAVA_BYTE)));
  }

  /** A write transaction and cursor on the destination database, committed every few entries. */
  private static final class Batch {
    private final Lmdb lib;
    private final MemorySegment env;
    private final MemorySegment name;
    private final int flags;
    private final MemorySegment keyFn;
    private final MemorySegment dupFn;
    private final long size;
    private final Arena arena;
    private MemorySegment txn;
    private MemorySegment cursor;
    private long count;

    Batch(
        final Lmdb lib,
        final MemorySegment env,
        final MemorySegment name,
        final int flags,
        final MemorySegment keyFn,
        final MemorySegment dupFn,
        final long size,
        final Arena arena)
        throws Throwable {
      this.lib = lib;
      this.env = env;
      this.name = name;
      this.flags = flags;
      this.keyFn = keyFn;
      this.dupFn = dupFn;
      this.size = size;
      this.arena = arena;
      begin();
    }

    private void begin() throws Throwable {
      txn = lib.txnBegin(env, 0, arena);
      final int dbi = lib.dbiOpen(txn, name, flags | MDB_CREATE, arena);
      if (keyFn != null) {
        lib.setCompare(txn, dbi, keyFn);
      }
      if (dupFn != null) {
        lib.setDupsort(txn, dbi, dupFn);
      }
      cursor = lib.cursorOpen(txn, dbi, arena);
    }

    void put(final MemorySegment key, final MemorySegment val, final int flag) throws Throwable {
      lib.cursorPut(cursor, key, val, flag);
      if (++count % size == 0) {
        commit();
        begin();
      }
    }

    void commit() throws Throwable {
      lib.cursorClose(cursor);
      final MemorySegment t = txn;
      txn = null;
      lib.txnCommit(t);
    }

    void abort() throws Throwable {
      if (txn != null) {
        lib.cursorClose(cursor);
        lib.txnAbort(txn);
        txn = null;
      }
    }
  }
}
