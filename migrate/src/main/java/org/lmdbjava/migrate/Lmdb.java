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

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Locale;
import java.util.Comparator;

/**
 * The few LMDB functions a copy needs, bound to one library file. Two instances bound to two
 * different files (LMDB 0.9 and 1.0) live side by side in one JVM, each with its own lookup.
 */
final class Lmdb {

  static final int MDB_NOSUBDIR = 0x4000;
  static final int MDB_NOSYNC = 0x1_0000;
  static final int MDB_RDONLY = 0x2_0000;
  static final int MDB_CREATE = 0x4_0000;
  static final int MDB_DUPSORT = 0x04;
  static final int MDB_APPEND = 0x2_0000;
  static final int MDB_APPENDDUP = 0x4_0000;
  static final int MDB_CURRENT = 0x40;
  static final int MDB_FIRST = 0;
  static final int MDB_LAST = 6;
  static final int MDB_NEXT = 8;
  static final int MDB_NEXT_DUP = 9;
  static final int MDB_NEXT_NODUP = 11;
  static final int MDB_NOTFOUND = -30_798;
  static final int MDB_KEYEXIST = -30_799;
  static final int MDB_MAP_FULL = -30_792;
  static final int MDB_INCOMPATIBLE = -30_784;
  /** The flags a database keeps: REVERSEKEY, DUPSORT, INTEGERKEY, DUPFIXED, INTEGERDUP, REVERSEDUP. */
  static final int PERSISTENT_DB_FLAGS = 0x7E;

  private static final Linker LINKER = Linker.nativeLinker();
  private static final MethodHandle COMPARE;

  static {
    try {
      COMPARE =
          MethodHandles.lookup()
              .findVirtual(
                  Upcall.class,
                  "compare",
                  MethodType.methodType(int.class, MemorySegment.class, MemorySegment.class));
    } catch (final ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  /** LMDB's version, as "LMDB 0.9.38". */
  final String name;
  private final MethodHandle envCreate;
  private final MethodHandle envSetMapsize;
  private final MethodHandle envSetMaxdbs;
  private final MethodHandle envOpen;
  private final MethodHandle envClose;
  private final MethodHandle envSync;
  private final MethodHandle envInfo;
  private final MethodHandle txnBegin;
  private final MethodHandle txnCommit;
  private final MethodHandle txnAbort;
  private final MethodHandle dbiOpen;
  private final MethodHandle dbiFlags;
  private final MethodHandle stat;
  private final MethodHandle cursorOpen;
  private final MethodHandle cursorClose;
  private final MethodHandle cursorGet;
  private final MethodHandle cursorPut;
  private final MethodHandle setCompare;
  private final MethodHandle setDupsort;
  private final MethodHandle strerror;

  /**
   * Loads one of the bundled LMDB libraries for this platform.
   *
   * @param version "0.9" or "1.0", the resource directory the build unpacked it into
   * @param arena keeps the library loaded until it closes
   * @return its bindings
   */
  static Lmdb load(final String version, final Arena arena) {
    return new Lmdb(extract(version), arena);
  }

  /**
   * Extracts a bundled library to a file named for its content, in a directory of the system's
   * temporary directory, reusing it if an earlier run extracted the same bytes. A loaded library
   * cannot be deleted on Windows, so a new file on every run would pile up there.
   *
   * @param version "0.9" or "1.0"
   * @return the library's file
   */
  static Path extract(final String version) {
    final String file = platform();
    final String resource = "lmdb-" + version + "/" + file;
    final byte[] bytes;
    try (InputStream in = Lmdb.class.getResourceAsStream(resource)) {
      if (in == null) {
        throw new UnsupportedOperationException("No bundled LMDB " + version + " for " + file);
      }
      bytes = in.readAllBytes();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    try {
      final String hash =
          java.util.HexFormat.of()
              .formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(bytes), 0, 8);
      final Path dir =
          Files.createDirectories(
              Path.of(System.getProperty("java.io.tmpdir"), "lmdbjava-migrate"));
      final Path target = dir.resolve(version + "-" + hash + "-" + file);
      if (Files.exists(target) && Files.size(target) == bytes.length) {
        return target;
      }
      // Written aside and moved into place, so a concurrent run never loads a partial file
      final Path tmp = Files.createTempFile(dir, "partial-", "-" + file);
      Files.write(tmp, bytes);
      try {
        Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE);
      } catch (final IOException e) {
        Files.deleteIfExists(tmp);
        if (!Files.exists(target)) {
          throw e;
        }
      }
      return target;
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    } catch (final java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The file name org.lmdbjava:native uses for this platform, as LmdbJava's TargetName does. */
  static String platform() {
    final String os = System.getProperty("os.name").toLowerCase(Locale.ROOT);
    final String arch = System.getProperty("os.arch").toLowerCase(Locale.ROOT);
    final String a;
    if (arch.contains("aarch64")) {
      a = "aarch64";
    } else if (arch.contains("x86_64") || arch.contains("amd64")) {
      a = "x86_64";
    } else {
      throw new UnsupportedOperationException("Unsupported os.arch " + arch);
    }
    if (os.contains("linux")) {
      return a + "-linux-" + (isMusl() ? "musl" : "gnu") + ".so";
    } else if (os.contains("mac os")) {
      return a + "-macos-none.so";
    } else if (os.contains("windows")) {
      return a + "-windows-gnu.dll";
    }
    throw new UnsupportedOperationException("Unsupported os.name " + os);
  }

  private static boolean isMusl() {
    try (var lines = Files.lines(Path.of("/proc/self/maps"))) {
      return lines.anyMatch(line -> line.contains("/ld-musl"));
    } catch (final IOException | UncheckedIOException e) {
      return false;
    }
  }

  Lmdb(final Path library, final Arena arena) {
    final SymbolLookup lookup = SymbolLookup.libraryLookup(library, arena);
    name = version(lookup);
    envCreate = fn(lookup, "mdb_env_create", JAVA_INT, ADDRESS);
    envSetMapsize = fn(lookup, "mdb_env_set_mapsize", JAVA_INT, ADDRESS, JAVA_LONG);
    envSetMaxdbs = fn(lookup, "mdb_env_set_maxdbs", JAVA_INT, ADDRESS, JAVA_INT);
    envOpen = fn(lookup, "mdb_env_open", JAVA_INT, ADDRESS, ADDRESS, JAVA_INT, JAVA_INT);
    envClose = fnVoid(lookup, "mdb_env_close", ADDRESS);
    envSync = fn(lookup, "mdb_env_sync", JAVA_INT, ADDRESS, JAVA_INT);
    envInfo = fn(lookup, "mdb_env_info", JAVA_INT, ADDRESS, ADDRESS);
    txnBegin = fn(lookup, "mdb_txn_begin", JAVA_INT, ADDRESS, ADDRESS, JAVA_INT, ADDRESS);
    txnCommit = fn(lookup, "mdb_txn_commit", JAVA_INT, ADDRESS);
    txnAbort = fnVoid(lookup, "mdb_txn_abort", ADDRESS);
    dbiOpen = fn(lookup, "mdb_dbi_open", JAVA_INT, ADDRESS, ADDRESS, JAVA_INT, ADDRESS);
    dbiFlags = fn(lookup, "mdb_dbi_flags", JAVA_INT, ADDRESS, JAVA_INT, ADDRESS);
    stat = fn(lookup, "mdb_stat", JAVA_INT, ADDRESS, JAVA_INT, ADDRESS);
    cursorOpen = fn(lookup, "mdb_cursor_open", JAVA_INT, ADDRESS, JAVA_INT, ADDRESS);
    cursorClose = fnVoid(lookup, "mdb_cursor_close", ADDRESS);
    cursorGet = fn(lookup, "mdb_cursor_get", JAVA_INT, ADDRESS, ADDRESS, ADDRESS, JAVA_INT);
    cursorPut = fn(lookup, "mdb_cursor_put", JAVA_INT, ADDRESS, ADDRESS, ADDRESS, JAVA_INT);
    setCompare = fn(lookup, "mdb_set_compare", JAVA_INT, ADDRESS, JAVA_INT, ADDRESS);
    setDupsort = fn(lookup, "mdb_set_dupsort", JAVA_INT, ADDRESS, JAVA_INT, ADDRESS);
    strerror = fn(lookup, "mdb_strerror", ADDRESS, JAVA_INT);
  }

  private static MethodHandle fn(
      final SymbolLookup lookup,
      final String symbol,
      final java.lang.foreign.MemoryLayout ret,
      final java.lang.foreign.MemoryLayout... args) {
    return LINKER.downcallHandle(
        lookup.findOrThrow(symbol), FunctionDescriptor.of(ret, args));
  }

  private static MethodHandle fnVoid(
      final SymbolLookup lookup,
      final String symbol,
      final java.lang.foreign.MemoryLayout... args) {
    return LINKER.downcallHandle(lookup.findOrThrow(symbol), FunctionDescriptor.ofVoid(args));
  }

  void check(final int rc, final String what) {
    if (rc != 0) {
      throw new LmdbError(rc, name + " " + what + ": " + error(rc) + " (" + rc + ")");
    }
  }

  String error(final int rc) {
    try {
      return ((MemorySegment) strerror.invokeExact(rc)).reinterpret(1024).getString(0);
    } catch (final Throwable t) {
      throw new IllegalStateException(t);
    }
  }

  /** LMDB's own version string, such as "LMDB 0.9.38: (...)", up to the colon. */
  private static String version(final SymbolLookup lookup) {
    try {
      final MemorySegment s =
          (MemorySegment)
              fn(lookup, "mdb_version", ADDRESS, ADDRESS, ADDRESS, ADDRESS)
                  .invokeExact(MemorySegment.NULL, MemorySegment.NULL, MemorySegment.NULL);
      final String v = s.reinterpret(256).getString(0);
      final int colon = v.indexOf(':');
      return colon < 0 ? v : v.substring(0, colon);
    } catch (final Throwable t) {
      throw new IllegalStateException(t);
    }
  }

  // Thin wrappers, each returning LMDB's result code or the handle it wrote.

  MemorySegment envCreate(final Arena a) throws Throwable {
    final MemorySegment out = a.allocate(ADDRESS);
    check((int) envCreate.invokeExact(out), "mdb_env_create");
    return out.get(ADDRESS, 0);
  }

  void envSetMapsize(final MemorySegment env, final long size) throws Throwable {
    check((int) envSetMapsize.invokeExact(env, size), "mdb_env_set_mapsize");
  }

  void envSetMaxdbs(final MemorySegment env, final int n) throws Throwable {
    check((int) envSetMaxdbs.invokeExact(env, n), "mdb_env_set_maxdbs");
  }

  void envOpen(final MemorySegment env, final Path path, final int flags, final Arena a)
      throws Throwable {
    check(
        (int) envOpen.invokeExact(env, a.allocateFrom(path.toString()), flags, 0644),
        "mdb_env_open " + path);
  }

  void envClose(final MemorySegment env) throws Throwable {
    envClose.invokeExact(env);
  }

  void envSync(final MemorySegment env) throws Throwable {
    check((int) envSync.invokeExact(env, 1), "mdb_env_sync");
  }

  /** The map size: MDB_envinfo's second field, a size_t in both versions on 64-bit platforms. */
  long mapSize(final MemorySegment env, final Arena a) throws Throwable {
    final MemorySegment info = a.allocate(64);
    check((int) envInfo.invokeExact(env, info), "mdb_env_info");
    return info.get(JAVA_LONG, 8);
  }

  MemorySegment txnBegin(final MemorySegment env, final int flags, final Arena a)
      throws Throwable {
    final MemorySegment out = a.allocate(ADDRESS);
    check((int) txnBegin.invokeExact(env, MemorySegment.NULL, flags, out), "mdb_txn_begin");
    return out.get(ADDRESS, 0);
  }

  void txnCommit(final MemorySegment txn) throws Throwable {
    check((int) txnCommit.invokeExact(txn), "mdb_txn_commit");
  }

  void txnAbort(final MemorySegment txn) throws Throwable {
    txnAbort.invokeExact(txn);
  }

  /** Opens a database, returning its handle, or -1 if the name is not a database. */
  int dbiOpen(final MemorySegment txn, final MemorySegment name, final int flags, final Arena a)
      throws Throwable {
    final MemorySegment out = a.allocate(JAVA_INT);
    final int rc = (int) dbiOpen.invokeExact(txn, name, flags, out);
    if (rc == MDB_INCOMPATIBLE || rc == MDB_NOTFOUND) {
      return -1;
    }
    check(rc, "mdb_dbi_open");
    return out.get(JAVA_INT, 0);
  }

  int dbiFlags(final MemorySegment txn, final int dbi, final Arena a) throws Throwable {
    final MemorySegment out = a.allocate(JAVA_INT);
    check((int) dbiFlags.invokeExact(txn, dbi, out), "mdb_dbi_flags");
    return out.get(JAVA_INT, 0);
  }

  /** Entries in a database: MDB_stat's last field, after two ints and three size_ts. */
  long entries(final MemorySegment txn, final int dbi, final Arena a) throws Throwable {
    final MemorySegment out = a.allocate(48);
    check((int) stat.invokeExact(txn, dbi, out), "mdb_stat");
    return out.get(JAVA_LONG, 32);
  }

  MemorySegment cursorOpen(final MemorySegment txn, final int dbi, final Arena a)
      throws Throwable {
    final MemorySegment out = a.allocate(ADDRESS);
    check((int) cursorOpen.invokeExact(txn, dbi, out), "mdb_cursor_open");
    return out.get(ADDRESS, 0);
  }

  void cursorClose(final MemorySegment cursor) throws Throwable {
    cursorClose.invokeExact(cursor);
  }

  /** Returns false at the end, throws on an error. */
  boolean cursorGet(
      final MemorySegment cursor, final MemorySegment key, final MemorySegment val, final int op)
      throws Throwable {
    final int rc = (int) cursorGet.invokeExact(cursor, key, val, op);
    if (rc == MDB_NOTFOUND) {
      return false;
    }
    check(rc, "mdb_cursor_get");
    return true;
  }

  void cursorPut(
      final MemorySegment cursor,
      final MemorySegment key,
      final MemorySegment val,
      final int flags)
      throws Throwable {
    check((int) cursorPut.invokeExact(cursor, key, val, flags), "mdb_cursor_put");
  }

  void setCompare(final MemorySegment txn, final int dbi, final MemorySegment fn)
      throws Throwable {
    check((int) setCompare.invokeExact(txn, dbi, fn), "mdb_set_compare");
  }

  void setDupsort(final MemorySegment txn, final int dbi, final MemorySegment fn)
      throws Throwable {
    check((int) setDupsort.invokeExact(txn, dbi, fn), "mdb_set_dupsort");
  }

  /** A C function pointer that compares two MDB_vals with a Java comparator. */
  static MemorySegment upcall(final Comparator<MemorySegment> order, final Arena arena) {
    return LINKER.upcallStub(
        COMPARE.bindTo(new Upcall(order)),
        FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS),
        arena);
  }

  /** The bytes an MDB_val points at. */
  static MemorySegment bytes(final MemorySegment val) {
    final MemorySegment v = val.reinterpret(16);
    final long size = v.get(JAVA_LONG, 0);
    return v.get(ADDRESS, 8).reinterpret(size);
  }

  static final class Upcall {
    private final Comparator<MemorySegment> order;

    Upcall(final Comparator<MemorySegment> order) {
      this.order = order;
    }

    int compare(final MemorySegment a, final MemorySegment b) {
      return order.compare(bytes(a), bytes(b));
    }
  }

  static final class LmdbError extends RuntimeException {
    final int rc;

    LmdbError(final int rc, final String message) {
      super(message);
      this.rc = rc;
    }
  }
}
