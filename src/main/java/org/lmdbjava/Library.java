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

import static java.lang.System.getProperty;
import static java.lang.Thread.currentThread;
import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.foreign.AddressLayout;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.invoke.MethodHandle;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;

/// Foreign Function and Memory API binding to LMDB.
///
/// Functions on the hot path take their pointers as `JAVA_LONG` addresses rather than
/// [MemorySegment]s bound to `ADDRESS`, which is not idiomatic. For an `ADDRESS` argument the
/// linker checks that the segment is native and keeps its arena alive until the call returns, on
/// every call and whether or not checks are disabled. Here that protects nothing that needs it:
///
/// - Transaction and cursor handles are LMDB's own memory, which Java never reads.
/// - `MDB_val`s and out-parameters are LmdbJava's own memory from automatic arenas, freed only once
///   unreachable, so a `reachabilityFence` on their owner after the call keeps them alive instead.
/// - LMDB reads keys and values through the address held in an `MDB_val`, which the linker never
///   sees, so they have always relied on those fences.
///
/// The checks also cost more than their own time: in cursor loops they push callers past C2's
/// inlining limits, so iterator methods stay out of line and their results are allocated. A pointer
/// and a `long` are passed the same way on every 64-bit platform LmdbJava supports. The environment
/// handle and the other pointers of cold functions keep `ADDRESS`.
final class Library {

  /// Indicates the directory where the LMDB system library will be extracted.
  static final String EXTRACT_DIR =
      getProperty(SystemProperties.LIBRARY_EXTRACT_DIR, getProperty("java.io.tmpdir"));

  static final Lmdb LIB = new Lmdb();

  /// `MDB_val`: a `size_t` size followed by a data pointer.
  static final MemoryLayout MDB_VAL = MemoryLayout.structLayout(JAVA_LONG, ADDRESS);

  /// A pointer to an `MDB_val`, as passed to a comparator.
  static final AddressLayout MDB_VAL_PTR = ADDRESS.withTargetLayout(MDB_VAL);

  /// `MDB_envinfo`. Named so its fields are read by name rather than by computed offset.
  static final MemoryLayout MDB_ENVINFO =
      MemoryLayout.structLayout(
          ADDRESS.withName("me_mapaddr"),
          JAVA_LONG.withName("me_mapsize"),
          JAVA_LONG.withName("me_last_pgno"),
          JAVA_LONG.withName("me_last_txnid"),
          JAVA_INT.withName("me_maxreaders"),
          JAVA_INT.withName("me_numreaders"));

  /// `MDB_stat`.
  static final MemoryLayout MDB_STAT =
      MemoryLayout.structLayout(JAVA_INT, JAVA_INT, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG);

  /// `int (*MDB_cmp_func)(const MDB_val *a, const MDB_val *b)`.
  static final FunctionDescriptor CMP_FUNC =
      FunctionDescriptor.of(JAVA_INT, MDB_VAL_PTR, MDB_VAL_PTR);

  private static final Charset PATH_CHARSET =
      pathCharset(WindowsMessages.IS_WINDOWS, getProperty("sun.jnu.encoding"));
  private static final Linker LINKER = Linker.nativeLinker();
  private static final SymbolLookup LOOKUP = lookup();

  private static final MethodHandle CURSOR_CLOSE = handle("mdb_cursor_close", JAVA_LONG);
  private static final MethodHandle CURSOR_COUNT =
      function("mdb_cursor_count", JAVA_INT, JAVA_LONG, ADDRESS);
  private static final MethodHandle CURSOR_DEL =
      function("mdb_cursor_del", JAVA_INT, JAVA_LONG, JAVA_INT);
  private static final MethodHandle CURSOR_GET =
      function("mdb_cursor_get", JAVA_INT, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
  private static final MethodHandle CURSOR_OPEN =
      function("mdb_cursor_open", JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_LONG);
  private static final MethodHandle CURSOR_PUT =
      function("mdb_cursor_put", JAVA_INT, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_INT);
  private static final MethodHandle CURSOR_RENEW =
      function("mdb_cursor_renew", JAVA_INT, JAVA_LONG, JAVA_LONG);
  private static final MethodHandle CMP =
      function("mdb_cmp", JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_LONG);
  private static final MethodHandle DBI_CLOSE = handle("mdb_dbi_close", ADDRESS, JAVA_INT);
  private static final MethodHandle DBI_FLAGS =
      function("mdb_dbi_flags", JAVA_INT, JAVA_LONG, JAVA_INT, ADDRESS);
  private static final MethodHandle DBI_OPEN =
      function("mdb_dbi_open", JAVA_INT, JAVA_LONG, ADDRESS, JAVA_INT, ADDRESS);
  private static final MethodHandle DEL =
      function("mdb_del", JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_LONG);
  private static final MethodHandle DROP =
      function("mdb_drop", JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_INT);
  private static final MethodHandle ENV_CLOSE = handle("mdb_env_close", ADDRESS);
  private static final MethodHandle ENV_COPY2 =
      function("mdb_env_copy2", JAVA_INT, ADDRESS, ADDRESS, JAVA_INT);
  private static final MethodHandle ENV_CREATE = function("mdb_env_create", JAVA_INT, ADDRESS);
  private static final MethodHandle ENV_GET_MAXKEYSIZE =
      function("mdb_env_get_maxkeysize", JAVA_INT, ADDRESS);
  private static final MethodHandle ENV_INFO = function("mdb_env_info", JAVA_INT, ADDRESS, ADDRESS);
  private static final MethodHandle ENV_OPEN =
      function("mdb_env_open", JAVA_INT, ADDRESS, ADDRESS, JAVA_INT, JAVA_INT);
  private static final MethodHandle ENV_SET_MAPSIZE =
      function("mdb_env_set_mapsize", JAVA_INT, ADDRESS, JAVA_LONG);
  private static final MethodHandle ENV_SET_MAXDBS =
      function("mdb_env_set_maxdbs", JAVA_INT, ADDRESS, JAVA_INT);
  private static final MethodHandle ENV_SET_MAXREADERS =
      function("mdb_env_set_maxreaders", JAVA_INT, ADDRESS, JAVA_INT);
  private static final MethodHandle ENV_STAT = function("mdb_env_stat", JAVA_INT, ADDRESS, ADDRESS);
  private static final MethodHandle ENV_SYNC =
      function("mdb_env_sync", JAVA_INT, ADDRESS, JAVA_INT);
  private static final MethodHandle GET =
      function("mdb_get", JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_LONG);
  private static final MethodHandle PUT =
      function("mdb_put", JAVA_INT, JAVA_LONG, JAVA_INT, JAVA_LONG, JAVA_LONG, JAVA_INT);
  private static final MethodHandle READER_CHECK =
      function("mdb_reader_check", JAVA_INT, ADDRESS, ADDRESS);
  private static final MethodHandle SET_COMPARE =
      function("mdb_set_compare", JAVA_INT, JAVA_LONG, JAVA_INT, ADDRESS);
  private static final MethodHandle STAT =
      function("mdb_stat", JAVA_INT, JAVA_LONG, JAVA_INT, ADDRESS);
  // LMDB's and the C library's messages are far shorter, and getString stops at the NUL.
  private static final long MAX_ERROR_MESSAGE = 1_024;
  private static final MethodHandle STRERROR = function("mdb_strerror", ADDRESS, JAVA_INT);
  private static final MethodHandle TXN_ABORT = handle("mdb_txn_abort", JAVA_LONG);
  private static final MethodHandle TXN_BEGIN =
      function("mdb_txn_begin", JAVA_INT, JAVA_LONG, JAVA_LONG, JAVA_INT, JAVA_LONG);
  private static final MethodHandle TXN_COMMIT = function("mdb_txn_commit", JAVA_INT, JAVA_LONG);
  private static final MethodHandle TXN_ID = function("mdb_txn_id", JAVA_LONG, JAVA_LONG);
  private static final MethodHandle TXN_RENEW = function("mdb_txn_renew", JAVA_INT, JAVA_LONG);
  private static final MethodHandle TXN_RESET = handle("mdb_txn_reset", JAVA_LONG);
  private static final MethodHandle VERSION =
      function("mdb_version", ADDRESS, ADDRESS, ADDRESS, ADDRESS);

  private Library() {}

  private static SymbolLookup lookup() {
    final String name = TargetName.RESOLVED_FILENAME;
    if (!TargetName.IS_EXTERNAL) {
      return SymbolLookup.libraryLookup(extract(name), Arena.global());
    }
    final boolean bareName =
        name.indexOf('/') < 0 && name.indexOf('\\') < 0 && name.indexOf('.') < 0;
    return SymbolLookup.libraryLookup(
        bareName ? System.mapLibraryName(name) : name, Arena.global());
  }

  private static MethodHandle function(
      final String name, final MemoryLayout result, final MemoryLayout... args) {
    return LINKER.downcallHandle(
        LOOKUP.find(name).orElseThrow(), FunctionDescriptor.of(result, args));
  }

  private static MethodHandle handle(final String name, final MemoryLayout... args) {
    return LINKER.downcallHandle(LOOKUP.find(name).orElseThrow(), FunctionDescriptor.ofVoid(args));
  }

  /// The absolute path as LMDB expects it: in UTF-8 on Windows, where LMDB converts it to UTF-16
  /// itself, and elsewhere in the encoding Java uses for file names.
  static MemorySegment nativePath(final Arena arena, final Path path) {
    return arena.allocateFrom(path.toAbsolutePath().toString(), PATH_CHARSET);
  }

  static Charset pathCharset(final boolean windows, final String fileNameEncoding) {
    if (windows) {
      return UTF_8;
    }
    if (fileNameEncoding == null) {
      return Charset.defaultCharset();
    }
    try {
      return Charset.forName(fileNameEncoding);
    } catch (final IllegalArgumentException e) {
      return Charset.defaultCharset();
    }
  }

  static MemorySegment upcall(final MethodHandle target, final Arena arena) {
    return LINKER.upcallStub(target, CMP_FUNC, arena);
  }

  static Path extract(final String name) {
    final String suffix = name.substring(name.lastIndexOf('.'));
    try {
      final Path dir = Path.of(EXTRACT_DIR);
      if (!Files.isDirectory(dir)) {
        throw new IllegalStateException("Invalid extraction directory " + dir);
      }
      final Path file = Files.createTempFile(dir, "lmdbjava-native-library-", suffix);
      file.toFile().deleteOnExit();
      try (InputStream in = resource(name);
          OutputStream out = Files.newOutputStream(file)) {
        requireNonNull(in, "Classpath resource not found");
        in.transferTo(out);
      }
      return file.toAbsolutePath();
    } catch (final IOException e) {
      throw new LmdbException("Failed to extract " + name, e);
    }
  }

  private static InputStream resource(final String name) {
    final ClassLoader context = currentThread().getContextClassLoader();
    final InputStream in = context == null ? null : context.getResourceAsStream(name);
    return in != null ? in : Library.class.getClassLoader().getResourceAsStream(name);
  }

  static RuntimeException rethrow(final Throwable t) {
    if (t instanceof RuntimeException e) {
      return e;
    }
    if (t instanceof Error e) {
      throw e;
    }
    return new LmdbException("Native call failed", t);
  }

  /// The LMDB C functions, with `MDB_dbi` passed as an `int`.
  static final class Lmdb {

    private Lmdb() {}

    void mdb_cursor_close(final long cursor) {
      try {
        CURSOR_CLOSE.invokeExact(cursor);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_cursor_count(final long cursor, final MemorySegment countp) {
      try {
        return (int) CURSOR_COUNT.invokeExact(cursor, countp);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_cursor_del(final long cursor, final int flags) {
      try {
        return (int) CURSOR_DEL.invokeExact(cursor, flags);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_cursor_get(final long cursor, final long k, final long v, final int op) {
      try {
        return (int) CURSOR_GET.invokeExact(cursor, k, v, op);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_cursor_open(final long txn, final int dbi, final long cursorPtr) {
      try {
        return (int) CURSOR_OPEN.invokeExact(txn, dbi, cursorPtr);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_cursor_put(final long cursor, final long key, final long data, final int flags) {
      try {
        return (int) CURSOR_PUT.invokeExact(cursor, key, data, flags);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_cursor_renew(final long txn, final long cursor) {
      try {
        return (int) CURSOR_RENEW.invokeExact(txn, cursor);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_cmp(final long txn, final int dbi, final long a, final long b) {
      try {
        return (int) CMP.invokeExact(txn, dbi, a, b);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    void mdb_dbi_close(final MemorySegment env, final int dbi) {
      try {
        DBI_CLOSE.invokeExact(env, dbi);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_dbi_flags(final long txn, final int dbi, final MemorySegment flags) {
      try {
        return (int) DBI_FLAGS.invokeExact(txn, dbi, flags);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_dbi_open(
        final long txn, final MemorySegment name, final int flags, final MemorySegment dbiPtr) {
      try {
        return (int) DBI_OPEN.invokeExact(txn, name, flags, dbiPtr);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_del(final long txn, final int dbi, final long key, final long data) {
      try {
        return (int) DEL.invokeExact(txn, dbi, key, data);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_drop(final long txn, final int dbi, final int del) {
      try {
        return (int) DROP.invokeExact(txn, dbi, del);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    void mdb_env_close(final MemorySegment env) {
      try {
        ENV_CLOSE.invokeExact(env);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_env_copy2(final MemorySegment env, final MemorySegment path, final int flags) {
      try {
        return (int) ENV_COPY2.invokeExact(env, path, flags);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_env_create(final MemorySegment envPtr) {
      try {
        return (int) ENV_CREATE.invokeExact(envPtr);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_env_get_maxkeysize(final MemorySegment env) {
      try {
        return (int) ENV_GET_MAXKEYSIZE.invokeExact(env);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_env_info(final MemorySegment env, final MemorySegment info) {
      try {
        return (int) ENV_INFO.invokeExact(env, info);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_env_open(
        final MemorySegment env, final MemorySegment path, final int flags, final int mode) {
      try {
        return (int) ENV_OPEN.invokeExact(env, path, flags, mode);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_env_set_mapsize(final MemorySegment env, final long size) {
      try {
        return (int) ENV_SET_MAPSIZE.invokeExact(env, size);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_env_set_maxdbs(final MemorySegment env, final int dbs) {
      try {
        return (int) ENV_SET_MAXDBS.invokeExact(env, dbs);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_env_set_maxreaders(final MemorySegment env, final int readers) {
      try {
        return (int) ENV_SET_MAXREADERS.invokeExact(env, readers);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_env_stat(final MemorySegment env, final MemorySegment stat) {
      try {
        return (int) ENV_STAT.invokeExact(env, stat);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_env_sync(final MemorySegment env, final int force) {
      try {
        return (int) ENV_SYNC.invokeExact(env, force);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_get(final long txn, final int dbi, final long key, final long data) {
      try {
        return (int) GET.invokeExact(txn, dbi, key, data);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_put(final long txn, final int dbi, final long key, final long data, final int flags) {
      try {
        return (int) PUT.invokeExact(txn, dbi, key, data, flags);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_reader_check(final MemorySegment env, final MemorySegment dead) {
      try {
        return (int) READER_CHECK.invokeExact(env, dead);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_set_compare(final long txn, final int dbi, final MemorySegment cmp) {
      try {
        return (int) SET_COMPARE.invokeExact(txn, dbi, cmp);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_stat(final long txn, final int dbi, final MemorySegment stat) {
      try {
        return (int) STAT.invokeExact(txn, dbi, stat);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    String mdb_strerror(final int rc) {
      if (WindowsMessages.IS_WINDOWS && WindowsMessages.fromStack(rc)) {
        return WindowsMessages.message(rc);
      }
      try {
        final MemorySegment msg = (MemorySegment) STRERROR.invokeExact(rc);
        return msg.reinterpret(MAX_ERROR_MESSAGE).getString(0);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    void mdb_txn_abort(final long txn) {
      try {
        TXN_ABORT.invokeExact(txn);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_txn_begin(final long env, final long parent, final int flags, final long txnPtr) {
      try {
        return (int) TXN_BEGIN.invokeExact(env, parent, flags, txnPtr);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_txn_commit(final long txn) {
      try {
        return (int) TXN_COMMIT.invokeExact(txn);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    long mdb_txn_id(final long txn) {
      try {
        return (long) TXN_ID.invokeExact(txn);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    int mdb_txn_renew(final long txn) {
      try {
        return (int) TXN_RENEW.invokeExact(txn);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    void mdb_txn_reset(final long txn) {
      try {
        TXN_RESET.invokeExact(txn);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    MemorySegment mdb_version(
        final MemorySegment major, final MemorySegment minor, final MemorySegment patch) {
      try {
        return (MemorySegment) VERSION.invokeExact(major, minor, patch);
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }
  }
}
