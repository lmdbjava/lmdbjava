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
package org.lmdbjava2.internal;

import static java.io.File.createTempFile;
import static java.lang.System.getProperty;
import static java.lang.Thread.currentThread;
import static java.lang.foreign.MemoryLayout.PathElement.groupElement;
import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.foreign.ValueLayout.JAVA_SHORT;
import static java.lang.invoke.MethodHandles.dropArguments;
import static java.lang.invoke.MethodHandles.explicitCastArguments;
import static java.lang.invoke.MethodHandles.foldArguments;
import static java.lang.invoke.MethodHandles.insertArguments;
import static java.lang.invoke.MethodHandles.throwException;
import static java.lang.invoke.MethodType.methodType;
import static java.nio.charset.StandardCharsets.UTF_16LE;
import static java.util.Locale.ENGLISH;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.foreign.AddressLayout;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.StructLayout;
import java.lang.foreign.SymbolLookup;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import org.lmdbjava2.LmdbException;
import org.lmdbjava2.TargetName;

/**
 * Foreign Function &amp; Memory bindings for every function in <code>lmdb.h</code> (LMDB 0.9.38).
 *
 * <p>Each binding has the C function's name and a signature that follows its C types:
 *
 * <ul>
 *   <li><code>MDB_env *</code>, <code>MDB_txn *</code> and <code>MDB_cursor *</code> are passed as
 *       <code>long</code> addresses, so no {@link MemorySegment} is created for a handle.
 *   <li><code>MDB_dbi</code> and <code>unsigned int</code> are <code>int</code>; <code>size_t
 *       </code> is <code>long</code>, as only 64-bit targets are supported.
 *   <li><code>MDB_val *</code>, struct and out-parameter pointers are native {@link MemorySegment}s
 *       that the caller allocates, usually once and reused.
 *   <li><code>mdb_mode_t</code> is <code>int</code> and <code>mdb_filehandle_t</code> is <code>long
 *       </code> on every platform; each is narrowed to the platform's C type inside the binding.
 *   <li><code>const char *</code> arguments are NUL-terminated UTF-8 segments, as from {@link
 *       Arena#allocateFrom(String)}; returned strings are read with {@link #string(MemorySegment)}.
 * </ul>
 *
 * <p>No binding saves <code>errno</code>: LMDB reports every error through its result code.
 *
 * <p>The <code>_critical</code> bindings are for short calls. During one the thread cannot reach a
 * safepoint, so a read that page-faults on a cold part of the memory map delays every garbage
 * collection until the disk returns: they suit maps that are mostly in memory. They must not be
 * used on a database that has a comparator set through {@link #mdb_set_compare} or {@link
 * #mdb_set_dupsort}, because a critical call must not call back into Java.
 *
 * <p>This class is not part of the API. It is public so the <code>org.lmdbjava</code> package can
 * call it once it runs on this one. All of this package's restricted method calls are here.
 */
public final class Library {

  /**
   * Java system property name that can be set to the path of an existing directory into which the
   * LMDB system library will be extracted from the LmdbJava JAR. If unspecified the LMDB system
   * library is extracted to the <code>java.io.tmpdir</code>. Ignored if the LMDB system library is
   * not being extracted from the LmdbJava JAR (as would be the case if other system properties
   * defined in {@link TargetName} have been set). It is the property <code>org.lmdbjava</code>
   * reads.
   */
  public static final String LMDB_EXTRACT_DIR_PROP = "lmdbjava.extract.dir";

  /** Indicates the directory where the LMDB system library will be extracted. */
  static final String EXTRACT_DIR =
      getProperty(LMDB_EXTRACT_DIR_PROP, getProperty("java.io.tmpdir"));

  /**
   * <code>mdb_txn_commit2</code> flag: keep the transaction handle if the commit fails, so it must
   * then be freed with <code>mdb_txn_abort</code> (<code>MDB_TXN_KEEP</code>, LMDB 0.9.38).
   */
  public static final int MDB_TXN_KEEP = 0x40;

  /** True when running on Windows, where <code>mdb_filehandle_t</code> is a <code>HANDLE</code>. */
  static final boolean WINDOWS = getProperty("os.name", "").toLowerCase(ENGLISH).startsWith("win");

  /** True when running on macOS, where <code>mode_t</code> is 16 bits. */
  static final boolean MACOS = getProperty("os.name", "").toLowerCase(ENGLISH).startsWith("mac");

  // ---- structs -------------------------------------------------------------------------------

  /** Layout of <code>MDB_val</code>: <code>size_t mv_size; void *mv_data</code>. */
  public static final StructLayout MDB_VAL =
      MemoryLayout.structLayout(JAVA_LONG.withName("mv_size"), ADDRESS.withName("mv_data"))
          .withName("MDB_val");

  /** Offset of <code>mv_size</code> in an <code>MDB_val</code>. */
  public static final long MV_SIZE = MDB_VAL.byteOffset(groupElement("mv_size"));

  /** Offset of <code>mv_data</code> in an <code>MDB_val</code>. */
  public static final long MV_DATA = MDB_VAL.byteOffset(groupElement("mv_data"));

  /** Layout of <code>MDB_stat</code>. */
  public static final StructLayout MDB_STAT =
      MemoryLayout.structLayout(
              JAVA_INT.withName("ms_psize"),
              JAVA_INT.withName("ms_depth"),
              JAVA_LONG.withName("ms_branch_pages"),
              JAVA_LONG.withName("ms_leaf_pages"),
              JAVA_LONG.withName("ms_overflow_pages"),
              JAVA_LONG.withName("ms_entries"))
          .withName("MDB_stat");

  /** Layout of <code>MDB_envinfo</code>. */
  public static final StructLayout MDB_ENVINFO =
      MemoryLayout.structLayout(
              ADDRESS.withName("me_mapaddr"),
              JAVA_LONG.withName("me_mapsize"),
              JAVA_LONG.withName("me_last_pgno"),
              JAVA_LONG.withName("me_last_txnid"),
              JAVA_INT.withName("me_maxreaders"),
              JAVA_INT.withName("me_numreaders"))
          .withName("MDB_envinfo");

  /** A pointer to an <code>MDB_val</code>, as LMDB passes keys to a comparator. */
  static final AddressLayout MDB_VAL_POINTER = ADDRESS.withTargetLayout(MDB_VAL);

  // ---- callback types ------------------------------------------------------------------------

  /**
   * <code>MDB_cmp_func</code>: <code>int (const MDB_val *a, const MDB_val *b)</code>. Each argument
   * is a 16-byte segment over the <code>MDB_val</code>; {@link #data(MemorySegment)} gives the
   * bytes it points to.
   */
  public static final FunctionDescriptor MDB_CMP_FUNC =
      FunctionDescriptor.of(JAVA_INT, MDB_VAL_POINTER, MDB_VAL_POINTER);

  /** <code>MDB_msg_func</code>: <code>int (const char *msg, void *ctx)</code>. */
  public static final FunctionDescriptor MDB_MSG_FUNC =
      FunctionDescriptor.of(JAVA_INT, ADDRESS, JAVA_LONG);

  /** <code>MDB_assert_func</code>: <code>void (MDB_env *env, const char *msg)</code>. */
  public static final FunctionDescriptor MDB_ASSERT_FUNC =
      FunctionDescriptor.ofVoid(JAVA_LONG, ADDRESS);

  /**
   * <code>MDB_rel_func</code>: <code>void (MDB_val *item, void *oldptr, void *newptr, void
   * *relctx)</code>.
   */
  public static final FunctionDescriptor MDB_REL_FUNC =
      FunctionDescriptor.ofVoid(MDB_VAL_POINTER, JAVA_LONG, JAVA_LONG, JAVA_LONG);

  // ---- loading -------------------------------------------------------------------------------

  private static final Linker LINKER = Linker.nativeLinker();
  private static final Linker.Option CRITICAL = Linker.Option.critical(false);

  /** Symbols bound as critical calls, recorded at class initialisation for tests. */
  static final Set<String> CRITICAL_SYMBOLS = new TreeSet<>();

  private static final SymbolLookup LMDB;

  static {
    if (ADDRESS.byteSize() != Long.BYTES) {
      throw new UnsupportedOperationException("LMDB bindings need a 64-bit JVM");
    }
    LMDB = load();
  }

  // ---- C type layouts that used in the bindings
  // --------------------------------------------------

  private static final ValueLayout L = JAVA_LONG;
  private static final ValueLayout I = JAVA_INT;
  private static final ValueLayout A = ADDRESS;

  private static final ValueLayout C_MODE = MACOS ? JAVA_SHORT : JAVA_INT;
  private static final ValueLayout C_FILEHANDLE = WINDOWS ? JAVA_LONG : JAVA_INT;

  // ---- bindings ------------------------------------------------------------------------------

  private static final MethodHandle MDB_CMP = bind("mdb_cmp", JAVA_INT, L, I, A, A);
  private static final MethodHandle MDB_CMP_CRITICAL =
      bindCritical("mdb_cmp", JAVA_INT, L, I, A, A);
  private static final MethodHandle MDB_CURSOR_CLOSE = bindVoid("mdb_cursor_close", L);
  private static final MethodHandle MDB_CURSOR_COUNT =
      bindCritical("mdb_cursor_count", JAVA_INT, L, A);
  private static final MethodHandle MDB_CURSOR_DBI = bindCritical("mdb_cursor_dbi", JAVA_INT, L);
  private static final MethodHandle MDB_CURSOR_DEL = bind("mdb_cursor_del", JAVA_INT, L, I);
  private static final MethodHandle MDB_CURSOR_GET = bind("mdb_cursor_get", JAVA_INT, L, A, A, I);
  private static final MethodHandle MDB_CURSOR_GET_CRITICAL =
      bindCritical("mdb_cursor_get", JAVA_INT, L, A, A, I);
  private static final MethodHandle MDB_CURSOR_OPEN = bind("mdb_cursor_open", JAVA_INT, L, I, A);
  private static final MethodHandle MDB_CURSOR_PUT = bind("mdb_cursor_put", JAVA_INT, L, A, A, I);
  private static final MethodHandle MDB_CURSOR_RENEW = bind("mdb_cursor_renew", JAVA_INT, L, L);
  private static final MethodHandle MDB_CURSOR_TXN = bindCritical("mdb_cursor_txn", JAVA_LONG, L);
  private static final MethodHandle MDB_DBI_CLOSE = bindVoid("mdb_dbi_close", L, I);
  private static final MethodHandle MDB_DBI_FLAGS = bind("mdb_dbi_flags", JAVA_INT, L, I, A);
  private static final MethodHandle MDB_DBI_OPEN = bind("mdb_dbi_open", JAVA_INT, L, A, I, A);
  private static final MethodHandle MDB_DCMP = bind("mdb_dcmp", JAVA_INT, L, I, A, A);
  private static final MethodHandle MDB_DCMP_CRITICAL =
      bindCritical("mdb_dcmp", JAVA_INT, L, I, A, A);
  private static final MethodHandle MDB_DEL = bind("mdb_del", JAVA_INT, L, I, A, A);
  private static final MethodHandle MDB_DROP = bind("mdb_drop", JAVA_INT, L, I, I);
  private static final MethodHandle MDB_ENV_CLOSE = bindVoid("mdb_env_close", L);
  private static final MethodHandle MDB_ENV_COPY = bind("mdb_env_copy", JAVA_INT, L, A);
  private static final MethodHandle MDB_ENV_COPY2 = bind("mdb_env_copy2", JAVA_INT, L, A, I);
  private static final MethodHandle MDB_ENV_COPYFD =
      widen(bind("mdb_env_copyfd", JAVA_INT, L, C_FILEHANDLE), 1, long.class);
  private static final MethodHandle MDB_ENV_COPYFD2 =
      widen(bind("mdb_env_copyfd2", JAVA_INT, L, C_FILEHANDLE, I), 1, long.class);
  private static final MethodHandle MDB_ENV_CREATE = bind("mdb_env_create", JAVA_INT, A);
  private static final MethodHandle MDB_ENV_GET_FD = bind("mdb_env_get_fd", JAVA_INT, L, A);
  private static final MethodHandle MDB_ENV_GET_FLAGS = bind("mdb_env_get_flags", JAVA_INT, L, A);
  private static final MethodHandle MDB_ENV_GET_MAXKEYSIZE =
      bindCritical("mdb_env_get_maxkeysize", JAVA_INT, L);
  private static final MethodHandle MDB_ENV_GET_MAXREADERS =
      bind("mdb_env_get_maxreaders", JAVA_INT, L, A);
  private static final MethodHandle MDB_ENV_GET_PATH = bind("mdb_env_get_path", JAVA_INT, L, A);
  private static final MethodHandle MDB_ENV_GET_USERCTX = bind("mdb_env_get_userctx", JAVA_LONG, L);
  private static final MethodHandle MDB_ENV_INFO = bind("mdb_env_info", JAVA_INT, L, A);
  private static final MethodHandle MDB_ENV_OPEN =
      widen(bind("mdb_env_open", JAVA_INT, L, A, I, C_MODE), 3, int.class);
  private static final MethodHandle MDB_ENV_SET_ASSERT = bind("mdb_env_set_assert", JAVA_INT, L, A);
  private static final MethodHandle MDB_ENV_SET_FLAGS =
      bind("mdb_env_set_flags", JAVA_INT, L, I, I);
  private static final MethodHandle MDB_ENV_SET_MAPSIZE =
      bind("mdb_env_set_mapsize", JAVA_INT, L, L);
  private static final MethodHandle MDB_ENV_SET_MAXDBS = bind("mdb_env_set_maxdbs", JAVA_INT, L, I);
  private static final MethodHandle MDB_ENV_SET_MAXREADERS =
      bind("mdb_env_set_maxreaders", JAVA_INT, L, I);
  private static final MethodHandle MDB_ENV_SET_USERCTX =
      bind("mdb_env_set_userctx", JAVA_INT, L, L);
  private static final MethodHandle MDB_ENV_STAT = bind("mdb_env_stat", JAVA_INT, L, A);
  private static final MethodHandle MDB_ENV_SYNC = bind("mdb_env_sync", JAVA_INT, L, I);
  private static final MethodHandle MDB_GET = bind("mdb_get", JAVA_INT, L, I, A, A);
  private static final MethodHandle MDB_GET_CRITICAL =
      bindCritical("mdb_get", JAVA_INT, L, I, A, A);
  private static final MethodHandle MDB_PUT = bind("mdb_put", JAVA_INT, L, I, A, A, I);
  private static final MethodHandle MDB_READER_CHECK = bind("mdb_reader_check", JAVA_INT, L, A);
  private static final MethodHandle MDB_READER_LIST = bind("mdb_reader_list", JAVA_INT, L, A, L);
  private static final MethodHandle MDB_SET_COMPARE = bind("mdb_set_compare", JAVA_INT, L, I, A);
  private static final MethodHandle MDB_SET_DUPSORT = bind("mdb_set_dupsort", JAVA_INT, L, I, A);
  private static final MethodHandle MDB_SET_RELCTX = bind("mdb_set_relctx", JAVA_INT, L, I, L);
  private static final MethodHandle MDB_SET_RELFUNC = bind("mdb_set_relfunc", JAVA_INT, L, I, A);
  private static final MethodHandle MDB_STAT_FN = bind("mdb_stat", JAVA_INT, L, I, A);
  private static final MethodHandle MDB_STRERROR = bind("mdb_strerror", ADDRESS, I);
  private static final MethodHandle MDB_TXN_ABORT = bindVoid("mdb_txn_abort", L);
  private static final MethodHandle MDB_TXN_BEGIN = bind("mdb_txn_begin", JAVA_INT, L, L, I, A);
  private static final MethodHandle MDB_TXN_COMMIT = bind("mdb_txn_commit", JAVA_INT, L);
  private static final MethodHandle MDB_TXN_COMMIT2 = bind("mdb_txn_commit2", JAVA_INT, L, I);
  private static final MethodHandle MDB_TXN_ENV = bindCritical("mdb_txn_env", JAVA_LONG, L);
  private static final MethodHandle MDB_TXN_ID = bindCritical("mdb_txn_id", JAVA_LONG, L);
  private static final MethodHandle MDB_TXN_RENEW = bind("mdb_txn_renew", JAVA_INT, L);
  private static final MethodHandle MDB_TXN_RESET = bindVoid("mdb_txn_reset", L);
  private static final MethodHandle MDB_VERSION = bind("mdb_version", ADDRESS, A, A, A);

  private Library() {}

  // ---- the bindings, in lmdb.h's alphabetical order ------------------------------------------

  /**
   * <code>int mdb_cmp(MDB_txn *txn, MDB_dbi dbi, const MDB_val *a, const MDB_val *b)</code>.
   *
   * @param txn transaction handle
   * @param dbi database handle
   * @param a first <code>MDB_val</code>
   * @param b second <code>MDB_val</code>
   * @return &lt; 0, 0 or &gt; 0 as <code>a</code> sorts before, with or after <code>b</code>
   */
  public static int mdb_cmp(
      final long txn, final int dbi, final MemorySegment a, final MemorySegment b) {
    try {
      return (int) MDB_CMP.invokeExact(txn, dbi, a, b);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * {@link #mdb_cmp}, as a critical call, for a database without a Java comparator.
   *
   * @param txn transaction handle
   * @param dbi database handle
   * @param a first <code>MDB_val</code>
   * @param b second <code>MDB_val</code>
   * @return &lt; 0, 0 or &gt; 0 as <code>a</code> sorts before, with or after <code>b</code>
   */
  public static int mdb_cmp_critical(
      final long txn, final int dbi, final MemorySegment a, final MemorySegment b) {
    try {
      return (int) MDB_CMP_CRITICAL.invokeExact(txn, dbi, a, b);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>void mdb_cursor_close(MDB_cursor *cursor)</code>.
   *
   * @param cursor cursor handle
   */
  public static void mdb_cursor_close(final long cursor) {
    try {
      MDB_CURSOR_CLOSE.invokeExact(cursor);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_cursor_count(MDB_cursor *cursor, mdb_size_t *countp)</code>.
   *
   * @param cursor cursor handle
   * @param countp out: 8-byte slot receiving the number of duplicates
   * @return result code
   */
  public static int mdb_cursor_count(final long cursor, final MemorySegment countp) {
    try {
      return (int) MDB_CURSOR_COUNT.invokeExact(cursor, countp);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>MDB_dbi mdb_cursor_dbi(MDB_cursor *cursor)</code>.
   *
   * @param cursor cursor handle
   * @return the cursor's database handle
   */
  public static int mdb_cursor_dbi(final long cursor) {
    try {
      return (int) MDB_CURSOR_DBI.invokeExact(cursor);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_cursor_del(MDB_cursor *cursor, unsigned int flags)</code>.
   *
   * @param cursor cursor handle
   * @param flags <code>MDB_NODUPDATA</code> or 0
   * @return result code
   */
  public static int mdb_cursor_del(final long cursor, final int flags) {
    try {
      return (int) MDB_CURSOR_DEL.invokeExact(cursor, flags);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_cursor_get(MDB_cursor *cursor, MDB_val *key, MDB_val *data, MDB_cursor_op op)
   * </code>.
   *
   * @param cursor cursor handle
   * @param key in and out: <code>MDB_val</code>
   * @param data in and out: <code>MDB_val</code>
   * @param op cursor operation
   * @return result code
   */
  public static int mdb_cursor_get(
      final long cursor, final MemorySegment key, final MemorySegment data, final int op) {
    try {
      return (int) MDB_CURSOR_GET.invokeExact(cursor, key, data, op);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * {@link #mdb_cursor_get}, as a critical call, for a database without a Java comparator.
   *
   * @param cursor cursor handle
   * @param key in and out: <code>MDB_val</code>
   * @param data in and out: <code>MDB_val</code>
   * @param op cursor operation
   * @return result code
   */
  public static int mdb_cursor_get_critical(
      final long cursor, final MemorySegment key, final MemorySegment data, final int op) {
    try {
      return (int) MDB_CURSOR_GET_CRITICAL.invokeExact(cursor, key, data, op);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_cursor_open(MDB_txn *txn, MDB_dbi dbi, MDB_cursor **cursor)</code>.
   *
   * @param txn transaction handle
   * @param dbi database handle
   * @param cursor out: 8-byte slot receiving the cursor handle
   * @return result code
   */
  public static int mdb_cursor_open(final long txn, final int dbi, final MemorySegment cursor) {
    try {
      return (int) MDB_CURSOR_OPEN.invokeExact(txn, dbi, cursor);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_cursor_put(MDB_cursor *cursor, MDB_val *key, MDB_val *data, unsigned int flags)
   * </code>.
   *
   * @param cursor cursor handle
   * @param key <code>MDB_val</code>
   * @param data in, and out with <code>MDB_RESERVE</code>: <code>MDB_val</code>
   * @param flags put flags
   * @return result code
   */
  public static int mdb_cursor_put(
      final long cursor, final MemorySegment key, final MemorySegment data, final int flags) {
    try {
      return (int) MDB_CURSOR_PUT.invokeExact(cursor, key, data, flags);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_cursor_renew(MDB_txn *txn, MDB_cursor *cursor)</code>.
   *
   * @param txn read-only transaction handle
   * @param cursor cursor handle
   * @return result code
   */
  public static int mdb_cursor_renew(final long txn, final long cursor) {
    try {
      return (int) MDB_CURSOR_RENEW.invokeExact(txn, cursor);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>MDB_txn *mdb_cursor_txn(MDB_cursor *cursor)</code>.
   *
   * @param cursor cursor handle
   * @return the cursor's transaction handle
   */
  public static long mdb_cursor_txn(final long cursor) {
    try {
      return (long) MDB_CURSOR_TXN.invokeExact(cursor);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>void mdb_dbi_close(MDB_env *env, MDB_dbi dbi)</code>.
   *
   * @param env environment handle
   * @param dbi database handle
   */
  public static void mdb_dbi_close(final long env, final int dbi) {
    try {
      MDB_DBI_CLOSE.invokeExact(env, dbi);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_dbi_flags(MDB_txn *txn, MDB_dbi dbi, unsigned int *flags)</code>.
   *
   * @param txn transaction handle
   * @param dbi database handle
   * @param flags out: 4-byte slot receiving the flags
   * @return result code
   */
  public static int mdb_dbi_flags(final long txn, final int dbi, final MemorySegment flags) {
    try {
      return (int) MDB_DBI_FLAGS.invokeExact(txn, dbi, flags);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_dbi_open(MDB_txn *txn, const char *name, unsigned int flags, MDB_dbi *dbi)
   * </code>.
   *
   * @param txn transaction handle
   * @param name NUL-terminated name, or {@link MemorySegment#NULL} for the main database
   * @param flags database flags
   * @param dbi out: 4-byte slot receiving the database handle
   * @return result code
   */
  public static int mdb_dbi_open(
      final long txn, final MemorySegment name, final int flags, final MemorySegment dbi) {
    try {
      return (int) MDB_DBI_OPEN.invokeExact(txn, name, flags, dbi);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_dcmp(MDB_txn *txn, MDB_dbi dbi, const MDB_val *a, const MDB_val *b)</code>.
   *
   * @param txn transaction handle
   * @param dbi database handle
   * @param a first <code>MDB_val</code>
   * @param b second <code>MDB_val</code>
   * @return &lt; 0, 0 or &gt; 0 as <code>a</code> sorts before, with or after <code>b</code>
   */
  public static int mdb_dcmp(
      final long txn, final int dbi, final MemorySegment a, final MemorySegment b) {
    try {
      return (int) MDB_DCMP.invokeExact(txn, dbi, a, b);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * {@link #mdb_dcmp}, as a critical call, for a database without a Java comparator.
   *
   * @param txn transaction handle
   * @param dbi database handle
   * @param a first <code>MDB_val</code>
   * @param b second <code>MDB_val</code>
   * @return &lt; 0, 0 or &gt; 0 as <code>a</code> sorts before, with or after <code>b</code>
   */
  public static int mdb_dcmp_critical(
      final long txn, final int dbi, final MemorySegment a, final MemorySegment b) {
    try {
      return (int) MDB_DCMP_CRITICAL.invokeExact(txn, dbi, a, b);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_del(MDB_txn *txn, MDB_dbi dbi, MDB_val *key, MDB_val *data)</code>.
   *
   * @param txn transaction handle
   * @param dbi database handle
   * @param key <code>MDB_val</code>
   * @param data <code>MDB_val</code> of the duplicate to delete, or {@link MemorySegment#NULL}
   * @return result code
   */
  public static int mdb_del(
      final long txn, final int dbi, final MemorySegment key, final MemorySegment data) {
    try {
      return (int) MDB_DEL.invokeExact(txn, dbi, key, data);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_drop(MDB_txn *txn, MDB_dbi dbi, int del)</code>.
   *
   * @param txn transaction handle
   * @param dbi database handle
   * @param del 1 to delete the database, 0 to empty it
   * @return result code
   */
  public static int mdb_drop(final long txn, final int dbi, final int del) {
    try {
      return (int) MDB_DROP.invokeExact(txn, dbi, del);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>void mdb_env_close(MDB_env *env)</code>.
   *
   * @param env environment handle
   */
  public static void mdb_env_close(final long env) {
    try {
      MDB_ENV_CLOSE.invokeExact(env);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_copy(MDB_env *env, const char *path)</code>.
   *
   * @param env environment handle
   * @param path NUL-terminated UTF-8 path
   * @return result code
   */
  public static int mdb_env_copy(final long env, final MemorySegment path) {
    try {
      return (int) MDB_ENV_COPY.invokeExact(env, path);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_copy2(MDB_env *env, const char *path, unsigned int flags)</code>.
   *
   * @param env environment handle
   * @param path NUL-terminated UTF-8 path
   * @param flags copy flags
   * @return result code
   */
  public static int mdb_env_copy2(final long env, final MemorySegment path, final int flags) {
    try {
      return (int) MDB_ENV_COPY2.invokeExact(env, path, flags);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_copyfd(MDB_env *env, mdb_filehandle_t fd)</code>.
   *
   * @param env environment handle
   * @param fd file descriptor on POSIX, <code>HANDLE</code> on Windows
   * @return result code
   */
  public static int mdb_env_copyfd(final long env, final long fd) {
    try {
      return (int) MDB_ENV_COPYFD.invokeExact(env, fd);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_copyfd2(MDB_env *env, mdb_filehandle_t fd, unsigned int flags)</code>.
   *
   * @param env environment handle
   * @param fd file descriptor on POSIX, <code>HANDLE</code> on Windows
   * @param flags copy flags
   * @return result code
   */
  public static int mdb_env_copyfd2(final long env, final long fd, final int flags) {
    try {
      return (int) MDB_ENV_COPYFD2.invokeExact(env, fd, flags);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_create(MDB_env **env)</code>.
   *
   * @param env out: 8-byte slot receiving the environment handle
   * @return result code
   */
  public static int mdb_env_create(final MemorySegment env) {
    try {
      return (int) MDB_ENV_CREATE.invokeExact(env);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_get_fd(MDB_env *env, mdb_filehandle_t *fd)</code>.
   *
   * @param env environment handle
   * @param fd out: slot receiving a 4-byte descriptor on POSIX or an 8-byte <code>HANDLE</code> on
   *     Windows
   * @return result code
   */
  public static int mdb_env_get_fd(final long env, final MemorySegment fd) {
    try {
      return (int) MDB_ENV_GET_FD.invokeExact(env, fd);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_get_flags(MDB_env *env, unsigned int *flags)</code>.
   *
   * @param env environment handle
   * @param flags out: 4-byte slot receiving the flags
   * @return result code
   */
  public static int mdb_env_get_flags(final long env, final MemorySegment flags) {
    try {
      return (int) MDB_ENV_GET_FLAGS.invokeExact(env, flags);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_get_maxkeysize(MDB_env *env)</code>.
   *
   * @param env environment handle
   * @return the largest key size in bytes
   */
  public static int mdb_env_get_maxkeysize(final long env) {
    try {
      return (int) MDB_ENV_GET_MAXKEYSIZE.invokeExact(env);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_get_maxreaders(MDB_env *env, unsigned int *readers)</code>.
   *
   * @param env environment handle
   * @param readers out: 4-byte slot receiving the reader limit
   * @return result code
   */
  public static int mdb_env_get_maxreaders(final long env, final MemorySegment readers) {
    try {
      return (int) MDB_ENV_GET_MAXREADERS.invokeExact(env, readers);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_get_path(MDB_env *env, const char **path)</code>.
   *
   * @param env environment handle
   * @param path out: 8-byte slot receiving the address of the environment's path
   * @return result code
   */
  public static int mdb_env_get_path(final long env, final MemorySegment path) {
    try {
      return (int) MDB_ENV_GET_PATH.invokeExact(env, path);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>void *mdb_env_get_userctx(MDB_env *env)</code>.
   *
   * @param env environment handle
   * @return the user context address
   */
  public static long mdb_env_get_userctx(final long env) {
    try {
      return (long) MDB_ENV_GET_USERCTX.invokeExact(env);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_info(MDB_env *env, MDB_envinfo *stat)</code>.
   *
   * @param env environment handle
   * @param stat out: segment of {@link #MDB_ENVINFO}
   * @return result code
   */
  public static int mdb_env_info(final long env, final MemorySegment stat) {
    try {
      return (int) MDB_ENV_INFO.invokeExact(env, stat);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_open(MDB_env *env, const char *path, unsigned int flags, mdb_mode_t mode)
   * </code>.
   *
   * @param env environment handle
   * @param path NUL-terminated UTF-8 path
   * @param flags environment flags
   * @param mode file permissions (ignored on Windows)
   * @return result code
   */
  public static int mdb_env_open(
      final long env, final MemorySegment path, final int flags, final int mode) {
    try {
      return (int) MDB_ENV_OPEN.invokeExact(env, path, flags, mode);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_set_assert(MDB_env *env, MDB_assert_func *func)</code>.
   *
   * @param env environment handle
   * @param func upcall stub of {@link #MDB_ASSERT_FUNC}
   * @return result code
   */
  public static int mdb_env_set_assert(final long env, final MemorySegment func) {
    try {
      return (int) MDB_ENV_SET_ASSERT.invokeExact(env, func);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_set_flags(MDB_env *env, unsigned int flags, int onoff)</code>.
   *
   * @param env environment handle
   * @param flags environment flags to change
   * @param onoff 1 to set them, 0 to clear them
   * @return result code
   */
  public static int mdb_env_set_flags(final long env, final int flags, final int onoff) {
    try {
      return (int) MDB_ENV_SET_FLAGS.invokeExact(env, flags, onoff);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_set_mapsize(MDB_env *env, mdb_size_t size)</code>.
   *
   * @param env environment handle
   * @param size map size in bytes
   * @return result code
   */
  public static int mdb_env_set_mapsize(final long env, final long size) {
    try {
      return (int) MDB_ENV_SET_MAPSIZE.invokeExact(env, size);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_set_maxdbs(MDB_env *env, MDB_dbi dbs)</code>.
   *
   * @param env environment handle
   * @param dbs maximum number of named databases
   * @return result code
   */
  public static int mdb_env_set_maxdbs(final long env, final int dbs) {
    try {
      return (int) MDB_ENV_SET_MAXDBS.invokeExact(env, dbs);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_set_maxreaders(MDB_env *env, unsigned int readers)</code>.
   *
   * @param env environment handle
   * @param readers maximum number of reader slots
   * @return result code
   */
  public static int mdb_env_set_maxreaders(final long env, final int readers) {
    try {
      return (int) MDB_ENV_SET_MAXREADERS.invokeExact(env, readers);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_set_userctx(MDB_env *env, void *ctx)</code>.
   *
   * @param env environment handle
   * @param ctx user context address
   * @return result code
   */
  public static int mdb_env_set_userctx(final long env, final long ctx) {
    try {
      return (int) MDB_ENV_SET_USERCTX.invokeExact(env, ctx);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_stat(MDB_env *env, MDB_stat *stat)</code>.
   *
   * @param env environment handle
   * @param stat out: segment of {@link #MDB_STAT}
   * @return result code
   */
  public static int mdb_env_stat(final long env, final MemorySegment stat) {
    try {
      return (int) MDB_ENV_STAT.invokeExact(env, stat);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_env_sync(MDB_env *env, int force)</code>.
   *
   * @param env environment handle
   * @param force 1 to flush synchronously even with <code>MDB_NOSYNC</code>
   * @return result code
   */
  public static int mdb_env_sync(final long env, final int force) {
    try {
      return (int) MDB_ENV_SYNC.invokeExact(env, force);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_get(MDB_txn *txn, MDB_dbi dbi, MDB_val *key, MDB_val *data)</code>.
   *
   * @param txn transaction handle
   * @param dbi database handle
   * @param key <code>MDB_val</code>
   * @param data out: <code>MDB_val</code>
   * @return result code
   */
  public static int mdb_get(
      final long txn, final int dbi, final MemorySegment key, final MemorySegment data) {
    try {
      return (int) MDB_GET.invokeExact(txn, dbi, key, data);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * {@link #mdb_get}, as a critical call, for a database without a Java comparator.
   *
   * @param txn transaction handle
   * @param dbi database handle
   * @param key <code>MDB_val</code>
   * @param data out: <code>MDB_val</code>
   * @return result code
   */
  public static int mdb_get_critical(
      final long txn, final int dbi, final MemorySegment key, final MemorySegment data) {
    try {
      return (int) MDB_GET_CRITICAL.invokeExact(txn, dbi, key, data);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_put(MDB_txn *txn, MDB_dbi dbi, MDB_val *key, MDB_val *data, unsigned int flags)
   * </code>.
   *
   * @param txn transaction handle
   * @param dbi database handle
   * @param key <code>MDB_val</code>
   * @param data in, and out with <code>MDB_RESERVE</code>: <code>MDB_val</code>
   * @param flags put flags
   * @return result code
   */
  public static int mdb_put(
      final long txn,
      final int dbi,
      final MemorySegment key,
      final MemorySegment data,
      final int flags) {
    try {
      return (int) MDB_PUT.invokeExact(txn, dbi, key, data, flags);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_reader_check(MDB_env *env, int *dead)</code>.
   *
   * @param env environment handle
   * @param dead out: 4-byte slot receiving the number of stale slots cleared
   * @return result code
   */
  public static int mdb_reader_check(final long env, final MemorySegment dead) {
    try {
      return (int) MDB_READER_CHECK.invokeExact(env, dead);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_reader_list(MDB_env *env, MDB_msg_func *func, void *ctx)</code>.
   *
   * @param env environment handle
   * @param func upcall stub of {@link #MDB_MSG_FUNC}
   * @param ctx context address passed to <code>func</code>
   * @return result code
   */
  public static int mdb_reader_list(final long env, final MemorySegment func, final long ctx) {
    try {
      return (int) MDB_READER_LIST.invokeExact(env, func, ctx);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_set_compare(MDB_txn *txn, MDB_dbi dbi, MDB_cmp_func *cmp)</code>.
   *
   * @param txn transaction handle
   * @param dbi database handle
   * @param cmp upcall stub of {@link #MDB_CMP_FUNC}
   * @return result code
   */
  public static int mdb_set_compare(final long txn, final int dbi, final MemorySegment cmp) {
    try {
      return (int) MDB_SET_COMPARE.invokeExact(txn, dbi, cmp);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_set_dupsort(MDB_txn *txn, MDB_dbi dbi, MDB_cmp_func *cmp)</code>.
   *
   * @param txn transaction handle
   * @param dbi database handle
   * @param cmp upcall stub of {@link #MDB_CMP_FUNC}
   * @return result code
   */
  public static int mdb_set_dupsort(final long txn, final int dbi, final MemorySegment cmp) {
    try {
      return (int) MDB_SET_DUPSORT.invokeExact(txn, dbi, cmp);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_set_relctx(MDB_txn *txn, MDB_dbi dbi, void *ctx)</code>.
   *
   * @param txn transaction handle
   * @param dbi database handle
   * @param ctx context address passed to the relocation function
   * @return result code
   */
  public static int mdb_set_relctx(final long txn, final int dbi, final long ctx) {
    try {
      return (int) MDB_SET_RELCTX.invokeExact(txn, dbi, ctx);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_set_relfunc(MDB_txn *txn, MDB_dbi dbi, MDB_rel_func *rel)</code>.
   *
   * @param txn transaction handle
   * @param dbi database handle
   * @param rel upcall stub of {@link #MDB_REL_FUNC}
   * @return result code
   */
  public static int mdb_set_relfunc(final long txn, final int dbi, final MemorySegment rel) {
    try {
      return (int) MDB_SET_RELFUNC.invokeExact(txn, dbi, rel);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_stat(MDB_txn *txn, MDB_dbi dbi, MDB_stat *stat)</code>.
   *
   * @param txn transaction handle
   * @param dbi database handle
   * @param stat out: segment of {@link #MDB_STAT}
   * @return result code
   */
  public static int mdb_stat(final long txn, final int dbi, final MemorySegment stat) {
    try {
      return (int) MDB_STAT_FN.invokeExact(txn, dbi, stat);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>char *mdb_strerror(int err)</code>.
   *
   * @param err result code
   * @return the message, read with {@link #string(MemorySegment)}
   */
  public static MemorySegment mdb_strerror(final int err) {
    try {
      return (MemorySegment) MDB_STRERROR.invokeExact(err);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>void mdb_txn_abort(MDB_txn *txn)</code>.
   *
   * @param txn transaction handle
   */
  public static void mdb_txn_abort(final long txn) {
    try {
      MDB_TXN_ABORT.invokeExact(txn);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_txn_begin(MDB_env *env, MDB_txn *parent, unsigned int flags, MDB_txn **txn)
   * </code>.
   *
   * @param env environment handle
   * @param parent parent transaction handle, or 0
   * @param flags transaction flags
   * @param txn out: 8-byte slot receiving the transaction handle
   * @return result code
   */
  public static int mdb_txn_begin(
      final long env, final long parent, final int flags, final MemorySegment txn) {
    try {
      return (int) MDB_TXN_BEGIN.invokeExact(env, parent, flags, txn);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_txn_commit(MDB_txn *txn)</code>. The handle is freed whether or not the commit
   * succeeds.
   *
   * @param txn transaction handle
   * @return result code
   */
  public static int mdb_txn_commit(final long txn) {
    try {
      return (int) MDB_TXN_COMMIT.invokeExact(txn);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_txn_commit2(MDB_txn *txn, unsigned int flags)</code> (LMDB 0.9.38).
   *
   * @param txn transaction handle
   * @param flags {@link #MDB_TXN_KEEP} to keep the handle if the commit fails, or 0
   * @return result code
   */
  public static int mdb_txn_commit2(final long txn, final int flags) {
    try {
      return (int) MDB_TXN_COMMIT2.invokeExact(txn, flags);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>MDB_env *mdb_txn_env(MDB_txn *txn)</code>.
   *
   * @param txn transaction handle
   * @return the transaction's environment handle
   */
  public static long mdb_txn_env(final long txn) {
    try {
      return (long) MDB_TXN_ENV.invokeExact(txn);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>mdb_size_t mdb_txn_id(MDB_txn *txn)</code>.
   *
   * @param txn transaction handle
   * @return the transaction ID
   */
  public static long mdb_txn_id(final long txn) {
    try {
      return (long) MDB_TXN_ID.invokeExact(txn);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>int mdb_txn_renew(MDB_txn *txn)</code>.
   *
   * @param txn reset read-only transaction handle
   * @return result code
   */
  public static int mdb_txn_renew(final long txn) {
    try {
      return (int) MDB_TXN_RENEW.invokeExact(txn);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>void mdb_txn_reset(MDB_txn *txn)</code>.
   *
   * @param txn read-only transaction handle
   */
  public static void mdb_txn_reset(final long txn) {
    try {
      MDB_TXN_RESET.invokeExact(txn);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  /**
   * <code>char *mdb_version(int *major, int *minor, int *patch)</code>.
   *
   * @param major out: 4-byte slot, or {@link MemorySegment#NULL}
   * @param minor out: 4-byte slot, or {@link MemorySegment#NULL}
   * @param patch out: 4-byte slot, or {@link MemorySegment#NULL}
   * @return the version string, read with {@link #string(MemorySegment)}
   */
  public static MemorySegment mdb_version(
      final MemorySegment major, final MemorySegment minor, final MemorySegment patch) {
    try {
      return (MemorySegment) MDB_VERSION.invokeExact(major, minor, patch);
    } catch (final Throwable t) {
      throw rethrow(t);
    }
  }

  // ---- native memory helpers -----------------------------------------------------------------

  /**
   * Returns a segment over native memory that LMDB owns, such as a value in the memory map. It is
   * in the global scope: the caller must not use it after LMDB stops guaranteeing the memory.
   *
   * @param address start address
   * @param size size in bytes
   * @return a segment of <code>size</code> bytes at <code>address</code>
   */
  public static MemorySegment segment(final long address, final long size) {
    return MemorySegment.ofAddress(address).reinterpret(size);
  }

  /**
   * Returns the bytes an <code>MDB_val</code> points to.
   *
   * @param val segment over an <code>MDB_val</code>
   * @return a segment of <code>mv_size</code> bytes at <code>mv_data</code>
   */
  public static MemorySegment data(final MemorySegment val) {
    return segment(val.get(JAVA_LONG, MV_DATA), val.get(JAVA_LONG, MV_SIZE));
  }

  /**
   * Reads a NUL-terminated UTF-8 string that LMDB returned.
   *
   * @param cstr address of the string, as a segment of any size
   * @return the string, or null if <code>cstr</code> is {@link MemorySegment#NULL}
   */
  public static String string(final MemorySegment cstr) {
    if (cstr.address() == 0) {
      return null;
    }
    return cstr.reinterpret(Long.MAX_VALUE).getString(0);
  }

  /**
   * Returns LMDB's message for a result code, as <code>mdb_strerror</code> does.
   *
   * <p>On Windows, <code>mdb_strerror</code> formats a system error into a buffer on its own stack,
   * which is gone by the time Java reads it, and in the ANSI code page. There, a code that is not
   * in LMDB's own message table, nor one of the C runtime codes LMDB passes to <code>strerror
   * </code>, is formatted here instead, with <code>FormatMessageW</code> into memory that stays
   * valid.
   *
   * @param err result code
   * @return the message
   */
  public static String strerror(final int err) {
    if (!WINDOWS || err == 0 || isCrtCode(err)) {
      return string(mdb_strerror(err));
    }
    final MemorySegment msg = mdb_strerror(err);
    // LMDB's own messages are constants in its image; anything else is the dead stack buffer
    return Windows.inModule(msg) ? string(msg) : Windows.formatMessage(err);
  }

  /** The C runtime codes that Windows <code>mdb_strerror</code> passes to <code>strerror</code>. */
  static boolean isCrtCode(final int err) {
    switch (err) {
      case 2: // ENOENT
      case 5: // EIO
      case 12: // ENOMEM
      case 13: // EACCES
      case 16: // EBUSY
      case 22: // EINVAL
      case 28: // ENOSPC
        return true;
      default:
        return false;
    }
  }

  /** Win32 calls for {@link #strerror(int)}, bound only when first used on Windows. */
  static final class Windows {

    private static final int FORMAT_MESSAGE_IGNORE_INSERTS = 0x200;
    private static final int FORMAT_MESSAGE_FROM_SYSTEM = 0x1000;
    private static final int GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT = 0x2;
    private static final int GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS = 0x4;
    private static final int MESSAGE_CHARS = 1_024;

    private static final SymbolLookup KERNEL32 =
        SymbolLookup.libraryLookup("kernel32", Arena.global());

    /**
     * <code>DWORD FormatMessageW(DWORD, LPCVOID, DWORD, DWORD, LPWSTR, DWORD, va_list *)</code>.
     */
    private static final MethodHandle FORMAT_MESSAGE_W =
        LINKER.downcallHandle(
            KERNEL32.find("FormatMessageW").orElseThrow(),
            FunctionDescriptor.of(
                JAVA_INT, JAVA_INT, ADDRESS, JAVA_INT, JAVA_INT, ADDRESS, JAVA_INT, ADDRESS));

    /** <code>BOOL GetModuleHandleExW(DWORD, LPCWSTR, HMODULE *)</code>. */
    private static final MethodHandle GET_MODULE_HANDLE_EX_W =
        LINKER.downcallHandle(
            KERNEL32.find("GetModuleHandleExW").orElseThrow(),
            FunctionDescriptor.of(JAVA_INT, JAVA_INT, ADDRESS, ADDRESS));

    private Windows() {}

    /** True if the address is inside a loaded module's image, rather than on a stack. */
    static boolean inModule(final MemorySegment address) {
      try (Arena arena = Arena.ofConfined()) {
        final MemorySegment module = arena.allocate(ADDRESS);
        final int flags =
            GET_MODULE_HANDLE_EX_FLAG_FROM_ADDRESS | GET_MODULE_HANDLE_EX_FLAG_UNCHANGED_REFCOUNT;
        return (int) GET_MODULE_HANDLE_EX_W.invokeExact(flags, address, module) != 0;
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }

    /** The system's message for a Win32 error code, without its trailing line break. */
    static String formatMessage(final int err) {
      try (Arena arena = Arena.ofConfined()) {
        final MemorySegment buffer = arena.allocate(MESSAGE_CHARS * 2L);
        final int chars =
            (int)
                FORMAT_MESSAGE_W.invokeExact(
                    FORMAT_MESSAGE_FROM_SYSTEM | FORMAT_MESSAGE_IGNORE_INSERTS,
                    MemorySegment.NULL,
                    err,
                    0,
                    buffer,
                    MESSAGE_CHARS,
                    MemorySegment.NULL);
        final byte[] bytes = buffer.asSlice(0, chars * 2L).toArray(JAVA_BYTE);
        return new String(bytes, UTF_16LE).stripTrailing();
      } catch (final Throwable t) {
        throw rethrow(t);
      }
    }
  }

  /**
   * Makes a C function pointer that calls <code>target</code>, valid until <code>arena</code>
   * closes.
   *
   * @param target method handle whose type matches <code>function</code>
   * @param function one of {@link #MDB_CMP_FUNC}, {@link #MDB_MSG_FUNC}, {@link #MDB_ASSERT_FUNC}
   *     or {@link #MDB_REL_FUNC}
   * @param arena arena owning the stub
   * @return the function pointer
   */
  public static MemorySegment upcall(
      final MethodHandle target, final FunctionDescriptor function, final Arena arena) {
    return LINKER.upcallStub(target, function, arena);
  }

  // ---- binding machinery ---------------------------------------------------------------------

  private static MethodHandle bind(
      final String name, final MemoryLayout result, final MemoryLayout... args) {
    return downcall(LMDB, name, FunctionDescriptor.of(result, args));
  }

  private static MethodHandle bindVoid(final String name, final MemoryLayout... args) {
    return downcall(LMDB, name, FunctionDescriptor.ofVoid(args));
  }

  private static MethodHandle bindCritical(
      final String name, final MemoryLayout result, final MemoryLayout... args) {
    CRITICAL_SYMBOLS.add(name);
    return downcall(LMDB, name, FunctionDescriptor.of(result, args), CRITICAL);
  }

  /**
   * Returns a downcall handle for a symbol, or, if <code>lookup</code> lacks it, a handle of the
   * same type that throws {@link UnsupportedOperationException} naming the symbol.
   *
   * @param lookup where to find the symbol
   * @param name C function name
   * @param function its descriptor
   * @param options linker options
   * @return the handle
   */
  static MethodHandle downcall(
      final SymbolLookup lookup,
      final String name,
      final FunctionDescriptor function,
      final Linker.Option... options) {
    final Optional<MemorySegment> symbol = lookup.find(name);
    if (symbol.isPresent()) {
      return LINKER.downcallHandle(symbol.get(), function, options);
    }
    return missing(name, function.toMethodType());
  }

  private static MethodHandle missing(final String name, final MethodType type) {
    try {
      final MethodHandle make =
          insertArguments(
              MethodHandles.lookup()
                  .findConstructor(
                      UnsupportedOperationException.class, methodType(void.class, String.class)),
              0,
              name + " is not in the loaded LMDB library");
      final MethodHandle thrower =
          foldArguments(
              throwException(type.returnType(), UnsupportedOperationException.class), make);
      return dropArguments(thrower, 0, type.parameterList());
    } catch (final ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * Changes one parameter of a handle to a wider Java type, narrowing it to the C type on each
   * call. Used where the C type differs between platforms.
   */
  private static MethodHandle widen(
      final MethodHandle handle, final int position, final Class<?> type) {
    return explicitCastArguments(handle, handle.type().changeParameterType(position, type));
  }

  private static RuntimeException rethrow(final Throwable t) {
    if (t instanceof RuntimeException e) {
      return e;
    }
    if (t instanceof Error e) {
      throw e;
    }
    // A downcall declares no checked exceptions
    return new IllegalStateException(t);
  }

  private static SymbolLookup load() {
    final String name = TargetName.RESOLVED_FILENAME;
    if (!TargetName.IS_EXTERNAL) {
      return SymbolLookup.libraryLookup(Path.of(extract(name)), Arena.global());
    }
    return lookup(name);
  }

  /**
   * Finds an external library: a path, or a name looked up on the system library path as jnr-ffi
   * does.
   *
   * @param name path such as <code>/usr/lib/liblmdb.so</code>, file name such as <code>
   *     liblmdb.so.0</code>, or library name such as <code>lmdb</code>
   * @return the library's symbols
   */
  static SymbolLookup lookup(final String name) {
    if (name.indexOf('/') >= 0 || name.indexOf('\\') >= 0) {
      return SymbolLookup.libraryLookup(Path.of(name), Arena.global());
    }
    return SymbolLookup.libraryLookup(systemName(name), Arena.global());
  }

  /**
   * The file name to search for on the system library path: a name with no dot is a library name,
   * so <code>lmdb</code> becomes <code>liblmdb.so</code>, <code>liblmdb.dylib</code> or <code>
   * lmdb.dll</code>.
   */
  static String systemName(final String name) {
    return name.indexOf('.') < 0 ? System.mapLibraryName(name) : name;
  }

  static String extract(final String name) {
    final int dot = name.lastIndexOf('.');
    final String suffix = dot > name.lastIndexOf('/') ? name.substring(dot) : "";
    final File dir = new File(EXTRACT_DIR);
    if (!dir.exists() || !dir.isDirectory()) {
      throw new IllegalStateException("Invalid extraction directory " + dir);
    }
    try (InputStream in = resource(name)) {
      if (in == null) {
        throw new LmdbException("Classpath resource not found: " + name);
      }
      final File file = createTempFile("lmdbjava2-native-library-", suffix, dir);
      file.deleteOnExit();
      try (OutputStream out = Files.newOutputStream(file.toPath())) {
        in.transferTo(out);
      }
      return file.getAbsolutePath();
    } catch (final IOException e) {
      throw new LmdbException("Failed to extract " + name, e);
    }
  }

  private static InputStream resource(final String name) {
    final ClassLoader context = currentThread().getContextClassLoader();
    final InputStream in = context == null ? null : context.getResourceAsStream(name);
    return in != null ? in : Library.class.getClassLoader().getResourceAsStream(name);
  }
}
