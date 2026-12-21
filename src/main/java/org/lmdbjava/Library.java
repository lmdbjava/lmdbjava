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

import static java.io.File.createTempFile;
import static java.lang.System.getProperty;
import static java.lang.Thread.currentThread;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static jnr.ffi.LibraryLoader.create;
import static jnr.ffi.Runtime.getRuntime;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import jnr.ffi.Memory;
import jnr.ffi.Pointer;
import jnr.ffi.Struct;
import jnr.ffi.annotations.Delegate;
import jnr.ffi.annotations.Encoding;
import jnr.ffi.annotations.IgnoreError;
import jnr.ffi.annotations.In;
import jnr.ffi.annotations.Out;
import jnr.ffi.types.intptr_t;
import jnr.ffi.types.mode_t;
import jnr.ffi.types.size_t;

/**
 * JNR-FFI interface to LMDB.
 *
 * <p>For performance reasons pointers are used rather than structs.
 */
final class Library {

  /**
   * Java system property name that can be set to the path of an existing directory into which the
   * LMDB system library will be extracted from the LmdbJava JAR. If unspecified the LMDB system
   * library is extracted to the <code>java.io.tmpdir</code>. Ignored if the LMDB system library is
   * not being extracted from the LmdbJava JAR (as would be the case if other system properties
   * defined in <code>TargetName</code> have been set).
   */
  public static final String LMDB_EXTRACT_DIR_PROP = "lmdbjava.extract.dir";

  /** Indicates the directory where the LMDB system library will be extracted. */
  static final String EXTRACT_DIR =
      getProperty(LMDB_EXTRACT_DIR_PROP, getProperty("java.io.tmpdir"));

  static final Lmdb LIB;
  static final jnr.ffi.Runtime RUNTIME;

  /**
   * <code>mdb_txn_commit2</code> flag: keep the transaction handle if the commit fails, so it must
   * then be freed with <code>mdb_txn_abort</code> (<code>MDB_TXN_KEEP</code>, LMDB 0.9.38).
   */
  static final int MDB_TXN_KEEP = 0x40;

  /** Bytes in an out slot: enough for any value LMDB writes through an out parameter. */
  static final int OUT_SLOT_SIZE = 8;

  private static final Charset PATH_CHARSET =
      pathCharset(TargetName.IS_WINDOWS, getProperty("sun.jnu.encoding"));

  static {
    final String libToLoad;

    if (TargetName.IS_EXTERNAL) {
      libToLoad = TargetName.RESOLVED_FILENAME;
    } else {
      libToLoad = extract(TargetName.RESOLVED_FILENAME);
    }

    LIB = create(Lmdb.class).load(libToLoad);
    RUNTIME = getRuntime(LIB);
  }

  private Library() {}

  /**
   * Returns a new out slot for a binding's <code>@Out Pointer</code> parameter. It is Java heap
   * memory that jnr-ffi copies back after the call, as the <code>ByReference</code> types did.
   *
   * @return an out slot of {@link #OUT_SLOT_SIZE} bytes
   */
  static Pointer outSlot() {
    return Memory.allocate(RUNTIME, OUT_SLOT_SIZE);
  }

  /**
   * The absolute path as LMDB expects it: NUL-terminated, in UTF-8 on Windows, where LMDB converts
   * it to UTF-16 itself, and elsewhere in the encoding Java uses for file names.
   */
  static byte[] nativePath(final Path path) {
    final byte[] bytes = path.toAbsolutePath().toString().getBytes(PATH_CHARSET);
    return Arrays.copyOf(bytes, bytes.length + 1);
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

  static String extract(final String name) {
    final String suffix = name.substring(name.lastIndexOf('.'));
    final File file;
    try {
      final File dir = new File(EXTRACT_DIR);
      if (!dir.exists() || !dir.isDirectory()) {
        throw new IllegalStateException("Invalid extraction directory " + dir);
      }
      file = createTempFile("lmdbjava-native-library-", suffix, dir);
      file.deleteOnExit();
      try (InputStream in = resource(name);
          OutputStream out = Files.newOutputStream(file.toPath())) {
        requireNonNull(in, "Classpath resource not found");
        int bytes;
        final byte[] buffer = new byte[4_096];
        while (-1 != (bytes = in.read(buffer))) {
          out.write(buffer, 0, bytes);
        }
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

  /** Structure to wrap a native <code>MDB_envinfo</code>. Not for external use. */
  public static final class MDB_envinfo extends Struct {

    public final Pointer f0_me_mapaddr;
    public final size_t f1_me_mapsize;
    public final size_t f2_me_last_pgno;
    public final size_t f3_me_last_txnid;
    public final u_int32_t f4_me_maxreaders;
    public final u_int32_t f5_me_numreaders;

    MDB_envinfo(final jnr.ffi.Runtime runtime) {
      super(runtime);
      this.f0_me_mapaddr = new Pointer();
      this.f1_me_mapsize = new size_t();
      this.f2_me_last_pgno = new size_t();
      this.f3_me_last_txnid = new size_t();
      this.f4_me_maxreaders = new u_int32_t();
      this.f5_me_numreaders = new u_int32_t();
    }
  }

  /** Structure to wrap a native <code>MDB_stat</code>. Not for external use. */
  public static final class MDB_stat extends Struct {

    public final u_int32_t f0_ms_psize;
    public final u_int32_t f1_ms_depth;
    public final size_t f2_ms_branch_pages;
    public final size_t f3_ms_leaf_pages;
    public final size_t f4_ms_overflow_pages;
    public final size_t f5_ms_entries;

    MDB_stat(final jnr.ffi.Runtime runtime) {
      super(runtime);
      this.f0_ms_psize = new u_int32_t();
      this.f1_ms_depth = new u_int32_t();
      this.f2_ms_branch_pages = new size_t();
      this.f3_ms_leaf_pages = new size_t();
      this.f4_ms_overflow_pages = new size_t();
      this.f5_ms_entries = new size_t();
    }
  }

  /**
   * Comparator callback for <code>mdb_set_compare</code> and <code>mdb_set_dupsort</code>, matching
   * <code>MDB_cmp_func</code>.
   */
  public interface ComparatorCallback {

    @Delegate
    int compare(@In Pointer keyA, @In Pointer keyB);
  }

  /** Message callback for <code>mdb_reader_list</code>, matching <code>MDB_msg_func</code>. */
  public interface MsgCallback {

    @Delegate
    int message(@In Pointer msg, @intptr_t long ctx);
  }

  /**
   * Assertion callback for <code>mdb_env_set_assert</code>, matching <code>MDB_assert_func</code>.
   */
  public interface AssertCallback {

    @Delegate
    void assertion(@intptr_t long env, @In Pointer msg);
  }

  /** Relocation callback for <code>mdb_set_relfunc</code>, matching <code>MDB_rel_func</code>. */
  public interface RelCallback {

    @Delegate
    void relocate(
        Pointer item, @intptr_t long oldptr, @intptr_t long newptr, @intptr_t long relctx);
  }

  /**
   * JNR API for every function in <code>lmdb.h</code> (LMDB 0.9.38). Not for external use.
   *
   * <p>Each C type has one Java form:
   *
   * <ul>
   *   <li><code>MDB_env *</code>, <code>MDB_txn *</code>, <code>MDB_cursor *</code> and <code>
   *       void *
   *       </code> context values are opaque, so they are <code>@intptr_t long</code>.
   *   <li><code>MDB_dbi</code>, <code>unsigned int</code> and <code>MDB_cursor_op</code> are <code>
   *       int</code>; <code>size_t</code> is <code>@size_t long</code>.
   *   <li>Out parameters (<code>T **</code> and <code>T *</code>) are <code>@Out Pointer</code>
   *       slots supplied by the caller, at least 8 bytes long. The caller reads the C width from
   *       the slot.
   *   <li><code>MDB_val *</code> arguments are <code>Pointer</code>s marked <code>@In</code>,
   *       <code>
   *       @Out</code> or neither, following the <code>[in]</code>, <code>[out]</code> and <code>
   *       [in,out]</code> tags in <code>lmdb.h</code>.
   *   <li><code>mdb_filehandle_t</code> is an <code>int</code> on POSIX and a <code>HANDLE</code>
   *       on Windows. It is <code>@intptr_t long</code>, which holds a <code>HANDLE</code> and
   *       which the 64-bit calling conventions accept where C takes an <code>int</code>.
   *   <li>No LMDB function reports through errno, so every method is <code>@IgnoreError</code>.
   * </ul>
   *
   * <p>LMDB keeps the callbacks passed to {@code mdb_set_compare}, {@code mdb_set_dupsort}, {@code
   * mdb_set_relfunc} and {@code mdb_env_set_assert} after the call returns. The caller must keep
   * each callback object strongly reachable until the database or environment is closed, as {@link
   * Env} does for comparators: once jnr-ffi's closure is collected, LMDB would call freed code.
   */
  public interface Lmdb {

    @IgnoreError
    int mdb_cmp(@intptr_t long txn, int dbi, @In Pointer a, @In Pointer b);

    @IgnoreError
    void mdb_cursor_close(@intptr_t long cursor);

    @IgnoreError
    int mdb_cursor_count(@intptr_t long cursor, @Out Pointer countSlot);

    @IgnoreError
    int mdb_cursor_dbi(@intptr_t long cursor);

    @IgnoreError
    int mdb_cursor_del(@intptr_t long cursor, int flags);

    @IgnoreError
    int mdb_cursor_get(@intptr_t long cursor, Pointer key, Pointer data, int op);

    @IgnoreError
    int mdb_cursor_open(@intptr_t long txn, int dbi, @Out Pointer cursorSlot);

    @IgnoreError
    int mdb_cursor_put(@intptr_t long cursor, @In Pointer key, Pointer data, int flags);

    @IgnoreError
    int mdb_cursor_renew(@intptr_t long txn, @intptr_t long cursor);

    @IgnoreError
    @intptr_t
    long mdb_cursor_txn(@intptr_t long cursor);

    @IgnoreError
    void mdb_dbi_close(@intptr_t long env, int dbi);

    @IgnoreError
    int mdb_dbi_flags(@intptr_t long txn, int dbi, @Out Pointer flagsSlot);

    @IgnoreError
    int mdb_dbi_open(@intptr_t long txn, @In byte[] name, int flags, @Out Pointer dbiSlot);

    @IgnoreError
    int mdb_dcmp(@intptr_t long txn, int dbi, @In Pointer a, @In Pointer b);

    @IgnoreError
    int mdb_del(@intptr_t long txn, int dbi, @In Pointer key, @In Pointer data);

    @IgnoreError
    int mdb_drop(@intptr_t long txn, int dbi, int del);

    @IgnoreError
    void mdb_env_close(@intptr_t long env);

    @IgnoreError
    int mdb_env_copy(@intptr_t long env, @In byte[] path);

    @IgnoreError
    int mdb_env_copy2(@intptr_t long env, @In byte[] path, int flags);

    @IgnoreError
    int mdb_env_copyfd(@intptr_t long env, @intptr_t long fd);

    @IgnoreError
    int mdb_env_copyfd2(@intptr_t long env, @intptr_t long fd, int flags);

    @IgnoreError
    int mdb_env_create(@Out Pointer envSlot);

    @IgnoreError
    int mdb_env_get_fd(@intptr_t long env, @Out Pointer fdSlot);

    @IgnoreError
    int mdb_env_get_flags(@intptr_t long env, @Out Pointer flagsSlot);

    @IgnoreError
    int mdb_env_get_maxkeysize(@intptr_t long env);

    @IgnoreError
    int mdb_env_get_maxreaders(@intptr_t long env, @Out Pointer readersSlot);

    @IgnoreError
    int mdb_env_get_path(@intptr_t long env, @Out Pointer pathSlot);

    @IgnoreError
    @intptr_t
    long mdb_env_get_userctx(@intptr_t long env);

    @IgnoreError
    int mdb_env_info(@intptr_t long env, @Out MDB_envinfo info);

    @IgnoreError
    int mdb_env_open(@intptr_t long env, @In byte[] path, int flags, @mode_t int mode);

    @IgnoreError
    int mdb_env_set_assert(@intptr_t long env, AssertCallback func);

    @IgnoreError
    int mdb_env_set_flags(@intptr_t long env, int flags, int onoff);

    @IgnoreError
    int mdb_env_set_mapsize(@intptr_t long env, @size_t long size);

    @IgnoreError
    int mdb_env_set_maxdbs(@intptr_t long env, int dbs);

    @IgnoreError
    int mdb_env_set_maxreaders(@intptr_t long env, int readers);

    @IgnoreError
    int mdb_env_set_userctx(@intptr_t long env, @intptr_t long ctx);

    @IgnoreError
    int mdb_env_stat(@intptr_t long env, @Out MDB_stat stat);

    @IgnoreError
    int mdb_env_sync(@intptr_t long env, int force);

    @IgnoreError
    int mdb_get(@intptr_t long txn, int dbi, @In Pointer key, @Out Pointer data);

    @IgnoreError
    int mdb_put(@intptr_t long txn, int dbi, @In Pointer key, Pointer data, int flags);

    @IgnoreError
    int mdb_reader_check(@intptr_t long env, @Out Pointer deadSlot);

    @IgnoreError
    int mdb_reader_list(@intptr_t long env, MsgCallback func, @intptr_t long ctx);

    @IgnoreError
    int mdb_set_compare(@intptr_t long txn, int dbi, ComparatorCallback cmp);

    @IgnoreError
    int mdb_set_dupsort(@intptr_t long txn, int dbi, ComparatorCallback cmp);

    @IgnoreError
    int mdb_set_relctx(@intptr_t long txn, int dbi, @intptr_t long ctx);

    @IgnoreError
    int mdb_set_relfunc(@intptr_t long txn, int dbi, RelCallback rel);

    @IgnoreError
    int mdb_stat(@intptr_t long txn, int dbi, @Out MDB_stat stat);

    @IgnoreError
    @Encoding("UTF-8")
    String mdb_strerror(int err);

    @IgnoreError
    void mdb_txn_abort(@intptr_t long txn);

    @IgnoreError
    int mdb_txn_begin(@intptr_t long env, @intptr_t long parent, int flags, @Out Pointer txnSlot);

    @IgnoreError
    int mdb_txn_commit(@intptr_t long txn);

    @IgnoreError
    int mdb_txn_commit2(@intptr_t long txn, int flags);

    @IgnoreError
    @intptr_t
    long mdb_txn_env(@intptr_t long txn);

    @IgnoreError
    @size_t
    long mdb_txn_id(@intptr_t long txn);

    @IgnoreError
    int mdb_txn_renew(@intptr_t long txn);

    @IgnoreError
    void mdb_txn_reset(@intptr_t long txn);

    @IgnoreError
    @Encoding("UTF-8")
    String mdb_version(@Out Pointer majorSlot, @Out Pointer minorSlot, @Out Pointer patchSlot);
  }
}
