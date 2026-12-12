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
import static java.nio.charset.StandardCharsets.UTF_8;
import static jnr.ffi.Memory.allocateDirect;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.lmdbjava.Library.LIB;
import static org.lmdbjava.Library.MDB_TXN_KEEP;
import static org.lmdbjava.Library.RUNTIME;
import static org.lmdbjava.Library.outSlot;

import java.io.IOException;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import jnr.ffi.LibraryLoader;
import jnr.ffi.Platform;
import jnr.ffi.Pointer;
import jnr.ffi.Struct;
import jnr.ffi.annotations.Delegate;
import jnr.ffi.annotations.IgnoreError;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lmdbjava.Library.AssertCallback;
import org.lmdbjava.Library.ComparatorCallback;
import org.lmdbjava.Library.Lmdb;
import org.lmdbjava.Library.MDB_envinfo;
import org.lmdbjava.Library.MDB_stat;
import org.lmdbjava.Library.MsgCallback;
import org.lmdbjava.Library.RelCallback;

/**
 * Tests every {@link Library.Lmdb} binding by calling it directly, against the C contract in <code>
 * lmdb.h</code> (LMDB 0.9.38).
 */
public final class LibraryBindingTest {

  private static final int MDB_SUCCESS = 0;
  private static final int MDB_KEYEXIST = -30_799;
  private static final int MDB_NOTFOUND = -30_798;
  private static final int MDB_MAP_FULL = -30_792;
  private static final int MDB_BAD_TXN = -30_782;
  private static final int MAP_SIZE = 4 * 1_024 * 1_024;
  private static final int MAX_READERS = 7;
  private static final byte SENTINEL = (byte) 0xA5;
  private static final boolean WINDOWS =
      Platform.getNativePlatform().getOS() == Platform.OS.WINDOWS;

  @TempDir Path dir;

  private long env;
  private Path path;
  // Native memory and callbacks must stay reachable while LMDB may use them
  private final List<Object> keep = new ArrayList<>();

  @BeforeEach
  void openEnv() {
    path = dir.resolve("data.mdb");
    env = openEnv(path, MAP_SIZE, 0);
  }

  @AfterEach
  void closeEnv() {
    if (env != 0) {
      LIB.mdb_env_close(env);
    }
  }

  private static long openEnv(final Path file, final long mapSize, final int flags) {
    final Pointer slot = outSlot();
    assertThat(LIB.mdb_env_create(slot)).isEqualTo(MDB_SUCCESS);
    final long handle = slot.getAddress(0);
    assertThat(handle).isNotZero();
    assertThat(LIB.mdb_env_set_mapsize(handle, mapSize)).isEqualTo(MDB_SUCCESS);
    assertThat(LIB.mdb_env_set_maxdbs(handle, 4)).isEqualTo(MDB_SUCCESS);
    assertThat(LIB.mdb_env_set_maxreaders(handle, MAX_READERS)).isEqualTo(MDB_SUCCESS);
    final int mask = EnvFlags.MDB_NOSUBDIR.getMask() | flags;
    assertThat(LIB.mdb_env_open(handle, file.toString(), mask, 0664)).isEqualTo(MDB_SUCCESS);
    return handle;
  }

  // ---- helpers -------------------------------------------------------------------------------

  /** An <code>MDB_val</code> in native memory pointing at a native copy of the bytes. */
  private Pointer val(final byte[] bytes) {
    final Pointer data = allocateDirect(RUNTIME, Math.max(1, bytes.length));
    data.put(0, bytes, 0, bytes.length);
    final Pointer v = allocateDirect(RUNTIME, 16);
    v.putAddress(0, bytes.length);
    v.putAddress(8, data.address());
    keep.add(data);
    return v;
  }

  private Pointer val(final String s) {
    return val(s.getBytes(UTF_8));
  }

  /** An empty <code>MDB_val</code> for LMDB to fill. */
  private static Pointer emptyVal() {
    return allocateDirect(RUNTIME, 16, true);
  }

  private static String string(final Pointer v) {
    final int size = (int) v.getAddress(0);
    final byte[] bytes = new byte[size];
    Pointer.wrap(RUNTIME, v.getAddress(8)).get(0, bytes, 0, size);
    return new String(bytes, UTF_8);
  }

  private static Pointer sentinelSlot() {
    final Pointer slot = allocateDirect(RUNTIME, 16);
    for (int i = 0; i < 16; i++) {
      slot.putByte(i, SENTINEL);
    }
    return slot;
  }

  /** Asserts LMDB wrote no more than {@code width} bytes of a 16-byte slot. */
  private static void assertWidth(final Pointer slot, final int width) {
    for (int i = width; i < 16; i++) {
      assertThat(slot.getByte(i)).as("byte %d of slot", i).isEqualTo(SENTINEL);
    }
  }

  private long begin(final long parent, final int flags) {
    final Pointer slot = outSlot();
    assertThat(LIB.mdb_txn_begin(env, parent, flags, slot)).isEqualTo(MDB_SUCCESS);
    final long txn = slot.getAddress(0);
    assertThat(txn).isNotZero();
    return txn;
  }

  private int openDbi(final long txn, final String name, final int flags) {
    final Pointer slot = outSlot();
    final byte[] cname = name == null ? null : (name + "\0").getBytes(UTF_8);
    assertThat(LIB.mdb_dbi_open(txn, cname, flags, slot)).isEqualTo(MDB_SUCCESS);
    return slot.getInt(0);
  }

  private long openCursor(final long txn, final int dbi) {
    final Pointer slot = outSlot();
    assertThat(LIB.mdb_cursor_open(txn, dbi, slot)).isEqualTo(MDB_SUCCESS);
    final long cursor = slot.getAddress(0);
    assertThat(cursor).isNotZero();
    return cursor;
  }

  private void put(final long txn, final int dbi, final String key, final String data) {
    assertThat(LIB.mdb_put(txn, dbi, val(key), val(data), 0)).isEqualTo(MDB_SUCCESS);
  }

  private String get(final long txn, final int dbi, final String key) {
    final Pointer data = emptyVal();
    final int rc = LIB.mdb_get(txn, dbi, val(key), data);
    if (rc == MDB_NOTFOUND) {
      return null;
    }
    assertThat(rc).isEqualTo(MDB_SUCCESS);
    return string(data);
  }

  private static int create() {
    return DbiFlags.MDB_CREATE.getMask();
  }

  // ---- shape -----------------------------------------------------------------------------------

  /** Every function in lmdb.h 0.9.38, with its expected Java signature. */
  private static Map<String, String> expectedSignatures() {
    final Map<String, String> m = new TreeMap<>();
    m.put("mdb_cmp", "int(long,int,Pointer,Pointer)");
    m.put("mdb_cursor_close", "void(long)");
    m.put("mdb_cursor_count", "int(long,Pointer)");
    m.put("mdb_cursor_dbi", "int(long)");
    m.put("mdb_cursor_del", "int(long,int)");
    m.put("mdb_cursor_get", "int(long,Pointer,Pointer,int)");
    m.put("mdb_cursor_open", "int(long,int,Pointer)");
    m.put("mdb_cursor_put", "int(long,Pointer,Pointer,int)");
    m.put("mdb_cursor_renew", "int(long,long)");
    m.put("mdb_cursor_txn", "long(long)");
    m.put("mdb_dbi_close", "void(long,int)");
    m.put("mdb_dbi_flags", "int(long,int,Pointer)");
    m.put("mdb_dbi_open", "int(long,byte[],int,Pointer)");
    m.put("mdb_dcmp", "int(long,int,Pointer,Pointer)");
    m.put("mdb_del", "int(long,int,Pointer,Pointer)");
    m.put("mdb_drop", "int(long,int,int)");
    m.put("mdb_env_close", "void(long)");
    m.put("mdb_env_copy", "int(long,String)");
    m.put("mdb_env_copy2", "int(long,String,int)");
    m.put("mdb_env_copyfd", "int(long,long)");
    m.put("mdb_env_copyfd2", "int(long,long,int)");
    m.put("mdb_env_create", "int(Pointer)");
    m.put("mdb_env_get_fd", "int(long,Pointer)");
    m.put("mdb_env_get_flags", "int(long,Pointer)");
    m.put("mdb_env_get_maxkeysize", "int(long)");
    m.put("mdb_env_get_maxreaders", "int(long,Pointer)");
    m.put("mdb_env_get_path", "int(long,Pointer)");
    m.put("mdb_env_get_userctx", "long(long)");
    m.put("mdb_env_info", "int(long,MDB_envinfo)");
    m.put("mdb_env_open", "int(long,String,int,int)");
    m.put("mdb_env_set_assert", "int(long,AssertCallback)");
    m.put("mdb_env_set_flags", "int(long,int,int)");
    m.put("mdb_env_set_mapsize", "int(long,long)");
    m.put("mdb_env_set_maxdbs", "int(long,int)");
    m.put("mdb_env_set_maxreaders", "int(long,int)");
    m.put("mdb_env_set_userctx", "int(long,long)");
    m.put("mdb_env_stat", "int(long,MDB_stat)");
    m.put("mdb_env_sync", "int(long,int)");
    m.put("mdb_get", "int(long,int,Pointer,Pointer)");
    m.put("mdb_put", "int(long,int,Pointer,Pointer,int)");
    m.put("mdb_reader_check", "int(long,Pointer)");
    m.put("mdb_reader_list", "int(long,MsgCallback,long)");
    m.put("mdb_set_compare", "int(long,int,ComparatorCallback)");
    m.put("mdb_set_dupsort", "int(long,int,ComparatorCallback)");
    m.put("mdb_set_relctx", "int(long,int,long)");
    m.put("mdb_set_relfunc", "int(long,int,RelCallback)");
    m.put("mdb_stat", "int(long,int,MDB_stat)");
    m.put("mdb_strerror", "String(int)");
    m.put("mdb_txn_abort", "void(long)");
    m.put("mdb_txn_begin", "int(long,long,int,Pointer)");
    m.put("mdb_txn_commit", "int(long)");
    m.put("mdb_txn_commit2", "int(long,int)");
    m.put("mdb_txn_env", "long(long)");
    m.put("mdb_txn_id", "long(long)");
    m.put("mdb_txn_renew", "int(long)");
    m.put("mdb_txn_reset", "void(long)");
    m.put("mdb_version", "String(Pointer,Pointer,Pointer)");
    return m;
  }

  @Test
  void bindsEveryLmdbFunctionOnceWithTheExpectedSignature() {
    final Map<String, String> actual = new TreeMap<>();
    for (final Method m : Lmdb.class.getDeclaredMethods()) {
      final StringBuilder sig = new StringBuilder(m.getReturnType().getSimpleName()).append('(');
      final Class<?>[] types = m.getParameterTypes();
      for (int i = 0; i < types.length; i++) {
        sig.append(i == 0 ? "" : ",").append(types[i].getSimpleName());
      }
      assertThat(actual.put(m.getName(), sig.append(')').toString()))
          .as("%s declared once", m.getName())
          .isNull();
    }
    final Map<String, String> expected = expectedSignatures();
    assertThat(expected).hasSize(57);
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  void everyBindingIgnoresErrno() {
    for (final Method m : Lmdb.class.getDeclaredMethods()) {
      assertThat(m.isAnnotationPresent(IgnoreError.class)).as(m.getName()).isTrue();
    }
  }

  @Test
  void everyLongIsAPointerOrSizeWidth() {
    for (final Method m : Lmdb.class.getDeclaredMethods()) {
      for (final Parameter p : m.getParameters()) {
        if (p.getType() == long.class) {
          assertThat(
                  p.isAnnotationPresent(jnr.ffi.types.intptr_t.class)
                      || p.isAnnotationPresent(jnr.ffi.types.size_t.class))
              .as("%s %s", m.getName(), p.getName())
              .isTrue();
        }
      }
    }
  }

  @Test
  void everyCallbackTypeHasOneDelegate() {
    for (final Class<?> c :
        Arrays.asList(
            ComparatorCallback.class, MsgCallback.class, AssertCallback.class, RelCallback.class)) {
      assertThat(c.getDeclaredMethods()).hasSize(1);
      assertThat(c.getDeclaredMethods()[0].isAnnotationPresent(Delegate.class))
          .as(c.getSimpleName())
          .isTrue();
    }
  }

  @Test
  void structLayoutsMatchC() {
    final MDB_stat stat = new MDB_stat(RUNTIME);
    assertThat(stat.f0_ms_psize.offset()).isZero();
    assertThat(stat.f1_ms_depth.offset()).isEqualTo(4);
    assertThat(stat.f2_ms_branch_pages.offset()).isEqualTo(8);
    assertThat(stat.f3_ms_leaf_pages.offset()).isEqualTo(16);
    assertThat(stat.f4_ms_overflow_pages.offset()).isEqualTo(24);
    assertThat(stat.f5_ms_entries.offset()).isEqualTo(32);
    assertThat(Struct.size(stat)).isEqualTo(40);
    final MDB_envinfo info = new MDB_envinfo(RUNTIME);
    assertThat(info.f0_me_mapaddr.offset()).isZero();
    assertThat(info.f1_me_mapsize.offset()).isEqualTo(8);
    assertThat(info.f2_me_last_pgno.offset()).isEqualTo(16);
    assertThat(info.f3_me_last_txnid.offset()).isEqualTo(24);
    assertThat(info.f4_me_maxreaders.offset()).isEqualTo(32);
    assertThat(info.f5_me_numreaders.offset()).isEqualTo(36);
    assertThat(Struct.size(info)).isEqualTo(40);
  }

  // ---- out-slot widths -------------------------------------------------------------------------

  @Test
  void outSlotsReceiveExactlyTheCWidth() {
    final Pointer envSlot = sentinelSlot();
    assertThat(LIB.mdb_env_create(envSlot)).isEqualTo(MDB_SUCCESS);
    assertWidth(envSlot, 8);
    LIB.mdb_env_close(envSlot.getAddress(0));

    final Pointer flags = sentinelSlot();
    assertThat(LIB.mdb_env_get_flags(env, flags)).isEqualTo(MDB_SUCCESS);
    assertWidth(flags, 4);

    final Pointer readers = sentinelSlot();
    assertThat(LIB.mdb_env_get_maxreaders(env, readers)).isEqualTo(MDB_SUCCESS);
    assertWidth(readers, 4);
    assertThat(readers.getInt(0)).isEqualTo(MAX_READERS);

    final Pointer pathSlot = sentinelSlot();
    assertThat(LIB.mdb_env_get_path(env, pathSlot)).isEqualTo(MDB_SUCCESS);
    assertWidth(pathSlot, 8);

    final Pointer fd = sentinelSlot();
    assertThat(LIB.mdb_env_get_fd(env, fd)).isEqualTo(MDB_SUCCESS);
    assertWidth(fd, WINDOWS ? 8 : 4);

    final Pointer dead = sentinelSlot();
    assertThat(LIB.mdb_reader_check(env, dead)).isEqualTo(MDB_SUCCESS);
    assertWidth(dead, 4);
    assertThat(dead.getInt(0)).isZero();

    final Pointer txnSlot = sentinelSlot();
    assertThat(LIB.mdb_txn_begin(env, 0, 0, txnSlot)).isEqualTo(MDB_SUCCESS);
    assertWidth(txnSlot, 8);
    final long txn = txnSlot.getAddress(0);
    try {
      final Pointer dbiSlot = sentinelSlot();
      final byte[] name = "dups\0".getBytes(UTF_8);
      final int mask = create() | DbiFlags.MDB_DUPSORT.getMask();
      assertThat(LIB.mdb_dbi_open(txn, name, mask, dbiSlot)).isEqualTo(MDB_SUCCESS);
      assertWidth(dbiSlot, 4);
      final int dbi = dbiSlot.getInt(0);

      final Pointer dbiFlags = sentinelSlot();
      assertThat(LIB.mdb_dbi_flags(txn, dbi, dbiFlags)).isEqualTo(MDB_SUCCESS);
      assertWidth(dbiFlags, 4);

      put(txn, dbi, "k", "1");
      put(txn, dbi, "k", "2");
      put(txn, dbi, "k", "3");
      final Pointer cursorSlot = sentinelSlot();
      assertThat(LIB.mdb_cursor_open(txn, dbi, cursorSlot)).isEqualTo(MDB_SUCCESS);
      assertWidth(cursorSlot, 8);
      final long cursor = cursorSlot.getAddress(0);
      assertThat(LIB.mdb_cursor_get(cursor, val("k"), emptyVal(), GetOp.MDB_SET_KEY.getCode()))
          .isEqualTo(MDB_SUCCESS);
      final Pointer count = sentinelSlot();
      assertThat(LIB.mdb_cursor_count(cursor, count)).isEqualTo(MDB_SUCCESS);
      // size_t: 8 bytes on every platform LMDB is shipped for, Windows included
      assertWidth(count, 8);
      assertThat(count.getAddress(0)).isEqualTo(3);
      LIB.mdb_cursor_close(cursor);
    } finally {
      LIB.mdb_txn_abort(txn);
    }

    final Pointer major = sentinelSlot();
    final Pointer minor = sentinelSlot();
    final Pointer patch = sentinelSlot();
    LIB.mdb_version(major, minor, patch);
    assertWidth(major, 4);
    assertWidth(minor, 4);
    assertWidth(patch, 4);
  }

  // ---- environment -----------------------------------------------------------------------------

  @Test
  void environmentSettingsReadBack() {
    final Pointer readers = outSlot();
    assertThat(LIB.mdb_env_get_maxreaders(env, readers)).isEqualTo(MDB_SUCCESS);
    assertThat(readers.getInt(0)).isEqualTo(MAX_READERS);
    if (TestUtils.LMDB_1) {
      assertThat(LIB.mdb_env_get_maxkeysize(env)).isGreaterThan(511);
    } else {
      assertThat(LIB.mdb_env_get_maxkeysize(env)).isEqualTo(511);
    }

    final MDB_envinfo info = new MDB_envinfo(RUNTIME);
    assertThat(LIB.mdb_env_info(env, info)).isEqualTo(MDB_SUCCESS);
    assertThat(info.f1_me_mapsize.get()).isEqualTo(MAP_SIZE);
    assertThat(info.f4_me_maxreaders.get()).isEqualTo(MAX_READERS);

    final MDB_stat stat = new MDB_stat(RUNTIME);
    assertThat(LIB.mdb_env_stat(env, stat)).isEqualTo(MDB_SUCCESS);
    assertThat(stat.f0_ms_psize.get()).isGreaterThanOrEqualTo(4_096L);

    assertThat(LIB.mdb_env_sync(env, 1)).isEqualTo(MDB_SUCCESS);
  }

  @Test
  void environmentFlagsSetAndGet() {
    final int nosync = EnvFlags.MDB_NOSYNC.getMask();
    final Pointer flags = outSlot();
    assertThat(LIB.mdb_env_get_flags(env, flags)).isEqualTo(MDB_SUCCESS);
    assertThat(flags.getInt(0) & EnvFlags.MDB_NOSUBDIR.getMask()).isNotZero();
    assertThat(flags.getInt(0) & nosync).isZero();

    assertThat(LIB.mdb_env_set_flags(env, nosync, 1)).isEqualTo(MDB_SUCCESS);
    assertThat(LIB.mdb_env_get_flags(env, flags)).isEqualTo(MDB_SUCCESS);
    assertThat(flags.getInt(0) & nosync).isEqualTo(nosync);

    assertThat(LIB.mdb_env_set_flags(env, nosync, 0)).isEqualTo(MDB_SUCCESS);
    assertThat(LIB.mdb_env_get_flags(env, flags)).isEqualTo(MDB_SUCCESS);
    assertThat(flags.getInt(0) & nosync).isZero();
  }

  @Test
  void environmentPathReadsBack() {
    final Pointer slot = outSlot();
    assertThat(LIB.mdb_env_get_path(env, slot)).isEqualTo(MDB_SUCCESS);
    final Pointer cpath = slot.getPointer(0);
    assertThat(cpath.getString(0, 4_096, UTF_8)).isEqualTo(path.toString());
  }

  @Test
  void environmentPathKeepsNonAsciiCharacters() {
    // jnr-ffi encodes a String argument with the default charset
    assumeTrue(Charset.defaultCharset().equals(UTF_8), "default charset is UTF-8");
    final Path other = dir.resolve("données-数据.mdb");
    final long second = openEnv(other, MAP_SIZE, 0);
    try {
      final Pointer slot = outSlot();
      assertThat(LIB.mdb_env_get_path(second, slot)).isEqualTo(MDB_SUCCESS);
      assertThat(slot.getPointer(0).getString(0, 4_096, UTF_8)).isEqualTo(other.toString());
      assertThat(other).exists();
    } finally {
      LIB.mdb_env_close(second);
    }
  }

  @Test
  void environmentFileHandleIsValid() {
    final Pointer slot = outSlot();
    assertThat(LIB.mdb_env_get_fd(env, slot)).isEqualTo(MDB_SUCCESS);
    if (WINDOWS) {
      final long handle = slot.getAddress(0);
      assertThat(handle).isNotZero().isNotEqualTo(-1L);
    } else {
      assertThat(slot.getInt(0)).isGreaterThanOrEqualTo(0);
    }
  }

  @Test
  void environmentUserContextRoundTrips() {
    assertThat(LIB.mdb_env_get_userctx(env)).isZero();
    assertThat(LIB.mdb_env_set_userctx(env, 0x1234_5678_9abcL)).isEqualTo(MDB_SUCCESS);
    assertThat(LIB.mdb_env_get_userctx(env)).isEqualTo(0x1234_5678_9abcL);
  }

  @Test
  void environmentAcceptsAnAssertCallback() {
    final AssertCallback callback = (e, msg) -> {};
    keep.add(callback);
    assertThat(LIB.mdb_env_set_assert(env, callback)).isEqualTo(MDB_SUCCESS);
  }

  @Test
  void environmentCopiesByPath() throws IOException {
    writeOne("copied");
    final Path plain = dir.resolve("plain.mdb");
    final Path compact = dir.resolve("compact.mdb");
    assertThat(LIB.mdb_env_copy(env, plain.toString())).isEqualTo(MDB_SUCCESS);
    assertThat(LIB.mdb_env_copy2(env, compact.toString(), CopyFlags.MDB_CP_COMPACT.getMask()))
        .isEqualTo(MDB_SUCCESS);
    assertThat(readOne(plain)).isEqualTo("copied");
    assertThat(readOne(compact)).isEqualTo("copied");
  }

  @Test
  void environmentCopiesToAFileHandle() throws IOException {
    writeOne("copied");
    final Path plain = dir.resolve("plain-fd.mdb");
    final Path compact = dir.resolve("compact-fd.mdb");
    copyToHandle(plain, -1);
    copyToHandle(compact, CopyFlags.MDB_CP_COMPACT.getMask());
    assertThat(readOne(plain)).isEqualTo("copied");
    assertThat(readOne(compact)).isEqualTo("copied");
  }

  private void writeOne(final String value) {
    final long txn = begin(0, 0);
    final int dbi = openDbi(txn, null, 0);
    put(txn, dbi, "key", value);
    assertThat(LIB.mdb_txn_commit(txn)).isEqualTo(MDB_SUCCESS);
  }

  private String readOne(final Path file) {
    final long copy = openEnv(file, MAP_SIZE, EnvFlags.MDB_RDONLY_ENV.getMask());
    try {
      final Pointer slot = outSlot();
      assertThat(LIB.mdb_txn_begin(copy, 0, TxnFlags.MDB_RDONLY_TXN.getMask(), slot))
          .isEqualTo(MDB_SUCCESS);
      final long txn = slot.getAddress(0);
      try {
        final Pointer dbiSlot = outSlot();
        assertThat(LIB.mdb_dbi_open(txn, null, 0, dbiSlot)).isEqualTo(MDB_SUCCESS);
        return get(txn, dbiSlot.getInt(0), "key");
      } finally {
        LIB.mdb_txn_abort(txn);
      }
    } finally {
      LIB.mdb_env_close(copy);
    }
  }

  /** Opens a file with the C library or Win32, so that LMDB gets a real file handle. */
  private void copyToHandle(final Path file, final int copyFlags) throws IOException {
    if (WINDOWS) {
      final Kernel32 k32 = LibraryLoader.create(Kernel32.class).load("kernel32");
      final long handle =
          k32.CreateFileW(
              (file.toString() + "\0").getBytes(java.nio.charset.StandardCharsets.UTF_16LE),
              0x4000_0000,
              0,
              null,
              2,
              0x80,
              null);
      assertThat(handle).isNotZero().isNotEqualTo(-1L);
      try {
        assertThat(copy(handle, copyFlags)).isEqualTo(MDB_SUCCESS);
      } finally {
        k32.CloseHandle(handle);
      }
    } else {
      final LibC libc =
          LibraryLoader.create(LibC.class)
              .load(Platform.getNativePlatform().getStandardCLibraryName());
      final boolean mac = Platform.getNativePlatform().getOS() == Platform.OS.DARWIN;
      // open() is variadic, so create or empty the file here and pass only the two fixed
      // arguments
      Files.write(file, new byte[0]);
      // O_WRONLY | O_TRUNC
      final int oflags = mac ? 0x1 | 0x400 : 0x1 | 0x200;
      final int fd = libc.open(file.toString(), oflags);
      assertThat(fd).isGreaterThanOrEqualTo(0);
      try {
        assertThat(copy(fd, copyFlags)).isEqualTo(MDB_SUCCESS);
      } finally {
        libc.close(fd);
      }
    }
    assertThat(Files.size(file)).isPositive();
  }

  private int copy(final long handle, final int copyFlags) {
    return copyFlags < 0
        ? LIB.mdb_env_copyfd(env, handle)
        : LIB.mdb_env_copyfd2(env, handle, copyFlags);
  }

  /** The C library calls the copy test needs. */
  public interface LibC {
    int open(String path, int flags);

    int close(int fd);
  }

  /** The Win32 calls the copy test needs. */
  public interface Kernel32 {
    @jnr.ffi.types.intptr_t
    long CreateFileW(
        byte[] name,
        int access,
        int share,
        Pointer security,
        int disposition,
        int attributes,
        Pointer template);

    int CloseHandle(@jnr.ffi.types.intptr_t long handle);
  }

  @Test
  void readerListReportsEachReader() {
    final List<String> lines = new ArrayList<>();
    final long[] contexts = new long[1];
    final MsgCallback callback =
        (msg, ctx) -> {
          lines.add(msg.getString(0, 4_096, UTF_8));
          contexts[0] = ctx;
          return 0;
        };
    keep.add(callback);
    assertThat(LIB.mdb_reader_list(env, callback, 42)).isEqualTo(MDB_SUCCESS);
    assertThat(lines).containsExactly("(no active readers)\n");
    assertThat(contexts[0]).isEqualTo(42);

    final long txn = begin(0, TxnFlags.MDB_RDONLY_TXN.getMask());
    try {
      lines.clear();
      assertThat(LIB.mdb_reader_list(env, callback, 7)).isEqualTo(MDB_SUCCESS);
      assertThat(lines).hasSize(2);
      assertThat(lines.get(0)).contains("pid").contains("txnid");
      assertThat(contexts[0]).isEqualTo(7);
    } finally {
      LIB.mdb_txn_abort(txn);
    }
  }

  // ---- transactions ----------------------------------------------------------------------------

  @Test
  void transactionsBeginNestAndCommit() {
    final long parent = begin(0, 0);
    assertThat(LIB.mdb_txn_env(parent)).isEqualTo(env);
    assertThat(LIB.mdb_txn_id(parent)).isPositive();
    final int dbi = openDbi(parent, null, 0);
    final long child = begin(parent, 0);
    assertThat(LIB.mdb_txn_env(child)).isEqualTo(env);
    put(child, dbi, "nested", "yes");
    assertThat(LIB.mdb_txn_commit(child)).isEqualTo(MDB_SUCCESS);
    assertThat(get(parent, dbi, "nested")).isEqualTo("yes");
    assertThat(LIB.mdb_txn_commit(parent)).isEqualTo(MDB_SUCCESS);

    final long read = begin(0, TxnFlags.MDB_RDONLY_TXN.getMask());
    try {
      assertThat(get(read, dbi, "nested")).isEqualTo("yes");
    } finally {
      LIB.mdb_txn_abort(read);
    }
  }

  @Test
  void readTransactionsResetAndRenew() {
    writeOne("first");
    final long read = begin(0, TxnFlags.MDB_RDONLY_TXN.getMask());
    try {
      final int dbi = openDbi(read, null, 0);
      final long before = LIB.mdb_txn_id(read);
      LIB.mdb_txn_reset(read);
      writeOne("second");
      assertThat(LIB.mdb_txn_renew(read)).isEqualTo(MDB_SUCCESS);
      assertThat(LIB.mdb_txn_id(read)).isGreaterThan(before);
      assertThat(get(read, dbi, "key")).isEqualTo("second");
    } finally {
      LIB.mdb_txn_abort(read);
    }
  }

  @Test
  void commit2CommitsLikeCommit() {
    final long txn = begin(0, 0);
    final int dbi = openDbi(txn, null, 0);
    put(txn, dbi, "key", "kept");
    assertThat(LIB.mdb_txn_commit2(txn, MDB_TXN_KEEP)).isEqualTo(MDB_SUCCESS);
    final long read = begin(0, TxnFlags.MDB_RDONLY_TXN.getMask());
    try {
      assertThat(get(read, dbi, "key")).isEqualTo("kept");
    } finally {
      LIB.mdb_txn_abort(read);
    }
  }

  @Test
  void commit2KeepsTheHandleWhenTheCommitFails() {
    LIB.mdb_env_close(env);
    env = openEnv(dir.resolve("small.mdb"), 256 * 1_024, 0);
    final long txn = filledUntilMapFull();
    // The failed put marked the transaction as failed, so the commit fails, and MDB_TXN_KEEP leaves
    // the handle to be freed by the caller
    assertThat(LIB.mdb_txn_commit2(txn, MDB_TXN_KEEP)).isEqualTo(MDB_BAD_TXN);
    assertThat(LIB.mdb_txn_env(txn)).isEqualTo(env);
    LIB.mdb_txn_abort(txn);

    final long again = filledUntilMapFull();
    // Without MDB_TXN_KEEP the failed commit frees the handle itself
    assertThat(LIB.mdb_txn_commit2(again, 0)).isEqualTo(MDB_BAD_TXN);
  }

  private long filledUntilMapFull() {
    final long txn = begin(0, 0);
    final int dbi = openDbi(txn, null, 0);
    final byte[] big = new byte[16 * 1_024];
    int rc = MDB_SUCCESS;
    for (int i = 0; rc == MDB_SUCCESS; i++) {
      rc = LIB.mdb_put(txn, dbi, val("k" + i), val(big), 0);
    }
    assertThat(rc).isEqualTo(MDB_MAP_FULL);
    return txn;
  }

  // ---- databases -------------------------------------------------------------------------------

  @Test
  void databaseHandlesAreSmallIntegers() {
    final long txn = begin(0, 0);
    final int b;
    try {
      final int main = openDbi(txn, null, 0);
      final int a = openDbi(txn, "a", create());
      b = openDbi(txn, "b", create() | DbiFlags.MDB_DUPSORT.getMask());
      assertThat(main).isEqualTo(1);
      assertThat(a).isEqualTo(2);
      assertThat(b).isEqualTo(3);
      final Pointer flags = outSlot();
      assertThat(LIB.mdb_dbi_flags(txn, b, flags)).isEqualTo(MDB_SUCCESS);
      assertThat(flags.getInt(0) & DbiFlags.MDB_DUPSORT.getMask()).isNotZero();
      assertThat(LIB.mdb_dbi_flags(txn, a, flags)).isEqualTo(MDB_SUCCESS);
      assertThat(flags.getInt(0) & DbiFlags.MDB_DUPSORT.getMask()).isZero();
    } catch (final RuntimeException | Error e) {
      LIB.mdb_txn_abort(txn);
      throw e;
    }
    // mdb_txn_commit frees the handle whether or not it succeeds, so it is outside the try
    try {
      assertThat(LIB.mdb_txn_commit(txn)).isEqualTo(MDB_SUCCESS);
    } finally {
      LIB.mdb_dbi_close(env, b);
    }
  }

  @Test
  void putGetDelDropAndStat() {
    final long txn = begin(0, 0);
    try {
      final int dbi = openDbi(txn, "kv", create());
      put(txn, dbi, "a", "1");
      put(txn, dbi, "b", "2");
      assertThat(LIB.mdb_put(txn, dbi, val("a"), val("x"), PutFlags.MDB_NOOVERWRITE.getMask()))
          .isEqualTo(MDB_KEYEXIST);
      assertThat(get(txn, dbi, "a")).isEqualTo("1");
      assertThat(get(txn, dbi, "missing")).isNull();

      final MDB_stat stat = new MDB_stat(RUNTIME);
      assertThat(LIB.mdb_stat(txn, dbi, stat)).isEqualTo(MDB_SUCCESS);
      assertThat(stat.f5_ms_entries.get()).isEqualTo(2);

      assertThat(LIB.mdb_del(txn, dbi, val("a"), null)).isEqualTo(MDB_SUCCESS);
      assertThat(get(txn, dbi, "a")).isNull();
      assertThat(LIB.mdb_del(txn, dbi, val("a"), null)).isEqualTo(MDB_NOTFOUND);

      assertThat(LIB.mdb_drop(txn, dbi, 0)).isEqualTo(MDB_SUCCESS);
      assertThat(LIB.mdb_stat(txn, dbi, stat)).isEqualTo(MDB_SUCCESS);
      assertThat(stat.f5_ms_entries.get()).isZero();
      assertThat(LIB.mdb_drop(txn, dbi, 1)).isEqualTo(MDB_SUCCESS);
    } finally {
      LIB.mdb_txn_abort(txn);
    }
  }

  @Test
  void putReserveReturnsSpaceToWriteInto() {
    final long txn = begin(0, 0);
    final int dbi = openDbi(txn, null, 0);
    final Pointer data = allocateDirect(RUNTIME, 16, true);
    data.putAddress(0, 5);
    assertThat(LIB.mdb_put(txn, dbi, val("r"), data, PutFlags.MDB_RESERVE.getMask()))
        .isEqualTo(MDB_SUCCESS);
    final long reserved = data.getAddress(8);
    assertThat(reserved).isNotZero();
    Pointer.wrap(RUNTIME, reserved).put(0, "hello".getBytes(UTF_8), 0, 5);
    assertThat(LIB.mdb_txn_commit(txn)).isEqualTo(MDB_SUCCESS);
    final long read = begin(0, TxnFlags.MDB_RDONLY_TXN.getMask());
    try {
      assertThat(get(read, dbi, "r")).isEqualTo("hello");
    } finally {
      LIB.mdb_txn_abort(read);
    }
  }

  @Test
  void deleteOneDuplicate() {
    final long txn = begin(0, 0);
    try {
      final int dbi = openDbi(txn, "dups", create() | DbiFlags.MDB_DUPSORT.getMask());
      put(txn, dbi, "k", "1");
      put(txn, dbi, "k", "2");
      assertThat(LIB.mdb_del(txn, dbi, val("k"), val("1"))).isEqualTo(MDB_SUCCESS);
      assertThat(get(txn, dbi, "k")).isEqualTo("2");
    } finally {
      LIB.mdb_txn_abort(txn);
    }
  }

  // ---- cursors ---------------------------------------------------------------------------------

  @Test
  void cursorsKnowTheirTransactionAndDatabase() {
    final long txn = begin(0, 0);
    try {
      final int dbi = openDbi(txn, "c", create());
      final long cursor = openCursor(txn, dbi);
      assertThat(LIB.mdb_cursor_txn(cursor)).isEqualTo(txn);
      assertThat(LIB.mdb_cursor_dbi(cursor)).isEqualTo(dbi);
      LIB.mdb_cursor_close(cursor);
    } finally {
      LIB.mdb_txn_abort(txn);
    }
  }

  @Test
  void cursorsPutGetCountAndDelete() {
    final long txn = begin(0, 0);
    try {
      final int dbi = openDbi(txn, "dups", create() | DbiFlags.MDB_DUPSORT.getMask());
      final long cursor = openCursor(txn, dbi);
      for (final String v : new String[] {"1", "2", "3"}) {
        assertThat(LIB.mdb_cursor_put(cursor, val("k"), val(v), 0)).isEqualTo(MDB_SUCCESS);
      }
      assertThat(LIB.mdb_cursor_put(cursor, val("z"), val("9"), 0)).isEqualTo(MDB_SUCCESS);

      final Pointer key = emptyVal();
      final Pointer data = emptyVal();
      assertThat(LIB.mdb_cursor_get(cursor, key, data, SeekOp.MDB_FIRST.getCode()))
          .isEqualTo(MDB_SUCCESS);
      assertThat(string(key)).isEqualTo("k");
      assertThat(string(data)).isEqualTo("1");
      final Pointer count = outSlot();
      assertThat(LIB.mdb_cursor_count(cursor, count)).isEqualTo(MDB_SUCCESS);
      assertThat(count.getAddress(0)).isEqualTo(3);

      // MDB_GET_BOTH reads the data as well as the key
      final Pointer both = val("2");
      assertThat(LIB.mdb_cursor_get(cursor, val("k"), both, SeekOp.MDB_GET_BOTH.getCode()))
          .isEqualTo(MDB_SUCCESS);
      assertThat(string(both)).isEqualTo("2");
      assertThat(LIB.mdb_cursor_del(cursor, 0)).isEqualTo(MDB_SUCCESS);
      assertThat(LIB.mdb_cursor_count(cursor, count)).isEqualTo(MDB_SUCCESS);
      assertThat(count.getAddress(0)).isEqualTo(2);

      assertThat(LIB.mdb_cursor_get(cursor, key, data, SeekOp.MDB_LAST.getCode()))
          .isEqualTo(MDB_SUCCESS);
      assertThat(string(key)).isEqualTo("z");
      assertThat(LIB.mdb_cursor_get(cursor, key, data, SeekOp.MDB_NEXT.getCode()))
          .isEqualTo(MDB_NOTFOUND);
      LIB.mdb_cursor_close(cursor);
    } finally {
      LIB.mdb_txn_abort(txn);
    }
  }

  @Test
  void readCursorsRenew() {
    writeOne("v");
    final long first = begin(0, TxnFlags.MDB_RDONLY_TXN.getMask());
    final int dbi = openDbi(first, null, 0);
    final long cursor = openCursor(first, dbi);
    LIB.mdb_txn_abort(first);
    final long second = begin(0, TxnFlags.MDB_RDONLY_TXN.getMask());
    try {
      assertThat(LIB.mdb_cursor_renew(second, cursor)).isEqualTo(MDB_SUCCESS);
      assertThat(LIB.mdb_cursor_txn(cursor)).isEqualTo(second);
      final Pointer key = emptyVal();
      assertThat(LIB.mdb_cursor_get(cursor, key, emptyVal(), SeekOp.MDB_FIRST.getCode()))
          .isEqualTo(MDB_SUCCESS);
      assertThat(string(key)).isEqualTo("key");
    } finally {
      LIB.mdb_cursor_close(cursor);
      LIB.mdb_txn_abort(second);
    }
  }

  // ---- comparators and other callbacks ---------------------------------------------------------

  /** Orders values by their bytes in reverse. */
  private static final ComparatorCallback REVERSE =
      (a, b) -> {
        final String x = string(a);
        final String y = string(b);
        return y.compareTo(x);
      };

  @Test
  void comparatorsOrderKeysAndDuplicates() {
    final long txn = begin(0, 0);
    try {
      final int dbi = openDbi(txn, "rev", create() | DbiFlags.MDB_DUPSORT.getMask());
      assertThat(LIB.mdb_set_compare(txn, dbi, REVERSE)).isEqualTo(MDB_SUCCESS);
      assertThat(LIB.mdb_set_dupsort(txn, dbi, REVERSE)).isEqualTo(MDB_SUCCESS);
      put(txn, dbi, "a", "1");
      put(txn, dbi, "b", "1");
      put(txn, dbi, "b", "2");

      final long cursor = openCursor(txn, dbi);
      final Pointer key = emptyVal();
      final Pointer data = emptyVal();
      assertThat(LIB.mdb_cursor_get(cursor, key, data, SeekOp.MDB_FIRST.getCode()))
          .isEqualTo(MDB_SUCCESS);
      assertThat(string(key) + string(data)).isEqualTo("b2");
      assertThat(LIB.mdb_cursor_get(cursor, key, data, SeekOp.MDB_NEXT.getCode()))
          .isEqualTo(MDB_SUCCESS);
      assertThat(string(key) + string(data)).isEqualTo("b1");
      assertThat(LIB.mdb_cursor_get(cursor, key, data, SeekOp.MDB_NEXT.getCode()))
          .isEqualTo(MDB_SUCCESS);
      assertThat(string(key) + string(data)).isEqualTo("a1");
      LIB.mdb_cursor_close(cursor);

      assertThat(LIB.mdb_cmp(txn, dbi, val("a"), val("b"))).isPositive();
      assertThat(LIB.mdb_dcmp(txn, dbi, val("1"), val("2"))).isPositive();
      assertThat(LIB.mdb_cmp(txn, dbi, val("a"), val("a"))).isZero();
    } finally {
      LIB.mdb_txn_abort(txn);
    }
  }

  @Test
  void relocationFunctionAndContextAreAccepted() {
    final RelCallback rel = (item, oldptr, newptr, relctx) -> {};
    keep.add(rel);
    final long txn = begin(0, 0);
    try {
      final int dbi = openDbi(txn, null, 0);
      assertThat(LIB.mdb_set_relfunc(txn, dbi, rel)).isEqualTo(MDB_SUCCESS);
      assertThat(LIB.mdb_set_relctx(txn, dbi, 99)).isEqualTo(MDB_SUCCESS);
    } finally {
      LIB.mdb_txn_abort(txn);
    }
  }

  // ---- strings and version ---------------------------------------------------------------------

  @Test
  void errorStrings() {
    assertThat(LIB.mdb_strerror(MDB_NOTFOUND)).contains("MDB_NOTFOUND");
    assertThat(LIB.mdb_strerror(MDB_MAP_FULL)).contains("MDB_MAP_FULL");
  }

  @Test
  void systemErrorStrings() {
    // On Windows LMDB formats system messages into its own stack frame, which is gone once the
    // call returns, so only its own codes can be read through a foreign call
    assumeFalse(getProperty("os.name").startsWith("Windows"), "not Windows");
    assertThat(LIB.mdb_strerror(2)).isNotEmpty();
  }

  @Test
  void versionMatchesMeta() {
    final Pointer major = outSlot();
    final Pointer minor = outSlot();
    final Pointer patch = outSlot();
    final String version = LIB.mdb_version(major, minor, patch);
    final Meta.Version meta = Meta.version();
    assertThat(major.getInt(0)).isEqualTo(meta.major);
    assertThat(minor.getInt(0)).isEqualTo(meta.minor);
    assertThat(patch.getInt(0)).isEqualTo(meta.patch);
    assertThat(version)
        .startsWith("LMDB " + meta.major + "." + meta.minor + "." + meta.patch + ":");
  }
}
