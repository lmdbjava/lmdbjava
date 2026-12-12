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

import static java.lang.foreign.MemoryLayout.PathElement.groupElement;
import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.invoke.MethodType.methodType;
import static java.nio.charset.StandardCharsets.UTF_16LE;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Locale.ENGLISH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava2.internal.Library.MDB_ASSERT_FUNC;
import static org.lmdbjava2.internal.Library.MDB_CMP_FUNC;
import static org.lmdbjava2.internal.Library.MDB_ENVINFO;
import static org.lmdbjava2.internal.Library.MDB_MSG_FUNC;
import static org.lmdbjava2.internal.Library.MDB_REL_FUNC;
import static org.lmdbjava2.internal.Library.MDB_STAT;
import static org.lmdbjava2.internal.Library.MDB_TXN_KEEP;
import static org.lmdbjava2.internal.Library.MDB_VAL;
import static org.lmdbjava2.internal.Library.MV_DATA;
import static org.lmdbjava2.internal.Library.MV_SIZE;
import static org.lmdbjava2.internal.Library.mdb_cmp;
import static org.lmdbjava2.internal.Library.mdb_cmp_critical;
import static org.lmdbjava2.internal.Library.mdb_cursor_close;
import static org.lmdbjava2.internal.Library.mdb_cursor_count;
import static org.lmdbjava2.internal.Library.mdb_cursor_dbi;
import static org.lmdbjava2.internal.Library.mdb_cursor_del;
import static org.lmdbjava2.internal.Library.mdb_cursor_get;
import static org.lmdbjava2.internal.Library.mdb_cursor_get_critical;
import static org.lmdbjava2.internal.Library.mdb_cursor_open;
import static org.lmdbjava2.internal.Library.mdb_cursor_put;
import static org.lmdbjava2.internal.Library.mdb_cursor_renew;
import static org.lmdbjava2.internal.Library.mdb_cursor_txn;
import static org.lmdbjava2.internal.Library.mdb_dbi_close;
import static org.lmdbjava2.internal.Library.mdb_dbi_flags;
import static org.lmdbjava2.internal.Library.mdb_dbi_open;
import static org.lmdbjava2.internal.Library.mdb_dcmp;
import static org.lmdbjava2.internal.Library.mdb_dcmp_critical;
import static org.lmdbjava2.internal.Library.mdb_del;
import static org.lmdbjava2.internal.Library.mdb_drop;
import static org.lmdbjava2.internal.Library.mdb_env_close;
import static org.lmdbjava2.internal.Library.mdb_env_copy;
import static org.lmdbjava2.internal.Library.mdb_env_copy2;
import static org.lmdbjava2.internal.Library.mdb_env_copyfd;
import static org.lmdbjava2.internal.Library.mdb_env_copyfd2;
import static org.lmdbjava2.internal.Library.mdb_env_create;
import static org.lmdbjava2.internal.Library.mdb_env_get_fd;
import static org.lmdbjava2.internal.Library.mdb_env_get_flags;
import static org.lmdbjava2.internal.Library.mdb_env_get_maxkeysize;
import static org.lmdbjava2.internal.Library.mdb_env_get_maxreaders;
import static org.lmdbjava2.internal.Library.mdb_env_get_path;
import static org.lmdbjava2.internal.Library.mdb_env_get_userctx;
import static org.lmdbjava2.internal.Library.mdb_env_info;
import static org.lmdbjava2.internal.Library.mdb_env_open;
import static org.lmdbjava2.internal.Library.mdb_env_set_assert;
import static org.lmdbjava2.internal.Library.mdb_env_set_flags;
import static org.lmdbjava2.internal.Library.mdb_env_set_mapsize;
import static org.lmdbjava2.internal.Library.mdb_env_set_maxdbs;
import static org.lmdbjava2.internal.Library.mdb_env_set_maxreaders;
import static org.lmdbjava2.internal.Library.mdb_env_set_userctx;
import static org.lmdbjava2.internal.Library.mdb_env_stat;
import static org.lmdbjava2.internal.Library.mdb_env_sync;
import static org.lmdbjava2.internal.Library.mdb_get;
import static org.lmdbjava2.internal.Library.mdb_get_critical;
import static org.lmdbjava2.internal.Library.mdb_put;
import static org.lmdbjava2.internal.Library.mdb_reader_check;
import static org.lmdbjava2.internal.Library.mdb_reader_list;
import static org.lmdbjava2.internal.Library.mdb_set_compare;
import static org.lmdbjava2.internal.Library.mdb_set_dupsort;
import static org.lmdbjava2.internal.Library.mdb_set_relctx;
import static org.lmdbjava2.internal.Library.mdb_set_relfunc;
import static org.lmdbjava2.internal.Library.mdb_stat;
import static org.lmdbjava2.internal.Library.mdb_strerror;
import static org.lmdbjava2.internal.Library.mdb_txn_abort;
import static org.lmdbjava2.internal.Library.mdb_txn_begin;
import static org.lmdbjava2.internal.Library.mdb_txn_commit;
import static org.lmdbjava2.internal.Library.mdb_txn_commit2;
import static org.lmdbjava2.internal.Library.mdb_txn_env;
import static org.lmdbjava2.internal.Library.mdb_txn_id;
import static org.lmdbjava2.internal.Library.mdb_txn_renew;
import static org.lmdbjava2.internal.Library.mdb_txn_reset;
import static org.lmdbjava2.internal.Library.mdb_version;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lmdbjava2.Meta;
import org.lmdbjava2.TestUtils;

/**
 * Tests every {@link Library} binding by calling it directly, against the C contract in <code>
 * lmdb.h</code> (LMDB 0.9.38). It ports <code>org.lmdbjava.LibraryBindingTest</code> test by test.
 */
public final class LibraryBindingTest {

  private static final int MDB_SUCCESS = 0;
  private static final int MDB_KEYEXIST = -30_799;
  private static final int MDB_NOTFOUND = -30_798;
  private static final int MDB_MAP_FULL = -30_792;
  private static final int MDB_BAD_TXN = -30_782;

  // Flags and cursor operations from lmdb.h
  private static final int MDB_NOSUBDIR = 0x4000;
  private static final int MDB_NOSYNC = 0x1_0000;
  private static final int MDB_RDONLY = 0x2_0000;
  private static final int MDB_CREATE = 0x4_0000;
  private static final int MDB_DUPSORT = 0x04;
  private static final int MDB_NOOVERWRITE = 0x10;
  private static final int MDB_RESERVE = 0x1_0000;
  private static final int MDB_CP_COMPACT = 0x01;
  private static final int MDB_FIRST = 0;
  private static final int MDB_GET_BOTH = 2;
  private static final int MDB_LAST = 6;
  private static final int MDB_NEXT = 8;
  private static final int MDB_SET_KEY = 16;

  private static final int MAP_SIZE = 4 * 1_024 * 1_024;
  private static final int MAX_READERS = 7;
  private static final byte SENTINEL = (byte) 0xA5;
  private static final String OS = System.getProperty("os.name").toLowerCase(ENGLISH);
  private static final boolean WINDOWS = OS.startsWith("win");
  private static final boolean MACOS = OS.startsWith("mac");

  @TempDir Path dir;

  private Arena arena;
  private long env;
  private Path path;

  @BeforeEach
  void openEnv() {
    arena = Arena.ofConfined();
    path = dir.resolve("data.mdb");
    env = openEnv(path, MAP_SIZE, 0);
  }

  @AfterEach
  void closeEnv() {
    if (env != 0) {
      mdb_env_close(env);
    }
    arena.close();
  }

  private long openEnv(final Path file, final long mapSize, final int flags) {
    final MemorySegment slot = slot();
    assertThat(mdb_env_create(slot)).isEqualTo(MDB_SUCCESS);
    final long handle = slot.get(JAVA_LONG, 0);
    assertThat(handle).isNotZero();
    assertThat(mdb_env_set_mapsize(handle, mapSize)).isEqualTo(MDB_SUCCESS);
    assertThat(mdb_env_set_maxdbs(handle, 4)).isEqualTo(MDB_SUCCESS);
    assertThat(mdb_env_set_maxreaders(handle, MAX_READERS)).isEqualTo(MDB_SUCCESS);
    final int mask = MDB_NOSUBDIR | flags;
    assertThat(mdb_env_open(handle, cstr(file.toString()), mask, 0664)).isEqualTo(MDB_SUCCESS);
    return handle;
  }

  // ---- helpers -------------------------------------------------------------------------------

  private MemorySegment slot() {
    return arena.allocate(JAVA_LONG);
  }

  private MemorySegment cstr(final String s) {
    return arena.allocateFrom(s);
  }

  /** An <code>MDB_val</code> in native memory pointing at a native copy of the bytes. */
  private MemorySegment val(final byte[] bytes) {
    final MemorySegment data = arena.allocate(Math.max(1, bytes.length));
    MemorySegment.copy(bytes, 0, data, JAVA_BYTE, 0, bytes.length);
    final MemorySegment v = arena.allocate(MDB_VAL);
    v.set(JAVA_LONG, MV_SIZE, bytes.length);
    v.set(ADDRESS, MV_DATA, data);
    return v;
  }

  private MemorySegment val(final String s) {
    return val(s.getBytes(UTF_8));
  }

  /** An empty <code>MDB_val</code> for LMDB to fill. */
  private MemorySegment emptyVal() {
    return arena.allocate(MDB_VAL);
  }

  /** Reads the bytes an <code>MDB_val</code> points to as UTF-8. */
  private static String string(final MemorySegment v) {
    return new String(Library.data(v).toArray(JAVA_BYTE), UTF_8);
  }

  private MemorySegment sentinelSlot() {
    return arena.allocate(16).fill(SENTINEL);
  }

  /** Asserts LMDB wrote no more than {@code width} bytes of a 16-byte slot. */
  private static void assertWidth(final MemorySegment slot, final int width) {
    for (int i = width; i < 16; i++) {
      assertThat(slot.get(JAVA_BYTE, i)).as("byte %d of slot", i).isEqualTo(SENTINEL);
    }
  }

  private long begin(final long parent, final int flags) {
    final MemorySegment slot = slot();
    assertThat(mdb_txn_begin(env, parent, flags, slot)).isEqualTo(MDB_SUCCESS);
    final long txn = slot.get(JAVA_LONG, 0);
    assertThat(txn).isNotZero();
    return txn;
  }

  private int openDbi(final long txn, final String name, final int flags) {
    final MemorySegment slot = slot();
    final MemorySegment cname = name == null ? MemorySegment.NULL : cstr(name);
    assertThat(mdb_dbi_open(txn, cname, flags, slot)).isEqualTo(MDB_SUCCESS);
    return slot.get(JAVA_INT, 0);
  }

  private long openCursor(final long txn, final int dbi) {
    final MemorySegment slot = slot();
    assertThat(mdb_cursor_open(txn, dbi, slot)).isEqualTo(MDB_SUCCESS);
    final long cursor = slot.get(JAVA_LONG, 0);
    assertThat(cursor).isNotZero();
    return cursor;
  }

  private void put(final long txn, final int dbi, final String key, final String data) {
    assertThat(mdb_put(txn, dbi, val(key), val(data), 0)).isEqualTo(MDB_SUCCESS);
  }

  private String get(final long txn, final int dbi, final String key) {
    final MemorySegment data = emptyVal();
    final int rc = mdb_get(txn, dbi, val(key), data);
    if (rc == MDB_NOTFOUND) {
      return null;
    }
    assertThat(rc).isEqualTo(MDB_SUCCESS);
    return string(data);
  }

  private MemorySegment upcall(final String method, final FunctionDescriptor function) {
    try {
      final MethodHandle target =
          MethodHandles.lookup()
              .findVirtual(LibraryBindingTest.class, method, function.toMethodType())
              .bindTo(this);
      return Library.upcall(target, function, arena);
    } catch (final ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  // ---- shape -----------------------------------------------------------------------------------

  /** Every function in lmdb.h 0.9.38, with its expected Java signature. */
  private static Map<String, String> expectedSignatures() {
    final Map<String, String> m = new TreeMap<>();
    m.put("mdb_cmp", "int(long,int,MemorySegment,MemorySegment)");
    m.put("mdb_cursor_close", "void(long)");
    m.put("mdb_cursor_count", "int(long,MemorySegment)");
    m.put("mdb_cursor_dbi", "int(long)");
    m.put("mdb_cursor_del", "int(long,int)");
    m.put("mdb_cursor_get", "int(long,MemorySegment,MemorySegment,int)");
    m.put("mdb_cursor_open", "int(long,int,MemorySegment)");
    m.put("mdb_cursor_put", "int(long,MemorySegment,MemorySegment,int)");
    m.put("mdb_cursor_renew", "int(long,long)");
    m.put("mdb_cursor_txn", "long(long)");
    m.put("mdb_dbi_close", "void(long,int)");
    m.put("mdb_dbi_flags", "int(long,int,MemorySegment)");
    m.put("mdb_dbi_open", "int(long,MemorySegment,int,MemorySegment)");
    m.put("mdb_dcmp", "int(long,int,MemorySegment,MemorySegment)");
    m.put("mdb_del", "int(long,int,MemorySegment,MemorySegment)");
    m.put("mdb_drop", "int(long,int,int)");
    m.put("mdb_env_close", "void(long)");
    m.put("mdb_env_copy", "int(long,MemorySegment)");
    m.put("mdb_env_copy2", "int(long,MemorySegment,int)");
    m.put("mdb_env_copyfd", "int(long,long)");
    m.put("mdb_env_copyfd2", "int(long,long,int)");
    m.put("mdb_env_create", "int(MemorySegment)");
    m.put("mdb_env_get_fd", "int(long,MemorySegment)");
    m.put("mdb_env_get_flags", "int(long,MemorySegment)");
    m.put("mdb_env_get_maxkeysize", "int(long)");
    m.put("mdb_env_get_maxreaders", "int(long,MemorySegment)");
    m.put("mdb_env_get_path", "int(long,MemorySegment)");
    m.put("mdb_env_get_userctx", "long(long)");
    m.put("mdb_env_info", "int(long,MemorySegment)");
    m.put("mdb_env_open", "int(long,MemorySegment,int,int)");
    m.put("mdb_env_set_assert", "int(long,MemorySegment)");
    m.put("mdb_env_set_flags", "int(long,int,int)");
    m.put("mdb_env_set_mapsize", "int(long,long)");
    m.put("mdb_env_set_maxdbs", "int(long,int)");
    m.put("mdb_env_set_maxreaders", "int(long,int)");
    m.put("mdb_env_set_userctx", "int(long,long)");
    m.put("mdb_env_stat", "int(long,MemorySegment)");
    m.put("mdb_env_sync", "int(long,int)");
    m.put("mdb_get", "int(long,int,MemorySegment,MemorySegment)");
    m.put("mdb_put", "int(long,int,MemorySegment,MemorySegment,int)");
    m.put("mdb_reader_check", "int(long,MemorySegment)");
    m.put("mdb_reader_list", "int(long,MemorySegment,long)");
    m.put("mdb_set_compare", "int(long,int,MemorySegment)");
    m.put("mdb_set_dupsort", "int(long,int,MemorySegment)");
    m.put("mdb_set_relctx", "int(long,int,long)");
    m.put("mdb_set_relfunc", "int(long,int,MemorySegment)");
    m.put("mdb_stat", "int(long,int,MemorySegment)");
    m.put("mdb_strerror", "MemorySegment(int)");
    m.put("mdb_txn_abort", "void(long)");
    m.put("mdb_txn_begin", "int(long,long,int,MemorySegment)");
    m.put("mdb_txn_commit", "int(long)");
    m.put("mdb_txn_commit2", "int(long,int)");
    m.put("mdb_txn_env", "long(long)");
    m.put("mdb_txn_id", "long(long)");
    m.put("mdb_txn_renew", "int(long)");
    m.put("mdb_txn_reset", "void(long)");
    m.put("mdb_version", "MemorySegment(MemorySegment,MemorySegment,MemorySegment)");
    return m;
  }

  private static String signature(final Method m) {
    final StringBuilder sig = new StringBuilder(m.getReturnType().getSimpleName()).append('(');
    final Class<?>[] types = m.getParameterTypes();
    for (int i = 0; i < types.length; i++) {
      sig.append(i == 0 ? "" : ",").append(types[i].getSimpleName());
    }
    return sig.append(')').toString();
  }

  @Test
  void bindsEveryLmdbFunctionOnceWithTheExpectedSignature() {
    final Map<String, String> actual = new TreeMap<>();
    final Map<String, String> critical = new TreeMap<>();
    for (final Method m : Library.class.getDeclaredMethods()) {
      if (!m.getName().startsWith("mdb_")) {
        continue;
      }
      assertThat(Modifier.isPublic(m.getModifiers()) && Modifier.isStatic(m.getModifiers()))
          .as(m.getName())
          .isTrue();
      final Map<String, String> into = m.getName().endsWith("_critical") ? critical : actual;
      final String name = m.getName().replace("_critical", "");
      assertThat(into.put(name, signature(m))).as("%s declared once", m.getName()).isNull();
    }
    final Map<String, String> expected = expectedSignatures();
    assertThat(expected).hasSize(57);
    assertThat(actual).isEqualTo(expected);
    // Each critical binding has the same signature as its normal twin
    assertThat(critical).hasSize(4);
    critical.forEach((name, sig) -> assertThat(sig).as(name).isEqualTo(expected.get(name)));
  }

  @Test
  void criticalOnlyWhereAllowed() {
    // Short calls that cannot block; only these four also compare keys, and they have normal twins
    assertThat(Library.CRITICAL_SYMBOLS)
        .containsExactlyInAnyOrder(
            "mdb_cmp",
            "mdb_cursor_count",
            "mdb_cursor_dbi",
            "mdb_cursor_get",
            "mdb_cursor_txn",
            "mdb_dcmp",
            "mdb_env_get_maxkeysize",
            "mdb_get",
            "mdb_txn_env",
            "mdb_txn_id");
    final Set<String> mayBlockOrCallBack =
        new TreeSet<>(
            List.of(
                "mdb_txn_begin",
                "mdb_txn_commit",
                "mdb_txn_commit2",
                "mdb_txn_renew",
                "mdb_env_open",
                "mdb_env_sync",
                "mdb_env_copy",
                "mdb_env_copy2",
                "mdb_env_copyfd",
                "mdb_env_copyfd2",
                "mdb_reader_check",
                "mdb_reader_list",
                "mdb_put",
                "mdb_del",
                "mdb_cursor_put",
                "mdb_cursor_del"));
    assertThat(Library.CRITICAL_SYMBOLS).doesNotContainAnyElementsOf(mayBlockOrCallBack);
  }

  @Test
  void missingSymbolThrowsOnUse() throws Throwable {
    final SymbolLookup empty = name -> Optional.empty();
    final MethodHandle handle =
        Library.downcall(empty, "mdb_not_here", FunctionDescriptor.of(JAVA_INT, JAVA_LONG));
    assertThat(handle.type()).isEqualTo(methodType(int.class, long.class));
    assertThatThrownBy(
            () -> {
              final int unused = (int) handle.invokeExact(1L);
            })
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("mdb_not_here");
  }

  @Test
  void structLayoutsMatchC() {
    assertThat(MDB_VAL.byteSize()).isEqualTo(16);
    assertThat(MV_SIZE).isZero();
    assertThat(MV_DATA).isEqualTo(8);
    assertThat(MDB_STAT.byteOffset(groupElement("ms_psize"))).isZero();
    assertThat(MDB_STAT.byteOffset(groupElement("ms_depth"))).isEqualTo(4);
    assertThat(MDB_STAT.byteOffset(groupElement("ms_branch_pages"))).isEqualTo(8);
    assertThat(MDB_STAT.byteOffset(groupElement("ms_leaf_pages"))).isEqualTo(16);
    assertThat(MDB_STAT.byteOffset(groupElement("ms_overflow_pages"))).isEqualTo(24);
    assertThat(MDB_STAT.byteOffset(groupElement("ms_entries"))).isEqualTo(32);
    assertThat(MDB_STAT.byteSize()).isEqualTo(40);
    assertThat(MDB_ENVINFO.byteOffset(groupElement("me_mapaddr"))).isZero();
    assertThat(MDB_ENVINFO.byteOffset(groupElement("me_mapsize"))).isEqualTo(8);
    assertThat(MDB_ENVINFO.byteOffset(groupElement("me_last_pgno"))).isEqualTo(16);
    assertThat(MDB_ENVINFO.byteOffset(groupElement("me_last_txnid"))).isEqualTo(24);
    assertThat(MDB_ENVINFO.byteOffset(groupElement("me_maxreaders"))).isEqualTo(32);
    assertThat(MDB_ENVINFO.byteOffset(groupElement("me_numreaders"))).isEqualTo(36);
    assertThat(MDB_ENVINFO.byteSize()).isEqualTo(40);
  }

  // ---- out-slot widths -------------------------------------------------------------------------

  @Test
  void outSlotsReceiveExactlyTheCWidth() {
    final MemorySegment envSlot = sentinelSlot();
    assertThat(mdb_env_create(envSlot)).isEqualTo(MDB_SUCCESS);
    assertWidth(envSlot, 8);
    mdb_env_close(envSlot.get(JAVA_LONG, 0));

    final MemorySegment flags = sentinelSlot();
    assertThat(mdb_env_get_flags(env, flags)).isEqualTo(MDB_SUCCESS);
    assertWidth(flags, 4);

    final MemorySegment readers = sentinelSlot();
    assertThat(mdb_env_get_maxreaders(env, readers)).isEqualTo(MDB_SUCCESS);
    assertWidth(readers, 4);
    assertThat(readers.get(JAVA_INT, 0)).isEqualTo(MAX_READERS);

    final MemorySegment pathSlot = sentinelSlot();
    assertThat(mdb_env_get_path(env, pathSlot)).isEqualTo(MDB_SUCCESS);
    assertWidth(pathSlot, 8);

    final MemorySegment fd = sentinelSlot();
    assertThat(mdb_env_get_fd(env, fd)).isEqualTo(MDB_SUCCESS);
    assertWidth(fd, WINDOWS ? 8 : 4);

    final MemorySegment dead = sentinelSlot();
    assertThat(mdb_reader_check(env, dead)).isEqualTo(MDB_SUCCESS);
    assertWidth(dead, 4);
    assertThat(dead.get(JAVA_INT, 0)).isZero();

    final MemorySegment txnSlot = sentinelSlot();
    assertThat(mdb_txn_begin(env, 0, 0, txnSlot)).isEqualTo(MDB_SUCCESS);
    assertWidth(txnSlot, 8);
    final long txn = txnSlot.get(JAVA_LONG, 0);
    try {
      final MemorySegment dbiSlot = sentinelSlot();
      final int mask = MDB_CREATE | MDB_DUPSORT;
      assertThat(mdb_dbi_open(txn, cstr("dups"), mask, dbiSlot)).isEqualTo(MDB_SUCCESS);
      assertWidth(dbiSlot, 4);
      final int dbi = dbiSlot.get(JAVA_INT, 0);

      final MemorySegment dbiFlags = sentinelSlot();
      assertThat(mdb_dbi_flags(txn, dbi, dbiFlags)).isEqualTo(MDB_SUCCESS);
      assertWidth(dbiFlags, 4);

      put(txn, dbi, "k", "1");
      put(txn, dbi, "k", "2");
      put(txn, dbi, "k", "3");
      final MemorySegment cursorSlot = sentinelSlot();
      assertThat(mdb_cursor_open(txn, dbi, cursorSlot)).isEqualTo(MDB_SUCCESS);
      assertWidth(cursorSlot, 8);
      final long cursor = cursorSlot.get(JAVA_LONG, 0);
      assertThat(mdb_cursor_get(cursor, val("k"), emptyVal(), MDB_SET_KEY)).isEqualTo(MDB_SUCCESS);
      final MemorySegment count = sentinelSlot();
      assertThat(mdb_cursor_count(cursor, count)).isEqualTo(MDB_SUCCESS);
      // size_t: 8 bytes on every platform LMDB is shipped for, Windows included
      assertWidth(count, 8);
      assertThat(count.get(JAVA_LONG, 0)).isEqualTo(3);
      mdb_cursor_close(cursor);
    } finally {
      mdb_txn_abort(txn);
    }

    final MemorySegment major = sentinelSlot();
    final MemorySegment minor = sentinelSlot();
    final MemorySegment patch = sentinelSlot();
    mdb_version(major, minor, patch);
    assertWidth(major, 4);
    assertWidth(minor, 4);
    assertWidth(patch, 4);
  }

  // ---- environment -----------------------------------------------------------------------------

  @Test
  void environmentSettingsReadBack() {
    final MemorySegment readers = slot();
    assertThat(mdb_env_get_maxreaders(env, readers)).isEqualTo(MDB_SUCCESS);
    assertThat(readers.get(JAVA_INT, 0)).isEqualTo(MAX_READERS);
    if (TestUtils.LMDB_1) {
      assertThat(mdb_env_get_maxkeysize(env)).isGreaterThan(511);
    } else {
      assertThat(mdb_env_get_maxkeysize(env)).isEqualTo(511);
    }

    final MemorySegment info = arena.allocate(MDB_ENVINFO);
    assertThat(mdb_env_info(env, info)).isEqualTo(MDB_SUCCESS);
    assertThat(info.get(JAVA_LONG, MDB_ENVINFO.byteOffset(groupElement("me_mapsize"))))
        .isEqualTo(MAP_SIZE);
    assertThat(info.get(JAVA_INT, MDB_ENVINFO.byteOffset(groupElement("me_maxreaders"))))
        .isEqualTo(MAX_READERS);

    final MemorySegment stat = arena.allocate(MDB_STAT);
    assertThat(mdb_env_stat(env, stat)).isEqualTo(MDB_SUCCESS);
    assertThat(stat.get(JAVA_INT, MDB_STAT.byteOffset(groupElement("ms_psize"))))
        .isGreaterThanOrEqualTo(4_096);

    assertThat(mdb_env_sync(env, 1)).isEqualTo(MDB_SUCCESS);
  }

  @Test
  void environmentFlagsSetAndGet() {
    final MemorySegment flags = slot();
    assertThat(mdb_env_get_flags(env, flags)).isEqualTo(MDB_SUCCESS);
    assertThat(flags.get(JAVA_INT, 0) & MDB_NOSUBDIR).isNotZero();
    assertThat(flags.get(JAVA_INT, 0) & MDB_NOSYNC).isZero();

    assertThat(mdb_env_set_flags(env, MDB_NOSYNC, 1)).isEqualTo(MDB_SUCCESS);
    assertThat(mdb_env_get_flags(env, flags)).isEqualTo(MDB_SUCCESS);
    assertThat(flags.get(JAVA_INT, 0) & MDB_NOSYNC).isEqualTo(MDB_NOSYNC);

    assertThat(mdb_env_set_flags(env, MDB_NOSYNC, 0)).isEqualTo(MDB_SUCCESS);
    assertThat(mdb_env_get_flags(env, flags)).isEqualTo(MDB_SUCCESS);
    assertThat(flags.get(JAVA_INT, 0) & MDB_NOSYNC).isZero();
  }

  @Test
  void environmentPathReadsBack() {
    final MemorySegment slot = slot();
    assertThat(mdb_env_get_path(env, slot)).isEqualTo(MDB_SUCCESS);
    assertThat(Library.string(slot.get(ADDRESS, 0))).isEqualTo(path.toString());
  }

  @Test
  void environmentPathKeepsNonAsciiCharacters() {
    // Paths are always passed as UTF-8, whatever the default charset
    final Path other = dir.resolve("données-数据.mdb");
    final long second = openEnv(other, MAP_SIZE, 0);
    try {
      final MemorySegment slot = slot();
      assertThat(mdb_env_get_path(second, slot)).isEqualTo(MDB_SUCCESS);
      assertThat(Library.string(slot.get(ADDRESS, 0))).isEqualTo(other.toString());
      assertThat(other).exists();
    } finally {
      mdb_env_close(second);
    }
  }

  @Test
  void environmentFileHandleIsValid() {
    final MemorySegment slot = slot();
    assertThat(mdb_env_get_fd(env, slot)).isEqualTo(MDB_SUCCESS);
    if (WINDOWS) {
      final long handle = slot.get(JAVA_LONG, 0);
      assertThat(handle).isNotZero().isNotEqualTo(-1L);
    } else {
      assertThat(slot.get(JAVA_INT, 0)).isGreaterThanOrEqualTo(0);
    }
  }

  @Test
  void environmentUserContextRoundTrips() {
    assertThat(mdb_env_get_userctx(env)).isZero();
    assertThat(mdb_env_set_userctx(env, 0x1234_5678_9abcL)).isEqualTo(MDB_SUCCESS);
    assertThat(mdb_env_get_userctx(env)).isEqualTo(0x1234_5678_9abcL);
  }

  void onAssert(final long e, final MemorySegment msg) {}

  @Test
  void environmentAcceptsAnAssertCallback() {
    final MemorySegment callback = upcall("onAssert", MDB_ASSERT_FUNC);
    assertThat(mdb_env_set_assert(env, callback)).isEqualTo(MDB_SUCCESS);
  }

  @Test
  void environmentCopiesByPath() {
    writeOne("copied");
    final Path plain = dir.resolve("plain.mdb");
    final Path compact = dir.resolve("compact.mdb");
    assertThat(mdb_env_copy(env, cstr(plain.toString()))).isEqualTo(MDB_SUCCESS);
    assertThat(mdb_env_copy2(env, cstr(compact.toString()), MDB_CP_COMPACT)).isEqualTo(MDB_SUCCESS);
    assertThat(readOne(plain)).isEqualTo("copied");
    assertThat(readOne(compact)).isEqualTo("copied");
  }

  @Test
  void environmentCopiesToAFileHandle() throws Throwable {
    writeOne("copied");
    final Path plain = dir.resolve("plain-fd.mdb");
    final Path compact = dir.resolve("compact-fd.mdb");
    copyToHandle(plain, -1);
    copyToHandle(compact, MDB_CP_COMPACT);
    assertThat(readOne(plain)).isEqualTo("copied");
    assertThat(readOne(compact)).isEqualTo("copied");
  }

  private void writeOne(final String value) {
    final long txn = begin(0, 0);
    final int dbi = openDbi(txn, null, 0);
    put(txn, dbi, "key", value);
    assertThat(mdb_txn_commit(txn)).isEqualTo(MDB_SUCCESS);
  }

  private String readOne(final Path file) {
    final long copy = openEnv(file, MAP_SIZE, MDB_RDONLY);
    try {
      final MemorySegment slot = slot();
      assertThat(mdb_txn_begin(copy, 0, MDB_RDONLY, slot)).isEqualTo(MDB_SUCCESS);
      final long txn = slot.get(JAVA_LONG, 0);
      try {
        final MemorySegment dbiSlot = slot();
        assertThat(mdb_dbi_open(txn, MemorySegment.NULL, 0, dbiSlot)).isEqualTo(MDB_SUCCESS);
        return get(txn, dbiSlot.get(JAVA_INT, 0), "key");
      } finally {
        mdb_txn_abort(txn);
      }
    } finally {
      mdb_env_close(copy);
    }
  }

  /** Opens a file with the C library or Win32, so that LMDB gets a real file handle. */
  private void copyToHandle(final Path file, final int copyFlags) throws Throwable {
    final Linker linker = Linker.nativeLinker();
    if (WINDOWS) {
      final SymbolLookup k32 = SymbolLookup.libraryLookup("kernel32", arena);
      final MethodHandle createFileW =
          linker.downcallHandle(
              k32.find("CreateFileW").orElseThrow(),
              FunctionDescriptor.of(
                  JAVA_LONG, ADDRESS, JAVA_INT, JAVA_INT, ADDRESS, JAVA_INT, JAVA_INT, ADDRESS));
      final MethodHandle closeHandle =
          linker.downcallHandle(
              k32.find("CloseHandle").orElseThrow(), FunctionDescriptor.of(JAVA_INT, JAVA_LONG));
      // GENERIC_WRITE, CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL
      final long handle =
          (long)
              createFileW.invokeExact(
                  arena.allocateFrom(file.toString(), UTF_16LE),
                  0x4000_0000,
                  0,
                  MemorySegment.NULL,
                  2,
                  0x80,
                  MemorySegment.NULL);
      assertThat(handle).isNotZero().isNotEqualTo(-1L);
      try {
        assertThat(copy(handle, copyFlags)).isEqualTo(MDB_SUCCESS);
      } finally {
        final int unused = (int) closeHandle.invokeExact(handle);
      }
    } else {
      final SymbolLookup libc = linker.defaultLookup();
      // open() is variadic, so create or empty the file here and pass only the two fixed arguments
      final MethodHandle open =
          linker.downcallHandle(
              libc.find("open").orElseThrow(), FunctionDescriptor.of(JAVA_INT, ADDRESS, JAVA_INT));
      final MethodHandle close =
          linker.downcallHandle(
              libc.find("close").orElseThrow(), FunctionDescriptor.of(JAVA_INT, JAVA_INT));
      Files.write(file, new byte[0]);
      // O_WRONLY | O_TRUNC
      final int oflags = MACOS ? 0x1 | 0x400 : 0x1 | 0x200;
      final int fd = (int) open.invokeExact(cstr(file.toString()), oflags);
      assertThat(fd).isGreaterThanOrEqualTo(0);
      try {
        assertThat(copy(fd, copyFlags)).isEqualTo(MDB_SUCCESS);
      } finally {
        final int unused = (int) close.invokeExact(fd);
      }
    }
    assertThat(Files.size(file)).isPositive();
  }

  private int copy(final long handle, final int copyFlags) {
    return copyFlags < 0 ? mdb_env_copyfd(env, handle) : mdb_env_copyfd2(env, handle, copyFlags);
  }

  private final List<String> readerLines = new ArrayList<>();
  private long readerContext;

  int onReader(final MemorySegment msg, final long ctx) {
    readerLines.add(Library.string(msg));
    readerContext = ctx;
    return 0;
  }

  @Test
  void readerListReportsEachReader() {
    final MemorySegment callback = upcall("onReader", MDB_MSG_FUNC);
    assertThat(mdb_reader_list(env, callback, 42)).isEqualTo(MDB_SUCCESS);
    assertThat(readerLines).containsExactly("(no active readers)\n");
    assertThat(readerContext).isEqualTo(42);

    final long txn = begin(0, MDB_RDONLY);
    try {
      readerLines.clear();
      assertThat(mdb_reader_list(env, callback, 7)).isEqualTo(MDB_SUCCESS);
      assertThat(readerLines).hasSize(2);
      assertThat(readerLines.get(0)).contains("pid").contains("txnid");
      assertThat(readerContext).isEqualTo(7);
    } finally {
      mdb_txn_abort(txn);
    }
  }

  // ---- transactions ----------------------------------------------------------------------------

  @Test
  void transactionsBeginNestAndCommit() {
    final long parent = begin(0, 0);
    assertThat(mdb_txn_env(parent)).isEqualTo(env);
    assertThat(mdb_txn_id(parent)).isPositive();
    final int dbi = openDbi(parent, null, 0);
    final long child = begin(parent, 0);
    assertThat(mdb_txn_env(child)).isEqualTo(env);
    put(child, dbi, "nested", "yes");
    assertThat(mdb_txn_commit(child)).isEqualTo(MDB_SUCCESS);
    assertThat(get(parent, dbi, "nested")).isEqualTo("yes");
    assertThat(mdb_txn_commit(parent)).isEqualTo(MDB_SUCCESS);

    final long read = begin(0, MDB_RDONLY);
    try {
      assertThat(get(read, dbi, "nested")).isEqualTo("yes");
    } finally {
      mdb_txn_abort(read);
    }
  }

  @Test
  void readTransactionsResetAndRenew() {
    writeOne("first");
    final long read = begin(0, MDB_RDONLY);
    try {
      final int dbi = openDbi(read, null, 0);
      final long before = mdb_txn_id(read);
      mdb_txn_reset(read);
      writeOne("second");
      assertThat(mdb_txn_renew(read)).isEqualTo(MDB_SUCCESS);
      assertThat(mdb_txn_id(read)).isGreaterThan(before);
      assertThat(get(read, dbi, "key")).isEqualTo("second");
    } finally {
      mdb_txn_abort(read);
    }
  }

  @Test
  void commit2CommitsLikeCommit() {
    final long txn = begin(0, 0);
    final int dbi = openDbi(txn, null, 0);
    put(txn, dbi, "key", "kept");
    assertThat(mdb_txn_commit2(txn, MDB_TXN_KEEP)).isEqualTo(MDB_SUCCESS);
    final long read = begin(0, MDB_RDONLY);
    try {
      assertThat(get(read, dbi, "key")).isEqualTo("kept");
    } finally {
      mdb_txn_abort(read);
    }
  }

  @Test
  void commit2KeepsTheHandleWhenTheCommitFails() {
    mdb_env_close(env);
    env = openEnv(dir.resolve("small.mdb"), 256 * 1_024, 0);
    final long txn = filledUntilMapFull();
    // The failed put marked the transaction as failed, so the commit fails, and MDB_TXN_KEEP leaves
    // the handle to be freed by the caller
    assertThat(mdb_txn_commit2(txn, MDB_TXN_KEEP)).isEqualTo(MDB_BAD_TXN);
    assertThat(mdb_txn_env(txn)).isEqualTo(env);
    mdb_txn_abort(txn);

    final long again = filledUntilMapFull();
    // Without MDB_TXN_KEEP the failed commit frees the handle itself
    assertThat(mdb_txn_commit2(again, 0)).isEqualTo(MDB_BAD_TXN);
  }

  private long filledUntilMapFull() {
    final long txn = begin(0, 0);
    final int dbi = openDbi(txn, null, 0);
    final byte[] big = new byte[16 * 1_024];
    int rc = MDB_SUCCESS;
    for (int i = 0; rc == MDB_SUCCESS; i++) {
      rc = mdb_put(txn, dbi, val("k" + i), val(big), 0);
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
      final int a = openDbi(txn, "a", MDB_CREATE);
      b = openDbi(txn, "b", MDB_CREATE | MDB_DUPSORT);
      assertThat(main).isEqualTo(1);
      assertThat(a).isEqualTo(2);
      assertThat(b).isEqualTo(3);
      final MemorySegment flags = slot();
      assertThat(mdb_dbi_flags(txn, b, flags)).isEqualTo(MDB_SUCCESS);
      assertThat(flags.get(JAVA_INT, 0) & MDB_DUPSORT).isNotZero();
      assertThat(mdb_dbi_flags(txn, a, flags)).isEqualTo(MDB_SUCCESS);
      assertThat(flags.get(JAVA_INT, 0) & MDB_DUPSORT).isZero();
    } catch (final RuntimeException | Error e) {
      mdb_txn_abort(txn);
      throw e;
    }
    // mdb_txn_commit frees the handle whether or not it succeeds, so it is outside the try
    try {
      assertThat(mdb_txn_commit(txn)).isEqualTo(MDB_SUCCESS);
    } finally {
      mdb_dbi_close(env, b);
    }
  }

  @Test
  void putGetDelDropAndStat() {
    final long txn = begin(0, 0);
    try {
      final int dbi = openDbi(txn, "kv", MDB_CREATE);
      put(txn, dbi, "a", "1");
      put(txn, dbi, "b", "2");
      assertThat(mdb_put(txn, dbi, val("a"), val("x"), MDB_NOOVERWRITE)).isEqualTo(MDB_KEYEXIST);
      assertThat(get(txn, dbi, "a")).isEqualTo("1");
      assertThat(get(txn, dbi, "missing")).isNull();

      final MemorySegment stat = arena.allocate(MDB_STAT);
      final long entries = MDB_STAT.byteOffset(groupElement("ms_entries"));
      assertThat(mdb_stat(txn, dbi, stat)).isEqualTo(MDB_SUCCESS);
      assertThat(stat.get(JAVA_LONG, entries)).isEqualTo(2);

      assertThat(mdb_del(txn, dbi, val("a"), MemorySegment.NULL)).isEqualTo(MDB_SUCCESS);
      assertThat(get(txn, dbi, "a")).isNull();
      assertThat(mdb_del(txn, dbi, val("a"), MemorySegment.NULL)).isEqualTo(MDB_NOTFOUND);

      assertThat(mdb_drop(txn, dbi, 0)).isEqualTo(MDB_SUCCESS);
      assertThat(mdb_stat(txn, dbi, stat)).isEqualTo(MDB_SUCCESS);
      assertThat(stat.get(JAVA_LONG, entries)).isZero();
      assertThat(mdb_drop(txn, dbi, 1)).isEqualTo(MDB_SUCCESS);
    } finally {
      mdb_txn_abort(txn);
    }
  }

  @Test
  void putReserveReturnsSpaceToWriteInto() {
    final long txn = begin(0, 0);
    final int dbi = openDbi(txn, null, 0);
    final MemorySegment data = emptyVal();
    data.set(JAVA_LONG, MV_SIZE, 5);
    assertThat(mdb_put(txn, dbi, val("r"), data, MDB_RESERVE)).isEqualTo(MDB_SUCCESS);
    final long reserved = data.get(JAVA_LONG, MV_DATA);
    assertThat(reserved).isNotZero();
    MemorySegment.copy("hello".getBytes(UTF_8), 0, Library.segment(reserved, 5), JAVA_BYTE, 0, 5);
    assertThat(mdb_txn_commit(txn)).isEqualTo(MDB_SUCCESS);
    final long read = begin(0, MDB_RDONLY);
    try {
      assertThat(get(read, dbi, "r")).isEqualTo("hello");
    } finally {
      mdb_txn_abort(read);
    }
  }

  @Test
  void deleteOneDuplicate() {
    final long txn = begin(0, 0);
    try {
      final int dbi = openDbi(txn, "dups", MDB_CREATE | MDB_DUPSORT);
      put(txn, dbi, "k", "1");
      put(txn, dbi, "k", "2");
      assertThat(mdb_del(txn, dbi, val("k"), val("1"))).isEqualTo(MDB_SUCCESS);
      assertThat(get(txn, dbi, "k")).isEqualTo("2");
    } finally {
      mdb_txn_abort(txn);
    }
  }

  // ---- cursors ---------------------------------------------------------------------------------

  @Test
  void cursorsKnowTheirTransactionAndDatabase() {
    final long txn = begin(0, 0);
    try {
      final int dbi = openDbi(txn, "c", MDB_CREATE);
      final long cursor = openCursor(txn, dbi);
      assertThat(mdb_cursor_txn(cursor)).isEqualTo(txn);
      assertThat(mdb_cursor_dbi(cursor)).isEqualTo(dbi);
      mdb_cursor_close(cursor);
    } finally {
      mdb_txn_abort(txn);
    }
  }

  @Test
  void cursorsPutGetCountAndDelete() {
    final long txn = begin(0, 0);
    try {
      final int dbi = openDbi(txn, "dups", MDB_CREATE | MDB_DUPSORT);
      final long cursor = openCursor(txn, dbi);
      for (final String v : new String[] {"1", "2", "3"}) {
        assertThat(mdb_cursor_put(cursor, val("k"), val(v), 0)).isEqualTo(MDB_SUCCESS);
      }
      assertThat(mdb_cursor_put(cursor, val("z"), val("9"), 0)).isEqualTo(MDB_SUCCESS);

      final MemorySegment key = emptyVal();
      final MemorySegment data = emptyVal();
      assertThat(mdb_cursor_get(cursor, key, data, MDB_FIRST)).isEqualTo(MDB_SUCCESS);
      assertThat(string(key)).isEqualTo("k");
      assertThat(string(data)).isEqualTo("1");
      final MemorySegment count = slot();
      assertThat(mdb_cursor_count(cursor, count)).isEqualTo(MDB_SUCCESS);
      assertThat(count.get(JAVA_LONG, 0)).isEqualTo(3);

      // MDB_GET_BOTH reads the data as well as the key
      final MemorySegment both = val("2");
      assertThat(mdb_cursor_get(cursor, val("k"), both, MDB_GET_BOTH)).isEqualTo(MDB_SUCCESS);
      assertThat(string(both)).isEqualTo("2");
      assertThat(mdb_cursor_del(cursor, 0)).isEqualTo(MDB_SUCCESS);
      assertThat(mdb_cursor_count(cursor, count)).isEqualTo(MDB_SUCCESS);
      assertThat(count.get(JAVA_LONG, 0)).isEqualTo(2);

      assertThat(mdb_cursor_get(cursor, key, data, MDB_LAST)).isEqualTo(MDB_SUCCESS);
      assertThat(string(key)).isEqualTo("z");
      assertThat(mdb_cursor_get(cursor, key, data, MDB_NEXT)).isEqualTo(MDB_NOTFOUND);
      mdb_cursor_close(cursor);
    } finally {
      mdb_txn_abort(txn);
    }
  }

  @Test
  void readCursorsRenew() {
    writeOne("v");
    final long first = begin(0, MDB_RDONLY);
    final int dbi = openDbi(first, null, 0);
    final long cursor = openCursor(first, dbi);
    mdb_txn_abort(first);
    final long second = begin(0, MDB_RDONLY);
    try {
      assertThat(mdb_cursor_renew(second, cursor)).isEqualTo(MDB_SUCCESS);
      assertThat(mdb_cursor_txn(cursor)).isEqualTo(second);
      final MemorySegment key = emptyVal();
      assertThat(mdb_cursor_get(cursor, key, emptyVal(), MDB_FIRST)).isEqualTo(MDB_SUCCESS);
      assertThat(string(key)).isEqualTo("key");
    } finally {
      mdb_cursor_close(cursor);
      mdb_txn_abort(second);
    }
  }

  @Test
  void criticalBindingsReadLikeTheirTwins() {
    final long txn = begin(0, 0);
    try {
      final int dbi = openDbi(txn, "plain", MDB_CREATE | MDB_DUPSORT);
      put(txn, dbi, "a", "1");
      put(txn, dbi, "b", "2");
      final MemorySegment data = emptyVal();
      assertThat(mdb_get_critical(txn, dbi, val("b"), data)).isEqualTo(MDB_SUCCESS);
      assertThat(string(data)).isEqualTo("2");
      assertThat(mdb_get_critical(txn, dbi, val("c"), data)).isEqualTo(MDB_NOTFOUND);

      final long cursor = openCursor(txn, dbi);
      final MemorySegment key = emptyVal();
      assertThat(mdb_cursor_get_critical(cursor, key, data, MDB_FIRST)).isEqualTo(MDB_SUCCESS);
      assertThat(string(key) + string(data)).isEqualTo("a1");
      assertThat(mdb_cursor_get_critical(cursor, key, data, MDB_NEXT)).isEqualTo(MDB_SUCCESS);
      assertThat(string(key) + string(data)).isEqualTo("b2");
      mdb_cursor_close(cursor);

      assertThat(mdb_cmp_critical(txn, dbi, val("a"), val("b"))).isNegative();
      assertThat(mdb_cmp(txn, dbi, val("a"), val("b"))).isNegative();
      assertThat(mdb_dcmp_critical(txn, dbi, val("2"), val("1"))).isPositive();
      assertThat(mdb_dcmp(txn, dbi, val("2"), val("1"))).isPositive();
    } finally {
      mdb_txn_abort(txn);
    }
  }

  // ---- comparators and other callbacks ---------------------------------------------------------

  /** Orders values by their bytes in reverse. */
  int reverse(final MemorySegment a, final MemorySegment b) {
    return string(b).compareTo(string(a));
  }

  @Test
  void comparatorsOrderKeysAndDuplicates() {
    final MemorySegment reverse = upcall("reverse", MDB_CMP_FUNC);
    final long txn = begin(0, 0);
    try {
      final int dbi = openDbi(txn, "rev", MDB_CREATE | MDB_DUPSORT);
      assertThat(mdb_set_compare(txn, dbi, reverse)).isEqualTo(MDB_SUCCESS);
      assertThat(mdb_set_dupsort(txn, dbi, reverse)).isEqualTo(MDB_SUCCESS);
      put(txn, dbi, "a", "1");
      put(txn, dbi, "b", "1");
      put(txn, dbi, "b", "2");

      final long cursor = openCursor(txn, dbi);
      final MemorySegment key = emptyVal();
      final MemorySegment data = emptyVal();
      assertThat(mdb_cursor_get(cursor, key, data, MDB_FIRST)).isEqualTo(MDB_SUCCESS);
      assertThat(string(key) + string(data)).isEqualTo("b2");
      assertThat(mdb_cursor_get(cursor, key, data, MDB_NEXT)).isEqualTo(MDB_SUCCESS);
      assertThat(string(key) + string(data)).isEqualTo("b1");
      assertThat(mdb_cursor_get(cursor, key, data, MDB_NEXT)).isEqualTo(MDB_SUCCESS);
      assertThat(string(key) + string(data)).isEqualTo("a1");
      mdb_cursor_close(cursor);

      assertThat(mdb_cmp(txn, dbi, val("a"), val("b"))).isPositive();
      assertThat(mdb_dcmp(txn, dbi, val("1"), val("2"))).isPositive();
      assertThat(mdb_cmp(txn, dbi, val("a"), val("a"))).isZero();
    } finally {
      mdb_txn_abort(txn);
    }
  }

  void onRelocate(final MemorySegment item, final long oldptr, final long newptr, final long ctx) {}

  @Test
  void relocationFunctionAndContextAreAccepted() {
    final MemorySegment rel = upcall("onRelocate", MDB_REL_FUNC);
    final long txn = begin(0, 0);
    try {
      final int dbi = openDbi(txn, null, 0);
      assertThat(mdb_set_relfunc(txn, dbi, rel)).isEqualTo(MDB_SUCCESS);
      assertThat(mdb_set_relctx(txn, dbi, 99)).isEqualTo(MDB_SUCCESS);
    } finally {
      mdb_txn_abort(txn);
    }
  }

  // ---- strings and version ---------------------------------------------------------------------

  @Test
  void errorStrings() {
    assertThat(Library.string(mdb_strerror(MDB_NOTFOUND))).contains("MDB_NOTFOUND");
    assertThat(Library.string(mdb_strerror(MDB_MAP_FULL))).contains("MDB_MAP_FULL");
    assertThat(Library.string(mdb_strerror(2))).isNotEmpty();
  }

  @Test
  void versionMatchesMeta() {
    final MemorySegment major = slot();
    final MemorySegment minor = slot();
    final MemorySegment patch = slot();
    final String version = Library.string(mdb_version(major, minor, patch));
    final Meta.Version meta = Meta.version();
    assertThat(major.get(JAVA_INT, 0)).isEqualTo(meta.major);
    assertThat(minor.get(JAVA_INT, 0)).isEqualTo(meta.minor);
    assertThat(patch.get(JAVA_INT, 0)).isEqualTo(meta.patch);
    assertThat(version)
        .startsWith("LMDB " + meta.major + "." + meta.minor + "." + meta.patch + ":");
  }
}
