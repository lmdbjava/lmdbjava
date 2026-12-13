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

import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;
import static org.lmdbjava2.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava2.DbiFlags.MDB_INTEGERDUP;
import static org.lmdbjava2.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava2.DbiFlags.MDB_REVERSEKEY;
import static org.lmdbjava2.Env.create;
import static org.lmdbjava2.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava2.TestUtils.ARENA;
import static org.lmdbjava2.TestUtils.getInt;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Test the default comparator follows the flags stored in the database. */
public final class DbiStoredFlagsTest {

  private TempDir tempDir;
  private Env env;

  @BeforeEach
  void beforeEach() {
    tempDir = new TempDir();
    env =
        create(ARENA)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .setEnvFlags(MDB_NOSUBDIR)
            .open(tempDir.createTempFile());
  }

  @AfterEach
  void afterEach() {
    env.close();
    tempDir.cleanup();
  }

  @Test
  void integerKeyDbReopenedWithoutFlag() {
    open(env, MDB_CREATE, MDB_INTEGERKEY);
    final Dbi db = open(env);
    for (final int key : new int[] {1, 2, 256}) {
      TestUtils.put(db, nativeInt(key), nativeInt(key));
    }
    assertThat(range(env, db, nativeInt(1), nativeInt(2), DbiStoredFlagsTest::nativeInt))
        .containsExactly(1, 2);
  }

  @Test
  void integerDupDoesNotMakeIntegerKeys() {
    final Dbi db = open(env, MDB_CREATE, MDB_DUPSORT, MDB_INTEGERDUP);
    for (final int key : new int[] {1, 256}) {
      TestUtils.put(db, bigEndianInt(key), nativeInt(key));
    }
    assertThat(range(env, db, bigEndianInt(1), bigEndianInt(256), b -> getInt(b)))
        .containsExactly(1, 256);
  }

  @Test
  void reverseKey() {
    final Dbi db = open(env, MDB_CREATE, MDB_REVERSEKEY);
    for (final String key : new String[] {"ab", "ba"}) {
      TestUtils.put(db, text(key), text(key));
    }
    assertThat(range(env, db, text("ba"), text("ab"), DbiStoredFlagsTest::text))
        .containsExactly("ba", "ab");
  }

  private static Dbi open(final Env env, final DbiFlags... flags) {
    return env.createDbi().setDbName("db").withDefaultComparator().setDbiFlags(flags).open();
  }

  private static <R> List<R> range(
      final Env env,
      final Dbi db,
      final MemorySegment start,
      final MemorySegment stop,
      final Function<MemorySegment, R> key) {
    final List<R> keys = new ArrayList<>();
    try (Txn txn = env.txnRead();
        CursorIterable it = db.iterate(txn, KeyRange.closed(start, stop))) {
      for (final CursorIterable.KeyVal kv : it) {
        keys.add(key.apply(kv.key()));
      }
    }
    return keys;
  }

  private static MemorySegment nativeInt(final int value) {
    return TestUtils.bbNative(value);
  }

  private static int nativeInt(final MemorySegment buffer) {
    return TestUtils.getNativeInt(buffer);
  }

  private static MemorySegment bigEndianInt(final int value) {
    return TestUtils.bb(value);
  }

  private static MemorySegment text(final String value) {
    return TestUtils.bb(value);
  }

  private static String text(final MemorySegment buffer) {
    return TestUtils.getString(buffer);
  }
}
