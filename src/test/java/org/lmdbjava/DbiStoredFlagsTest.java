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

import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava.DbiFlags.MDB_INTEGERDUP;
import static org.lmdbjava.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava.DbiFlags.MDB_REVERSEKEY;
import static org.lmdbjava.Env.builder;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.bbNative;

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
        builder()
            .mapSize(1, ByteUnit.MEBIBYTES)
            .maxDbs(1)
            .flags(MDB_NOSUBDIR)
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
    final MemorySegmentDbi db = open(env);
    for (final int key : new int[] {1, 2, 256}) {
      db.put(bbNative(key), bbNative(key));
    }
    assertThat(range(env, db, bbNative(1), bbNative(2), TestUtils::getNativeInt))
        .containsExactly(1, 2);
  }

  @Test
  void integerDupDoesNotMakeIntegerKeys() {
    final MemorySegmentDbi db = open(env, MDB_CREATE, MDB_DUPSORT, MDB_INTEGERDUP);
    for (final int key : new int[] {1, 256}) {
      db.put(bb(key), bbNative(key));
    }
    assertThat(range(env, db, bb(1), bb(256), TestUtils::getInt)).containsExactly(1, 256);
  }

  @Test
  void reverseKey() {
    final MemorySegmentDbi db = open(env, MDB_CREATE, MDB_REVERSEKEY);
    for (final String key : new String[] {"ab", "ba"}) {
      db.put(bb(key), bb(key));
    }
    assertThat(range(env, db, bb("ba"), bb("ab"), TestUtils::getString))
        .containsExactly("ba", "ab");
  }

  private static MemorySegmentDbi open(final Env env, final DbiFlags... flags) {
    return env.dbiBuilder().name("db").defaultComparator().flags(flags).open();
  }

  private static <R> List<R> range(
      final Env env,
      final MemorySegmentDbi db,
      final MemorySegment start,
      final MemorySegment stop,
      final Function<MemorySegment, R> key) {
    final List<R> keys = new ArrayList<>();
    try (Txn txn = env.txnRead();
        MemorySegmentCursorIterable it =
            db.iterate(txn, MemorySegmentKeyRange.closed(start, stop))) {
      for (final MemorySegmentKeyVal kv : it) {
        keys.add(key.apply(kv.key()));
      }
    }
    return keys;
  }
}
