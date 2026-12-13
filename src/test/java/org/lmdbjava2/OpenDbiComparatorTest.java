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
import static org.lmdbjava2.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava2.DbiFlags.MDB_REVERSEKEY;
import static org.lmdbjava2.TestUtils.ARENA;
import static org.lmdbjava2.TestUtils.bb;
import static org.lmdbjava2.TestUtils.bbNative;
import static org.lmdbjava2.TestUtils.getNativeInt;
import static org.lmdbjava2.TestUtils.getString;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests which comparator each {@link DbiBuilder.Stage2} choice gives {@link CursorIterable} for
 * range bounds. The old tests of the same name covered the deprecated <code>Env.openDbi</code>
 * overloads, which <code>org.lmdbjava2</code> does not have; these cover the builder choices that
 * replace them.
 */
final class OpenDbiComparatorTest {

  private TempDir tempDir;
  private Env env;
  private final AtomicInteger compares = new AtomicInteger();

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    env =
        Env.create(ARENA)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .open(tempDir.createTempDir());
  }

  @AfterEach
  void after() {
    env.close();
    tempDir.cleanup();
  }

  /** The default comparator for the stored flags, counting its calls. */
  private Comparator<MemorySegment> counting(final DbiFlagSet flags) {
    final Comparator<MemorySegment> comparator = KeyComparators.getComparator(flags);
    return (a, b) -> {
      compares.incrementAndGet();
      return comparator.compare(a, b);
    };
  }

  private List<String> closed(final Dbi dbi, final String start, final String stop) {
    final List<String> keys = new ArrayList<>();
    try (Txn txn = env.txnRead();
        CursorIterable it = dbi.iterate(txn, KeyRange.closed(bb(start), bb(stop)))) {
      for (final CursorIterable.KeyVal kv : it) {
        keys.add(getString(kv.key()));
      }
    }
    return keys;
  }

  private void put(final Dbi dbi, final String... keys) {
    for (final String key : keys) {
      TestUtils.put(dbi, bb(key), bb(key));
    }
  }

  @Test
  void defaultUsesAJavaComparator() {
    final Dbi dbi =
        env.createDbi().setDbName("db").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    assertThat(dbi.comparator()).isNotNull();
    put(dbi, "a", "b", "c", "d", "e");
    assertThat(closed(dbi, "b", "d")).containsExactly("b", "c", "d");
  }

  @Test
  void iteratorComparatorIsUsedForRanges() {
    final Dbi dbi =
        env.createDbi()
            .setDbName("db")
            .withIteratorComparator(this::counting)
            .setDbiFlags(MDB_CREATE)
            .open();
    put(dbi, "a", "b", "c", "d", "e");
    assertThat(closed(dbi, "b", "d")).containsExactly("b", "c", "d");
    assertThat(compares.get()).isPositive();
  }

  @Test
  void nativeUsesLmdb() {
    final Dbi dbi =
        env.createDbi().setDbName("db").withNativeComparator().setDbiFlags(MDB_CREATE).open();
    assertThat(dbi.comparator()).isNull();
    put(dbi, "a", "b", "c", "d", "e");
    assertThat(closed(dbi, "b", "d")).containsExactly("b", "c", "d");
  }

  // There is no Java comparator for MDB_REVERSEKEY order, so LMDB must still compare the bounds.
  @Test
  void reverseKeyUsesLmdb() {
    final Dbi dbi =
        env.createDbi()
            .setDbName("db")
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_REVERSEKEY)
            .open();
    assertThat(dbi.comparator()).isNull();
    // Compared from the last byte: "ba" < "ca" < "ab" < "bb".
    put(dbi, "ab", "ba", "bb", "ca");
    assertThat(closed(dbi, "ba", "ab")).containsExactly("ba", "ca", "ab");
  }

  // The comparator follows the flags LMDB stored, so a database created with MDB_INTEGERKEY and
  // reopened without it still compares its range bounds as integers.
  @Test
  void comparatorFollowsStoredFlags() {
    final Dbi created =
        env.createDbi()
            .setDbName("db")
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_INTEGERKEY)
            .open();
    for (final int key : new int[] {1, 2, 256}) {
      TestUtils.put(created, bbNative(key), bbNative(key));
    }
    final Dbi reopened =
        env.createDbi().setDbName("db").withIteratorComparator(this::counting).open();
    final List<Integer> keys = new ArrayList<>();
    try (Txn txn = env.txnRead();
        CursorIterable it = reopened.iterate(txn, KeyRange.closed(bbNative(1), bbNative(2)))) {
      for (final CursorIterable.KeyVal kv : it) {
        keys.add(getNativeInt(kv.key()));
      }
    }
    // A byte-wise comparison would let 256 through on a little-endian machine.
    assertThat(keys).containsExactly(1, 2);
    assertThat(compares.get()).isPositive();
  }
}
