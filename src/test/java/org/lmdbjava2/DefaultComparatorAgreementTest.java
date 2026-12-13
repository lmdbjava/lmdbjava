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

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;
import static org.lmdbjava2.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava2.DbiFlags.MDB_INTEGERDUP;
import static org.lmdbjava2.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava2.internal.Library.MDB_VAL;
import static org.lmdbjava2.internal.Library.MV_DATA;
import static org.lmdbjava2.internal.Library.MV_SIZE;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.Comparator;
import java.util.Random;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.lmdbjava2.internal.Library;

/**
 * Tests that the comparator {@link DbiBuilder.Stage2#withDefaultComparator()} gives agrees in sign
 * with LMDB's own comparison, <code>mdb_cmp</code>, on random keys.
 */
final class DefaultComparatorAgreementTest {

  private static final int PAIRS = 20_000;

  private TempDir tempDir;
  private Env env;
  private Arena arena;
  private final Random random = new Random(20261213L);

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    arena = Arena.ofConfined();
    env =
        Env.create(TestUtils.ARENA)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(4)
            .open(tempDir.createTempDir());
  }

  @AfterEach
  void after() {
    env.close();
    arena.close();
    tempDir.cleanup();
  }

  private MemorySegment mdbVal(final MemorySegment data) {
    final MemorySegment val = arena.allocate(MDB_VAL);
    val.set(JAVA_LONG, MV_SIZE, data.byteSize());
    val.set(ADDRESS, MV_DATA, data);
    return val;
  }

  private void assertAgrees(final Dbi dbi, final Function<Random, MemorySegment> keys) {
    final Comparator<MemorySegment> comparator = dbi.comparator();
    assertThat(comparator).isNotNull();
    try (Txn txn = env.txnRead()) {
      for (int i = 0; i < PAIRS; i++) {
        final MemorySegment a = keys.apply(random);
        // Sometimes equal, so 0 is checked too
        final MemorySegment b = random.nextInt(10) == 0 ? a : keys.apply(random);
        final int lmdb = Library.mdb_cmp(txn.pointer(), dbi.handle(), mdbVal(a), mdbVal(b));
        assertThat(Integer.signum(comparator.compare(a, b)))
            .as("%s vs %s", hex(a), hex(b))
            .isEqualTo(Integer.signum(lmdb));
      }
    }
  }

  private static String hex(final MemorySegment s) {
    final StringBuilder sb = new StringBuilder();
    for (final byte b : s.toArray(JAVA_BYTE)) {
      sb.append(String.format("%02x", b));
    }
    return sb.toString();
  }

  /** Zero to twelve bytes, from a small alphabet so keys often share prefixes. */
  private MemorySegment bytesKey(final Random r) {
    final byte[] alphabet = {0x00, 0x01, 0x7F, (byte) 0x80, (byte) 0xFE, (byte) 0xFF};
    final int length = r.nextInt(13);
    final MemorySegment key = arena.allocate(Math.max(1, length)).asSlice(0, length);
    for (int i = 0; i < length; i++) {
      key.set(JAVA_BYTE, i, alphabet[r.nextInt(alphabet.length)]);
    }
    return key;
  }

  /** A native order int, or a long, of any sign. */
  private MemorySegment intKey(final Random r, final boolean isLong) {
    final MemorySegment key = arena.allocate(isLong ? Long.BYTES : Integer.BYTES);
    if (isLong) {
      key.set(JAVA_LONG_UNALIGNED, 0, r.nextInt(4) == 0 ? r.nextInt(300) : r.nextLong());
    } else {
      key.set(JAVA_INT_UNALIGNED, 0, r.nextInt(4) == 0 ? r.nextInt(300) : r.nextInt());
    }
    return key;
  }

  @Test
  void plainDatabase() {
    final Dbi dbi =
        env.createDbi().setDbName("plain").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    assertAgrees(dbi, this::bytesKey);
  }

  @Test
  void integerKeyInts() {
    final Dbi dbi =
        env.createDbi()
            .setDbName("ints")
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_INTEGERKEY)
            .open();
    assertAgrees(dbi, r -> intKey(r, false));
  }

  @Test
  void integerKeyLongs() {
    final Dbi dbi =
        env.createDbi()
            .setDbName("longs")
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_INTEGERKEY)
            .open();
    assertAgrees(dbi, r -> intKey(r, true));
  }

  @Test
  void integerKeyIntegerDupDupsort() {
    final Dbi dbi =
        env.createDbi()
            .setDbName("dups")
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_INTEGERKEY, MDB_INTEGERDUP, MDB_DUPSORT)
            .open();
    assertAgrees(dbi, r -> intKey(r, true));
    assertAgrees(dbi, r -> intKey(r, false));
  }
}
