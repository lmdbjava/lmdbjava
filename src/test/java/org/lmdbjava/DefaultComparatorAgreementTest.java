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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava.DbiFlags.MDB_INTEGERDUP;
import static org.lmdbjava.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava.Library.LIB;
import static org.lmdbjava.Segments.MDB_VAL_STRUCT_SIZE;
import static org.lmdbjava.Segments.STRUCT_FIELD_OFFSET_DATA;
import static org.lmdbjava.Segments.STRUCT_FIELD_OFFSET_SIZE;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Random;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/// Tests that the comparators [DbiBuilder.Stage2#defaultComparator()] gives agree in sign with
/// LMDB's own comparison, `mdb_cmp`, on random keys, as does the in-place comparison
/// [CursorIterable] uses for the default order. Range ends rely on it.
final class DefaultComparatorAgreementTest {

  private static final int PAIRS = 20_000;

  private final Random random = new Random(20261216L);
  private TempDir tempDir;
  private Env env;
  private Arena arena;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    arena = Arena.ofConfined();
    env = Env.builder().mapSize(1, ByteUnit.MEBIBYTES).maxDbs(4).open(tempDir.createTempDir());
  }

  @AfterEach
  void after() {
    env.close();
    arena.close();
    tempDir.cleanup();
  }

  @Test
  void plainDatabase() {
    assertAgrees(open("plain", MDB_CREATE), this::bytesKey);
  }

  @Test
  void integerKeyInts() {
    assertAgrees(open("ints", MDB_CREATE, MDB_INTEGERKEY), r -> intKey(r, false));
  }

  @Test
  void integerKeyLongs() {
    assertAgrees(open("longs", MDB_CREATE, MDB_INTEGERKEY), r -> intKey(r, true));
  }

  @Test
  void integerKeyIntegerDupDupsort() {
    final Dbi dbi = open("dups", MDB_CREATE, MDB_INTEGERKEY, MDB_INTEGERDUP, MDB_DUPSORT);
    assertAgrees(dbi, r -> intKey(r, true));
    assertAgrees(dbi, r -> intKey(r, false));
  }

  private Dbi open(final String name, final DbiFlags... flags) {
    return env.dbiBuilder().name(name).defaultComparator().flags(flags).open();
  }

  private void assertAgrees(final Dbi dbi, final Function<Random, MemorySegment> keys) {
    try (Txn txn = env.txnRead()) {
      final Comparator<MemorySegment> comparator =
          ComparatorFactories.createDefault(dbi.listFlags(txn));
      Objects.requireNonNull(comparator);
      for (int i = 0; i < PAIRS; i++) {
        final MemorySegment a = keys.apply(random);
        // Sometimes equal, so 0 is checked too
        final MemorySegment b = random.nextInt(10) == 0 ? a : keys.apply(random);
        final int lmdb =
            LIB.mdb_cmp(txn.pointer(), dbi.pointer(), mdbVal(a).address(), mdbVal(b).address());
        assertThat(Integer.signum(comparator.compare(a, b)))
            .as("%s vs %s", hex(a), hex(b))
            .isEqualTo(Integer.signum(lmdb));
        if (TestUtils.isLexicographic(comparator)) {
          // What the iterator does for this order, reading the key where LMDB holds it
          assertThat(Integer.signum(compareInPlace(mdbVal(a), b, comparator)))
              .as("in place %s vs %s", hex(a), hex(b))
              .isEqualTo(Integer.signum(lmdb));
          assertThat(Segments.startsWithInPlace(mdbVal(a), b, comparator))
              .as("%s starts with %s", hex(a), hex(b))
              .isEqualTo(Segments.containsPrefix(a, b, comparator));

          // The MemorySegment.mismatch candidate, benchmarked against the above in jmh's
          // CompareLexicographicallyBench, must agree too.
          assertThat(Integer.signum(LexicographicKeyComparatorWithMismatch.INSTANCE.compare(a, b)))
              .as("mismatch-based %s vs %s", hex(a), hex(b))
              .isEqualTo(Integer.signum(lmdb));
        }
      }
    }
  }

  private static int compareInPlace(
      final MemorySegment val,
      final MemorySegment other,
      final Comparator<MemorySegment> keyComparator) {
    final long address = val.get(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_DATA);
    final long size = val.get(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_SIZE);
    return Segments.compareRaw(keyComparator, Segments.ALL, address, size, other);
  }

  private MemorySegment mdbVal(final MemorySegment data) {
    final MemorySegment val = arena.allocate(MDB_VAL_STRUCT_SIZE);
    val.set(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_SIZE, data.byteSize());
    val.set(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_DATA, data.address());
    return val;
  }

  private static String hex(final MemorySegment segment) {
    return HexFormat.of().formatHex(segment.toArray(JAVA_BYTE));
  }

  /// Zero to twelve bytes, from a small alphabet so keys often share prefixes.
  private MemorySegment bytesKey(final Random r) {
    final byte[] alphabet = {0x00, 0x01, 0x7F, (byte) 0x80, (byte) 0xFE, (byte) 0xFF};
    final int length = r.nextInt(13);
    final MemorySegment key = arena.allocate(Math.max(1, length)).asSlice(0, length);
    for (int i = 0; i < length; i++) {
      key.set(JAVA_BYTE, i, alphabet[r.nextInt(alphabet.length)]);
    }
    return key;
  }

  /// A native order int, or a long, of any sign.
  private MemorySegment intKey(final Random r, final boolean isLong) {
    final MemorySegment key = arena.allocate(isLong ? Long.BYTES : Integer.BYTES);
    if (isLong) {
      key.set(JAVA_LONG_UNALIGNED, 0, r.nextInt(4) == 0 ? r.nextInt(300) : r.nextLong());
    } else {
      key.set(JAVA_INT_UNALIGNED, 0, r.nextInt(4) == 0 ? r.nextInt(300) : r.nextInt());
    }
    return key;
  }
}
