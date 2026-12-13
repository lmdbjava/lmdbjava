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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_SHORT_UNALIGNED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;
import static org.lmdbjava2.TestUtils.ARENA;
import static org.lmdbjava2.TestUtils.bb;
import static org.lmdbjava2.TestUtils.getInt;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteOrder;
import java.util.Iterator;
import java.util.Random;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.lmdbjava2.internal.Raw;

/** Tests the reads of keys and values that create no segment. */
final class RawAccessTest {

  private static final ValueLayout.OfInt BE = JAVA_INT_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);

  private TempDir tempDir;
  private Env env;
  private Dbi dbi;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    env =
        Env.create(ARENA)
            .setMapSize(4, ByteUnit.MEBIBYTES)
            .setMaxDbs(2)
            .open(tempDir.createTempDir());
    dbi = env.createDbi().setDbName("raw").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    for (int k = 1; k <= 3; k++) {
      final MemorySegment val = ARENA.allocate(12);
      val.set(JAVA_LONG_UNALIGNED, 0, k * 1_000_000_000_000L);
      val.set(JAVA_INT_UNALIGNED, 8, -k);
      TestUtils.put(dbi, bb(k), val);
    }
  }

  @AfterEach
  void after() {
    env.close();
    tempDir.cleanup();
  }

  @Test
  void cursorReadsMatchSegments() {
    try (Txn txn = env.txnRead();
        Cursor c = dbi.openCursor(txn)) {
      assertThat(c.first()).isTrue();
      assertThat(c.keySize()).isEqualTo(4);
      assertThat(c.valSize()).isEqualTo(12);
      assertThat(c.key(BE, 0)).isEqualTo(1).isEqualTo(getInt(c.key()));
      assertThat(c.key(JAVA_BYTE, 3)).isEqualTo((byte) 1);
      assertThat(c.key(JAVA_SHORT_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN), 2))
          .isEqualTo((short) 1);
      assertThat(c.val(JAVA_LONG_UNALIGNED, 0)).isEqualTo(1_000_000_000_000L);
      assertThat(c.val(JAVA_INT_UNALIGNED, 8)).isEqualTo(-1);

      final byte[] keyBytes = new byte[6];
      c.copyKey(keyBytes, 2);
      assertThat(keyBytes).containsExactly(0, 0, 0, 0, 0, 1);
      final MemorySegment valCopy = ARENA.allocate(12);
      c.copyVal(valCopy, 0);
      assertThat(valCopy.mismatch(c.val())).isEqualTo(-1);
    }
  }

  @Test
  void outOfBoundsReadIsRefusedWhenChecking() {
    try (Txn txn = env.txnRead();
        Cursor c = dbi.openCursor(txn)) {
      assertThat(c.first()).isTrue();
      if (Env.SHOULD_CHECK) {
        assertThatThrownBy(() -> c.key(BE, 1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> c.val(JAVA_LONG_UNALIGNED, 8))
            .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> c.key(JAVA_BYTE, -1))
            .isInstanceOf(IndexOutOfBoundsException.class);
      }
    }
  }

  @Test
  void keyValKeepsItsEntryWhenIteratorMovesOn() {
    try (Txn txn = env.txnRead();
        CursorIterable it = dbi.iterate(txn)) {
      final Iterator<CursorIterable.KeyVal> iter = it.iterator();
      final CursorIterable.KeyVal kv = iter.next();
      assertThat(kv.keySize()).isEqualTo(4);
      assertThat(kv.key(BE, 0)).isEqualTo(1);
      // hasNext() moves the cursor to the next entry; the holder still has the one returned
      assertThat(iter.hasNext()).isTrue();
      assertThat(kv.key(BE, 0)).isEqualTo(1).isEqualTo(getInt(kv.key()));
      assertThat(kv.val(JAVA_INT_UNALIGNED, 8)).isEqualTo(-1);
      final byte[] val = new byte[(int) kv.valSize()];
      kv.copyVal(val, 0);
      assertThat(MemorySegment.ofArray(val).mismatch(kv.val())).isEqualTo(-1);
      assertThat(iter.next().key(BE, 0)).isEqualTo(2);
    }
  }

  @Test
  void findReturnsEntry() {
    try (Txn txn = env.txnRead()) {
      final Entry e = dbi.find(txn, bb(2));
      assertThat(e).isNotNull();
      assertThat(e.keySize()).isEqualTo(4);
      assertThat(e.key(BE, 0)).isEqualTo(2);
      assertThat(e.valSize()).isEqualTo(12);
      assertThat(e.val(JAVA_LONG_UNALIGNED, 0)).isEqualTo(2_000_000_000_000L);
      assertThat(e.val(JAVA_INT_UNALIGNED, 8)).isEqualTo(-2);
      final byte[] val = new byte[12];
      e.copyVal(val, 0);
      assertThat(dbi.find(txn, bb(4))).isNull();
      // The same holder for every call through the transaction
      assertThat(dbi.find(txn, bb(3))).isSameAs(e);
      assertThat(e.val(JAVA_INT_UNALIGNED, 8)).isEqualTo(-3);
      assertThat(MemorySegment.ofArray(val).mismatch(TestUtils.get(dbi, txn, bb(2)))).isEqualTo(-1);
    }
  }

  @Test
  void findKeyIsCallersKey() {
    try (Txn txn = env.txnRead()) {
      final MemorySegment key = bb(2);
      assertThat(dbi.find(txn, key).key().address()).isEqualTo(key.address());
    }
  }

  @Test
  void newTxnReadsNothingBeforeACall() {
    try (Txn txn = env.txnRead()) {
      assertThat(dbi.find(txn, bb(2))).isNotNull();
    }
    // The next transaction takes the same block back from the pool
    try (Txn txn = env.txnRead()) {
      assertThat(txn.found().keySize()).isZero();
      assertThat(txn.found().valSize()).isZero();
    }
  }

  @Test
  void statKeepsFoundValue() {
    try (Txn txn = env.txnRead()) {
      final Entry e = dbi.find(txn, bb(2));
      assertThat(dbi.stat(txn).entries).isEqualTo(3);
      assertThat(e.valSize()).isEqualTo(12);
      assertThat(e.val(JAVA_INT_UNALIGNED, 8)).isEqualTo(-2);
      assertThat(e.key(BE, 0)).isEqualTo(2);
    }
  }

  @Test
  void closedCursorRefusesReadsWhenChecking() {
    try (Txn txn = env.txnRead()) {
      final Cursor c = dbi.openCursor(txn);
      assertThat(c.first()).isTrue();
      c.close();
      if (Env.SHOULD_CHECK) {
        assertThatThrownBy(c::keySize).isInstanceOf(Cursor.ClosedException.class);
        assertThatThrownBy(() -> c.val(BE, 0)).isInstanceOf(Cursor.ClosedException.class);
      }
    }
  }

  @Test
  void forEachPassesEntry() {
    final long[] sum = new long[1];
    try (Txn txn = env.txnRead()) {
      dbi.forEach(txn, e -> sum[0] += e.key(BE, 0) * 100L + e.val(JAVA_INT_UNALIGNED, 8));
    }
    assertThat(sum[0]).isEqualTo(100 - 1 + 200 - 2 + 300 - 3);
  }

  @Test
  void entriesReadAlike() {
    try (Txn txn = env.txnRead();
        Cursor c = dbi.openCursor(txn);
        CursorIterable it = dbi.iterate(txn)) {
      assertThat(c.first()).isTrue();
      final CursorIterable.KeyVal kv = it.iterator().next();
      final Entry found = dbi.find(txn, bb(1));
      for (final Entry e : new Entry[] {c, kv, found}) {
        assertThat(e.key(BE, 0)).isEqualTo(1);
        assertThat(e.val(JAVA_LONG_UNALIGNED, 0)).isEqualTo(1_000_000_000_000L);
        assertThat(e.val().byteSize()).isEqualTo(e.valSize());
      }
    }
  }

  @Test
  void readsEveryPrimitive() {
    final MemorySegment val = ARENA.allocate(24);
    val.set(ValueLayout.JAVA_CHAR_UNALIGNED, 0, 'x');
    val.set(ValueLayout.JAVA_FLOAT_UNALIGNED, 2, 1.5f);
    val.set(ValueLayout.JAVA_DOUBLE_UNALIGNED, 6, -2.25d);
    TestUtils.put(dbi, bb(9), val);
    try (Txn txn = env.txnRead()) {
      final Entry e = dbi.find(txn, bb(9));
      assertThat(e.val(ValueLayout.JAVA_CHAR_UNALIGNED, 0)).isEqualTo('x');
      assertThat(e.val(ValueLayout.JAVA_FLOAT_UNALIGNED, 2)).isEqualTo(1.5f);
      assertThat(e.val(ValueLayout.JAVA_DOUBLE_UNALIGNED, 6)).isEqualTo(-2.25d);
    }
  }

  @Test
  void copiesPartsAndComparesInPlace() {
    try (Txn txn = env.txnRead()) {
      final Entry e = dbi.find(txn, bb(2));
      final byte[] part = new byte[4];
      e.copyVal(8, part, 0, 4);
      assertThat(MemorySegment.ofArray(part).get(JAVA_INT_UNALIGNED, 0)).isEqualTo(-2);
      final MemorySegment seg = ARENA.allocate(6);
      e.copyKey(2, seg, 1, 2);
      assertThat(seg.get(JAVA_BYTE, 2)).isEqualTo((byte) 2);
      assertThat(e.keyMismatch(bb(2))).isEqualTo(-1);
      assertThat(e.keyMismatch(bb(3))).isEqualTo(3);
      assertThat(e.valMismatch(e.val())).isEqualTo(-1);
      if (Env.SHOULD_CHECK) {
        assertThatThrownBy(() -> e.copyVal(9, part, 0, 4))
            .isInstanceOf(IndexOutOfBoundsException.class);
      }
    }
  }

  @Test
  void reserveWritesInPlace() {
    final byte[] tail = {7, 8};
    try (Txn txn = env.txnWrite()) {
      final Reserved r =
          dbi.reserve(txn, bb(7), 32)
              .set(ValueLayout.JAVA_LONG_UNALIGNED, 0, 42L)
              .set(ValueLayout.JAVA_DOUBLE_UNALIGNED, 8, 0.5d)
              .set(ValueLayout.JAVA_CHAR_UNALIGNED, 16, 'q')
              .set(ValueLayout.JAVA_SHORT_UNALIGNED, 18, (short) 3)
              .set(BE, 20, 5)
              .set(ValueLayout.JAVA_FLOAT_UNALIGNED, 24, 2f)
              .set(JAVA_BYTE, 28, (byte) 6)
              .copyFrom(tail, 0, 30, 2);
      assertThat(r.size()).isEqualTo(32);
      assertThat(r.segment().byteSize()).isEqualTo(32);
      assertThat(dbi.reserve(txn, bb(8), 4)).isSameAs(r);
      r.copyFrom(bb(11), 0, 0, 4);
      if (Env.SHOULD_CHECK) {
        assertThatThrownBy(() -> r.set(BE, 1, 0)).isInstanceOf(IndexOutOfBoundsException.class);
      }
      txn.commit();
    }
    try (Txn txn = env.txnRead()) {
      final Entry e = dbi.find(txn, bb(7));
      assertThat(e.val(ValueLayout.JAVA_LONG_UNALIGNED, 0)).isEqualTo(42L);
      assertThat(e.val(ValueLayout.JAVA_DOUBLE_UNALIGNED, 8)).isEqualTo(0.5d);
      assertThat(e.val(ValueLayout.JAVA_CHAR_UNALIGNED, 16)).isEqualTo('q');
      assertThat(e.val(ValueLayout.JAVA_SHORT_UNALIGNED, 18)).isEqualTo((short) 3);
      assertThat(e.val(BE, 20)).isEqualTo(5);
      assertThat(e.val(ValueLayout.JAVA_FLOAT_UNALIGNED, 24)).isEqualTo(2f);
      assertThat(e.val(JAVA_BYTE, 28)).isEqualTo((byte) 6);
      assertThat(e.val(JAVA_BYTE, 31)).isEqualTo((byte) 8);
      assertThat(dbi.find(txn, bb(8)).val(BE, 0)).isEqualTo(11);
    }
  }

  @Test
  void inPlaceComparesMatchTheComparators() {
    final Random random = new Random(42);
    try (Arena arena = Arena.ofConfined()) {
      for (int i = 0; i < 2_000; i++) {
        final MemorySegment a = randomKey(arena, random);
        final MemorySegment b =
            random.nextInt(4) == 0 ? a.asSlice(0, a.byteSize() / 2) : randomKey(arena, random);
        assertThat(Integer.signum(Raw.compareLexicographically(a.address(), a.byteSize(), b)))
            .isEqualTo(Integer.signum(KeyComparators.compareLexicographically(a, b)));
        assertThat(Raw.startsWith(a.address(), a.byteSize(), b))
            .isEqualTo(KeyComparators.containsPrefix(a, b));
        final MemorySegment x = arena.allocate(8);
        final MemorySegment y = arena.allocate(8);
        x.set(JAVA_LONG_UNALIGNED, 0, random.nextLong());
        y.set(JAVA_LONG_UNALIGNED, 0, random.nextLong());
        assertThat(Integer.signum(Raw.compareAsIntegerKeys(x.address(), 8, y)))
            .isEqualTo(Integer.signum(KeyComparators.compareAsIntegerKeys(x, y)));
        assertThat(Integer.signum(Raw.compareAsIntegerKeys(x.address(), 4, y.asSlice(0, 4))))
            .isEqualTo(
                Integer.signum(
                    KeyComparators.compareAsIntegerKeys(x.asSlice(0, 4), y.asSlice(0, 4))));
      }
    }
  }

  private static MemorySegment randomKey(final Arena arena, final Random random) {
    final byte[] bytes = new byte[random.nextInt(5)];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) (random.nextInt(3) - 1);
    }
    return arena.allocate(bytes.length).copyFrom(MemorySegment.ofArray(bytes));
  }

  @Test
  void findThroughCursorsKeepsEachResult() {
    try (Txn txn = env.txnRead();
        Cursor a = dbi.openCursor(txn);
        Cursor b = dbi.openCursor(txn)) {
      final Entry first = dbi.find(txn, bb(1), a);
      final Entry second = dbi.find(txn, bb(3), b);
      assertThat(first).isSameAs(a);
      assertThat(second).isSameAs(b);
      assertThat(first.val(JAVA_INT_UNALIGNED, 8)).isEqualTo(-1);
      assertThat(second.val(JAVA_INT_UNALIGNED, 8)).isEqualTo(-3);
      // A miss through a cursor ends what it found before: the entry is the cursor
      assertThat(dbi.find(txn, bb(9), a)).isNull();
      assertThat(first.key(BE, 0)).isEqualTo(9);
    }
  }

  @Test
  void findRefusesAnotherDatabasesCursorWhenChecking() {
    final Dbi other =
        env.createDbi().setDbName("other").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    try (Txn txn = env.txnRead();
        Cursor c = other.openCursor(txn)) {
      if (Env.SHOULD_CHECK) {
        assertThatThrownBy(() -> dbi.find(txn, bb(1), c))
            .isInstanceOf(IllegalArgumentException.class);
      }
    }
    try (Txn txn = env.txnRead();
        Txn txn2 = env.txnWrite();
        Cursor c = dbi.openCursor(txn2)) {
      if (Env.SHOULD_CHECK) {
        assertThatThrownBy(() -> dbi.find(txn, bb(1), c))
            .isInstanceOf(IllegalArgumentException.class);
      }
    }
  }
}
