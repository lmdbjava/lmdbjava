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

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteOrder;
import java.util.Iterator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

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
      dbi.put(bb(k), val);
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
      assertThat(MemorySegment.ofArray(val).mismatch(dbi.get(txn, bb(2)))).isEqualTo(-1);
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
      assertThat(txn.key().byteSize()).isZero();
      assertThat(txn.val().byteSize()).isZero();
    }
  }

  @Test
  void statKeepsFoundValue() {
    try (Txn txn = env.txnRead()) {
      final Entry e = dbi.find(txn, bb(2));
      assertThat(dbi.stat(txn).entries).isEqualTo(3);
      assertThat(e.valSize()).isEqualTo(12);
      assertThat(e.val(JAVA_INT_UNALIGNED, 8)).isEqualTo(-2);
      assertThat(getInt(txn.key())).isEqualTo(2);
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
}
