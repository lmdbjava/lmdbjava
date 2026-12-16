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

import static java.lang.Long.BYTES;
import static java.lang.Long.MIN_VALUE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_DUPFIXED;
import static org.lmdbjava.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava.Env.create;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.PutFlags.MDB_APPENDDUP;
import static org.lmdbjava.PutFlags.MDB_MULTIPLE;
import static org.lmdbjava.PutFlags.MDB_NODUPDATA;
import static org.lmdbjava.PutFlags.MDB_NOOVERWRITE;
import static org.lmdbjava.PutFlags.MDB_RESERVE;
import static org.lmdbjava.SeekOp.MDB_FIRST;
import static org.lmdbjava.SeekOp.MDB_GET_BOTH;
import static org.lmdbjava.SeekOp.MDB_LAST;
import static org.lmdbjava.SeekOp.MDB_NEXT;
import static org.lmdbjava.TestUtils.DB_1;
import static org.lmdbjava.TestUtils.INT_BE;
import static org.lmdbjava.TestUtils.LONG_BE;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.getInt;
import static org.lmdbjava.TestUtils.getLong;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.lmdbjava.Cursor.ClosedException;
import org.lmdbjava.Cursor.RenewRequiredException;
import org.lmdbjava.Env.AlreadyClosedException;
import org.lmdbjava.Txn.ReadOnlyRequiredException;

/** Test {@link Cursor}. */
public final class CursorTest {

  private Env env;
  private TempDir tempDir;

  @BeforeEach
  void beforeEach() {
    tempDir = new TempDir();
    Path file = tempDir.createTempFile();
    env =
        create()
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxReaders(1)
            .setMaxDbs(1)
            .setEnvFlags(MDB_NOSUBDIR)
            .open(file);
  }

  @AfterEach
  void afterEach() {
    env.close();
    tempDir.cleanup();
  }

  @Test
  void heapKeyNotAliasedByKey() {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT)
            .open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      assertThat(c.put(heapKey(1), bb(10))).isTrue();
      final MemorySegment put = c.key();
      assertThat(c.get(heapKey(1), GetOp.MDB_SET)).isTrue();
      final MemorySegment set = c.key();
      assertThat(c.get(heapKey(1), bb(10), MDB_GET_BOTH)).isTrue();
      final MemorySegment both = c.key();
      assertThat(c.put(heapKey(2), bb(20))).isTrue();
      assertThat(getInt(put)).isEqualTo(1);
      assertThat(getInt(set)).isEqualTo(1);
      assertThat(getInt(both)).isEqualTo(1);
      assertThat(put.isNative()).isTrue();
    }
  }

  private static MemorySegment heapKey(final int value) {
    final MemorySegment key = MemorySegment.ofArray(new byte[Integer.BYTES]);
    key.set(INT_BE, 0, value);
    return key;
  }

  @Test
  void keyAndValDeniedAfterClose() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    db.put(bb(1), bb(10));
    db.put(bb(2), bb(20));
    try (Txn txn = env.txnWrite()) {
      final Cursor closed = db.openCursor(txn);
      assertThat(closed.first()).isTrue();
      closed.close();
      try (Cursor open = db.openCursor(txn)) {
        assertThat(open.last()).isTrue();
        assertThatThrownBy(closed::key).isInstanceOf(ClosedException.class);
        assertThatThrownBy(closed::val).isInstanceOf(ClosedException.class);
      }
    }
  }

  @Test
  void iteratedEntryDeniedAfterIterableClosed() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    db.put(bb(1), bb(10));
    db.put(bb(2), bb(20));
    try (Txn txn = env.txnWrite()) {
      final CursorIterable.KeyVal entry;
      try (CursorIterable iterable = db.iterate(txn)) {
        entry = iterable.iterator().next();
      }
      try (Cursor open = db.openCursor(txn)) {
        assertThat(open.last()).isTrue();
        assertThatThrownBy(entry::key).isInstanceOf(ClosedException.class);
        assertThatThrownBy(entry::val).isInstanceOf(ClosedException.class);
      }
    }
  }

  @Test
  void readOnlyCursorClosesAfterEnvClosed() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    db.put(bb(1), bb(10));
    final Txn txn = env.txnRead();
    final Cursor cursor = db.openCursor(txn);
    // Positioned, as LMDB 1.x then reads the freed transaction if the cursor is freed after it
    assertThat(cursor.first()).isTrue();
    txn.close();
    env.close();
    cursor.close();
  }

  @Test
  void readOnlyCursorRenewedAfterItsTxnClosed() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    db.put(bb(1), bb(10));
    final Cursor cursor;
    try (Txn txn = env.txnRead()) {
      cursor = db.openCursor(txn);
      assertThat(cursor.first()).isTrue();
    }
    db.put(bb(2), bb(20));
    try (Txn txn = env.txnRead()) {
      cursor.renew(txn);
      assertThat(cursor.last()).isTrue();
      assertThat(getInt(cursor.val())).isEqualTo(20);
    }
    cursor.close();
  }

  @Test
  void closedCursorRejectsSubsequentGets() {
    assertThatThrownBy(
            () -> {
              final Dbi db =
                  env.createDbi()
                      .setDbName(DB_1)
                      .withDefaultComparator()
                      .setDbiFlags(MDB_CREATE)
                      .open();
              try (Txn txn = env.txnWrite()) {
                final Cursor c = db.openCursor(txn);
                c.close();
                c.seek(MDB_FIRST);
              }
            })
        .isInstanceOf(ClosedException.class);
  }

  @Test
  void closedCursorRejectsPutMultiple() {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT, MDB_DUPFIXED)
            .open();
    try (Txn txn = env.txnWrite()) {
      final Cursor c = db.openCursor(txn);
      c.close();
      assertThatThrownBy(() -> c.putMultiple(bb(1), bb(2), 1, MDB_MULTIPLE))
          .isInstanceOf(ClosedException.class);
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = SeekOp.class,
      names = {"MDB_GET_BOTH", "MDB_GET_BOTH_RANGE"})
  void seekRejectsOpsNeedingKeyAndValue(final SeekOp op) {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT)
            .open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      c.put(bb(1), bb(2));
      assertThatThrownBy(() -> c.seek(op)).isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  void putRejectsMdbMultiple() {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT, MDB_DUPFIXED)
            .open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      assertThatThrownBy(() -> c.put(bb(1), bb(2), PutFlagSet.of(MDB_MULTIPLE)))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  void putRejectsMdbReserve() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      assertThatThrownBy(() -> c.put(bb(1), bb(2), PutFlagSet.of(MDB_RESERVE)))
          .isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> db.put(txn, bb(1), bb(2), PutFlagSet.of(MDB_RESERVE)))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  void closedEnvRejectsSeekFirstCall() {
    assertThatThrownBy(
            () -> {
              doEnvClosedTest(null, c -> c.seek(MDB_FIRST));
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void closedEnvRejectsSeekLastCall() {
    assertThatThrownBy(
            () -> {
              doEnvClosedTest(null, c -> c.seek(MDB_LAST));
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void closedEnvRejectsSeekNextCall() {
    assertThatThrownBy(
            () -> {
              doEnvClosedTest(null, c -> c.seek(MDB_NEXT));
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void closedEnvRejectsCloseCall() {
    assertThatThrownBy(
            () -> {
              doEnvClosedTest(null, Cursor::close);
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void closedEnvRejectsFirstCall() {
    assertThatThrownBy(
            () -> {
              doEnvClosedTest(null, Cursor::first);
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void closedEnvRejectsLastCall() {
    assertThatThrownBy(
            () -> {
              doEnvClosedTest(null, Cursor::last);
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void closedEnvRejectsPrevCall() {
    assertThatThrownBy(
            () -> {
              doEnvClosedTest(
                  c -> {
                    c.first();
                    assertThat(getInt(c.key())).isEqualTo(1);
                    assertThat(getInt(c.val())).isEqualTo(10);
                    c.next();
                  },
                  Cursor::prev);
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void closedEnvRejectsDeleteCall() {
    assertThatThrownBy(
            () -> {
              doEnvClosedTest(
                  c -> {
                    c.first();
                    assertThat(getInt(c.key())).isEqualTo(1);
                    assertThat(getInt(c.val())).isEqualTo(10);
                  },
                  Cursor::delete);
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void countWithDupsort() {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT)
            .open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      c.put(bb(1), bb(2), MDB_APPENDDUP);
      assertThat(c.count()).isEqualTo(1L);
      c.put(bb(1), bb(4), MDB_APPENDDUP);
      c.put(bb(1), bb(6), MDB_APPENDDUP);
      assertThat(c.count()).isEqualTo(3L);
      c.put(bb(2), bb(1), MDB_APPENDDUP);
      c.put(bb(2), bb(2), MDB_APPENDDUP);
      assertThat(c.count()).isEqualTo(2L);
    }
  }

  @Test
  void countWithoutDupsort() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      assertThat(c.put(bb(1), bb(2), MDB_NOOVERWRITE)).isTrue();
      assertThat(c.put(bb(1), bb(4))).isTrue();
      assertThat(c.put(bb(1), bb(6), PutFlagSet.EMPTY)).isTrue();
      assertThat(c.put(bb(1), bb(8), MDB_NOOVERWRITE)).isFalse();
      assertThat(c.put(bb(2), bb(1), MDB_NOOVERWRITE)).isTrue();
      assertThat(c.put(bb(2), bb(2))).isTrue();
      assertThat(c.put(bb(2), bb(2), (PutFlags) null)).isTrue();
      assertThat(c.put(bb(2), bb(2))).isTrue();

      final Stat stat = db.stat(txn);
      assertThat(stat.entries()).isEqualTo(2);
    }
  }

  @Test
  void cursorClosesAfterTransactionCommitted() {
    assertThatCode(
            () -> {
              final Dbi db =
                  env.createDbi()
                      .setDbName(DB_1)
                      .withDefaultComparator()
                      .setDbiFlags(MDB_CREATE, MDB_DUPSORT)
                      .open();
              try (Txn txn = env.txnWrite()) {
                try (Cursor c = db.openCursor(txn); ) {
                  c.put(bb(1), bb(2), MDB_APPENDDUP);
                  assertThat(c.count()).isEqualTo(1L);
                  c.put(bb(1), bb(4), MDB_APPENDDUP);
                  assertThat(c.count()).isEqualTo(2L);
                  txn.commit();
                }
              }
            })
        .doesNotThrowAnyException();
  }

  @Test
  void cursorClosesAfterTransactionAborted() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    try (Txn txn = env.txnWrite()) {
      final Cursor c = db.openCursor(txn);
      c.put(bb(1), bb(2));
      txn.abort();
      assertThatCode(c::close).doesNotThrowAnyException();
    }
  }

  @Test
  void cursorFirstLastNextPrev() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      c.put(bb(1), bb(2), MDB_NOOVERWRITE);
      c.put(bb(3), bb(4));
      c.put(bb(5), bb(6));
      c.put(bb(7), bb(8));

      assertThat(c.first()).isTrue();
      assertThat(getInt(c.key())).isEqualTo(1);
      assertThat(getInt(c.val())).isEqualTo(2);

      assertThat(c.last()).isTrue();
      assertThat(getInt(c.key())).isEqualTo(7);
      assertThat(getInt(c.val())).isEqualTo(8);

      assertThat(c.prev()).isTrue();
      assertThat(getInt(c.key())).isEqualTo(5);
      assertThat(getInt(c.val())).isEqualTo(6);

      assertThat(c.first()).isTrue();
      assertThat(c.next()).isTrue();
      assertThat(getInt(c.key())).isEqualTo(3);
      assertThat(getInt(c.val())).isEqualTo(4);
    }
  }

  @Test
  void delete() {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT)
            .open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      c.put(bb(1), bb(2), MDB_NOOVERWRITE);
      c.put(bb(3), bb(4));
      assertThat(c.seek(MDB_FIRST)).isTrue();
      assertThat(getInt(c.key())).isEqualTo(1);
      assertThat(getInt(c.val())).isEqualTo(2);
      c.delete();
      assertThat(c.seek(MDB_FIRST)).isTrue();
      assertThat(getInt(c.key())).isEqualTo(3);
      assertThat(getInt(c.val())).isEqualTo(4);
      c.delete();
      assertThat(c.seek(MDB_FIRST)).isFalse();
    }
  }

  @Test
  void delete2() {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT)
            .open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      c.put(bb(1), bb(2), MDB_NOOVERWRITE);
      c.put(bb(3), bb(4));
      assertThat(c.seek(MDB_FIRST)).isTrue();
      assertThat(getInt(c.key())).isEqualTo(1);
      assertThat(getInt(c.val())).isEqualTo(2);
      c.delete(PutFlags.EMPTY);
      assertThat(c.seek(MDB_FIRST)).isTrue();
      assertThat(getInt(c.key())).isEqualTo(3);
      assertThat(getInt(c.val())).isEqualTo(4);
      c.delete(PutFlags.EMPTY);
      assertThat(c.seek(MDB_FIRST)).isFalse();
    }
  }

  @Test
  void delete3() {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT)
            .open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      c.put(bb(1), bb(2), MDB_NOOVERWRITE);
      c.put(bb(3), bb(4));
      assertThat(c.seek(MDB_FIRST)).isTrue();
      assertThat(getInt(c.key())).isEqualTo(1);
      assertThat(getInt(c.val())).isEqualTo(2);
      c.delete((PutFlagSet) null);
      assertThat(c.seek(MDB_FIRST)).isTrue();
      assertThat(getInt(c.key())).isEqualTo(3);
      assertThat(getInt(c.val())).isEqualTo(4);
      c.delete((PutFlagSet) null);
      assertThat(c.seek(MDB_FIRST)).isFalse();
    }
  }

  @Test
  void getKeyVal() {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT)
            .open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      c.put(bb(1), bb(2), MDB_APPENDDUP);
      c.put(bb(1), bb(4), MDB_APPENDDUP);
      c.put(bb(1), bb(6), MDB_APPENDDUP);
      c.put(bb(2), bb(1), MDB_APPENDDUP);
      c.put(bb(2), bb(2), MDB_APPENDDUP);
      c.put(bb(2), bb(3), MDB_APPENDDUP);
      c.put(bb(2), bb(4), MDB_APPENDDUP);
      assertThat(c.get(bb(1), bb(2), MDB_GET_BOTH)).isTrue();
      assertThat(c.count()).isEqualTo(3L);
      assertThat(c.get(bb(1), bb(3), MDB_GET_BOTH)).isFalse();
      assertThat(c.get(bb(2), bb(1), MDB_GET_BOTH)).isTrue();
      assertThat(c.count()).isEqualTo(4L);
      assertThat(c.get(bb(2), bb(0), MDB_GET_BOTH)).isFalse();
    }
  }

  @Test
  void putMultiple() {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT, MDB_DUPFIXED)
            .open();
    final int elemCount = 20;

    final MemorySegment values = Arena.ofAuto().allocate(Integer.BYTES * elemCount);
    for (int i = 1; i <= elemCount; i++) {
      values.set(INT_BE, (i - 1) * Integer.BYTES, i);
    }

    final int key = 100;
    final MemorySegment k = bb(key);
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      c.putMultiple(k, values, elemCount, MDB_MULTIPLE);
      assertThat(c.count()).isEqualTo((long) elemCount);
    }
  }

  @Test
  void putMultipleRejectsUnevenElements() {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT, MDB_DUPFIXED)
            .open();
    final MemorySegment values = Arena.ofAuto().allocate(10);
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      assertThatThrownBy(() -> c.putMultiple(bb(100), values, 3))
          .isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> c.putMultiple(bb(100), values, 0))
          .isInstanceOf(IllegalArgumentException.class);
      assertThat(c.get(bb(100), GetOp.MDB_SET)).isFalse();
    }
  }

  @Test
  void putMultipleWithoutFlags() {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT, MDB_DUPFIXED)
            .open();
    final MemorySegment values = Arena.ofAuto().allocate(Integer.BYTES * 3);
    for (int i = 0; i < 3; i++) {
      values.set(INT_BE, i * Integer.BYTES, i + 1);
    }
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      c.putMultiple(bb(100), values, 3);
      assertThat(c.count()).isEqualTo(3L);
    }
  }

  @Test
  void putMultipleWithoutMdbMultipleFlag2() {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT)
            .open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      assertThatThrownBy(
              () -> {
                c.putMultiple(bb(100), bb(1), 1, PutFlags.EMPTY);
              })
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  void putMultipleWithoutMdbMultipleFlag3() {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT)
            .open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      assertThatThrownBy(
              () -> {
                c.putMultiple(bb(100), bb(1), 1, (PutFlags) null);
              })
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  void renewTxRo() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();

    final Cursor c;
    try (Txn txn = env.txnRead()) {
      c = db.openCursor(txn);
      txn.commit();
    }

    try (Txn txn = env.txnRead()) {
      c.renew(txn);
      txn.commit();
    }

    c.close();
  }

  @Test
  void renewTxRw() {
    assertThatThrownBy(
            () -> {
              final Dbi db =
                  env.createDbi()
                      .setDbName(DB_1)
                      .withDefaultComparator()
                      .setDbiFlags(MDB_CREATE)
                      .open();
              try (Txn txn = env.txnWrite()) {
                assertThat(txn.isReadOnly()).isFalse();

                try (Cursor c = db.openCursor(txn)) {
                  c.renew(txn);
                }
              }
            })
        .isInstanceOf(ReadOnlyRequiredException.class);
  }

  @Test
  void cursorMustBeRenewedAfterItsTxnIsReset() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    db.put(bb(1), bb(10));
    db.put(bb(2), bb(20));
    try (Txn txn = env.txnRead();
        Cursor c = db.openCursor(txn)) {
      assertThat(c.first()).isTrue();
      txn.reset();
      txn.renew();
      assertThatThrownBy(c::next).isInstanceOf(RenewRequiredException.class);
      assertThat(c.key().byteSize()).isZero();
      assertThat(c.val().byteSize()).isZero();
      c.renew(txn);
      assertThat(c.last()).isTrue();
      assertThat(getInt(c.key())).isEqualTo(2);
    }
  }

  @Test
  void iteratorThrowsAfterItsTxnIsReset() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    db.put(bb(1), bb(10));
    db.put(bb(2), bb(20));
    try (Txn txn = env.txnRead();
        CursorIterable it = db.iterate(txn)) {
      final Iterator<CursorIterable.KeyVal> i = it.iterator();
      assertThat(getInt(i.next().key())).isEqualTo(1);
      txn.reset();
      txn.renew();
      assertThatThrownBy(i::hasNext).isInstanceOf(RenewRequiredException.class);
    }
  }

  @Test
  void repeatedCloseCausesNotError() {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT)
            .open();
    try (Txn txn = env.txnWrite()) {
      final Cursor c = db.openCursor(txn);
      c.close();
      c.close();
    }
  }

  @Test
  void reserveWithNullFlags() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      assertThat(c.reserve(bb(5), BYTES, (PutFlags) null).byteSize()).isEqualTo(BYTES);
    }
  }

  @Test
  void reserve() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    final MemorySegment key = bb(5);
    try (Txn txn = env.txnWrite()) {
      assertThat(db.get(txn, key)).isNull();
      try (Cursor c = db.openCursor(txn)) {
        final MemorySegment val = c.reserve(key, BYTES * 2);
        assertThat(db.get(txn, key)).isNotNull();
        val.set(LONG_BE, 0, MIN_VALUE);
      }
      txn.commit();
    }
    try (Txn txn = env.txnWrite()) {
      final MemorySegment val = db.get(txn, key);
      assertThat(val.byteSize()).isEqualTo(BYTES * 2);
      assertThat(getLong(val)).isEqualTo(MIN_VALUE);
    }
  }

  @Test
  void returnValueForNoDupData() {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT)
            .open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      // ok
      assertThat(c.put(bb(5), bb(6), MDB_NODUPDATA)).isTrue();
      assertThat(c.put(bb(5), bb(7), MDB_NODUPDATA)).isTrue();
      assertThat(c.put(bb(5), bb(6), MDB_NODUPDATA)).isFalse();
    }
  }

  @Test
  void returnValueForNoOverwrite() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      // ok
      assertThat(c.put(bb(5), bb(6), MDB_NOOVERWRITE)).isTrue();
      // fails, but gets exist val
      assertThat(c.put(bb(5), bb(8), MDB_NOOVERWRITE)).isFalse();
      assertThat(getInt(c.val())).isEqualTo(6);
    }
  }

  @Test
  void testCursorByteBufferDuplicate() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    try (Txn txn = env.txnWrite()) {
      try (Cursor c = db.openCursor(txn)) {
        c.put(bb(1), bb(2));
        c.put(bb(3), bb(4));
      }
      txn.commit();
    }
    try (Txn txn = env.txnRead()) {
      try (Cursor c = db.openCursor(txn)) {
        c.first();
        final MemorySegment key1 = c.key();
        final MemorySegment val1 = c.val();

        c.last();
        final MemorySegment key2 = c.key();
        final MemorySegment val2 = c.val();

        assertThat(getInt(key1)).isEqualTo(1);
        assertThat(getInt(val1)).isEqualTo(2);

        assertThat(getInt(key2)).isEqualTo(3);
        assertThat(getInt(val2)).isEqualTo(4);
      }
    }
  }

  private void doEnvClosedTest(
      final Consumer<Cursor> workBeforeEnvClosed, final Consumer<Cursor> workAfterEnvClose) {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();

    db.put(bb(1), bb(10));
    db.put(bb(2), bb(20));
    db.put(bb(2), bb(30));
    db.put(bb(4), bb(40));

    try (Txn txn = env.txnWrite()) {
      try (Cursor c = db.openCursor(txn)) {

        if (workBeforeEnvClosed != null) {
          workBeforeEnvClosed.accept(c);
        }

        txn.abort();
        env.close();

        if (workAfterEnvClose != null) {
          workAfterEnvClose.accept(c);
        }
      }
    }
  }
}
