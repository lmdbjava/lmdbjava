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

import static java.lang.Long.BYTES;
import static java.lang.Long.MIN_VALUE;
import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.nio.ByteOrder.BIG_ENDIAN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;
import static org.lmdbjava2.DbiFlags.MDB_DUPFIXED;
import static org.lmdbjava2.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava2.Env.create;
import static org.lmdbjava2.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava2.PutFlags.MDB_APPENDDUP;
import static org.lmdbjava2.PutFlags.MDB_MULTIPLE;
import static org.lmdbjava2.PutFlags.MDB_NODUPDATA;
import static org.lmdbjava2.PutFlags.MDB_NOOVERWRITE;
import static org.lmdbjava2.PutFlags.MDB_RESERVE;
import static org.lmdbjava2.SeekOp.MDB_FIRST;
import static org.lmdbjava2.SeekOp.MDB_GET_BOTH;
import static org.lmdbjava2.SeekOp.MDB_LAST;
import static org.lmdbjava2.SeekOp.MDB_NEXT;
import static org.lmdbjava2.TestUtils.ARENA;
import static org.lmdbjava2.TestUtils.DB_1;
import static org.lmdbjava2.TestUtils.bb;
import static org.lmdbjava2.TestUtils.getInt;
import static org.lmdbjava2.TestUtils.getLong;

import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.lmdbjava2.Cursor.ClosedException;
import org.lmdbjava2.Env.AlreadyClosedException;
import org.lmdbjava2.Txn.ReadOnlyRequiredException;

/** Test {@link Cursor}. */
public final class CursorTest {

  private Env env;
  private TempDir tempDir;

  @BeforeEach
  void beforeEach() {
    tempDir = new TempDir();
    Path file = tempDir.createTempFile();
    env =
        create(ARENA)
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
  void readOnlyCursorCloseAfterTxnClosedThrowsOnce() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    final Txn txn = env.txnRead();
    final Cursor cursor = db.openCursor(txn);
    cursor.first();
    txn.close();
    assertThatThrownBy(cursor::close).isInstanceOf(Cursor.TxnEndedException.class);
    // The cursor is closed and its slots are back, so a second close does nothing
    assertThatCode(cursor::close).doesNotThrowAnyException();
    assertThatThrownBy(cursor::first).isInstanceOf(ClosedException.class);
  }

  @Test
  void readOnlyCursorCloseAfterTxnCommittedThrows() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    try (Txn txn = env.txnRead()) {
      final Cursor cursor = db.openCursor(txn);
      txn.commit();
      assertThatThrownBy(cursor::close).isInstanceOf(Cursor.TxnEndedException.class);
    }
  }

  @Test
  void readOnlyCursorClosesWhileTxnReset() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    try (Txn txn = env.txnRead()) {
      final Cursor cursor = db.openCursor(txn);
      txn.reset();
      assertThatCode(cursor::close).doesNotThrowAnyException();
    }
  }

  @Test
  void iterableClosedAfterReadTxnThrowsAndReleasesEverything() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    final Txn txn = env.txnRead();
    final CursorIterable iterable = db.iterate(txn);
    txn.close();
    assertThatThrownBy(iterable::close).isInstanceOf(Cursor.TxnEndedException.class);
    assertThatCode(iterable::close).doesNotThrowAnyException();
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
      assertThatThrownBy(() -> c.putMultiple(bb(1), bb(2), Integer.BYTES, 1))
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
  void closeAfterTxnEndedAndEnvClosedIsQuiet() {
    // LMDB freed the write cursor with its transaction, so closing it touches nothing native
    assertThatCode(
            () -> {
              doEnvClosedTest(null, Cursor::close);
            })
        .doesNotThrowAnyException();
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
      if (Env.SHOULD_CHECK) {
        assertThatThrownBy(() -> c.put(bb(2), bb(2), (PutFlags) null))
            .isInstanceOf(NullPointerException.class);
      }
      assertThat(c.put(bb(2), bb(2))).isTrue();

      final Stat stat = db.stat(txn);
      assertThat(stat.entries).isEqualTo(2);
    }
  }

  @Test
  void cursorClosesQuietlyAfterTransactionCommitted() {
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
      if (Env.SHOULD_CHECK) {
        assertThatThrownBy(() -> c.delete((PutFlagSet) null))
            .isInstanceOf(NullPointerException.class);
      }
      c.delete(PutFlagSet.EMPTY);
      assertThat(c.seek(MDB_FIRST)).isTrue();
      assertThat(getInt(c.key())).isEqualTo(3);
      assertThat(getInt(c.val())).isEqualTo(4);
      c.delete(PutFlagSet.EMPTY);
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

    final MemorySegment values = ARENA.allocate(Integer.BYTES * elemCount);
    for (int i = 1; i <= elemCount; i++) {
      values.set(JAVA_INT_UNALIGNED.withOrder(BIG_ENDIAN), (i - 1L) * Integer.BYTES, i);
    }

    final int key = 100;
    final MemorySegment k = bb(key);
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      assertThat(c.putMultiple(k, values, Integer.BYTES, elemCount)).isEqualTo(elemCount);
      assertThat(c.count()).isEqualTo((long) elemCount);
      if (Env.SHOULD_CHECK) {
        assertThatThrownBy(() -> c.putMultiple(k, values, Integer.BYTES, elemCount, null))
            .isInstanceOf(NullPointerException.class);
      }
      assertThat(c.putMultiple(k, values, Integer.BYTES, elemCount, PutFlagSet.EMPTY))
          .isEqualTo(elemCount);
      assertThat(c.count()).isEqualTo((long) elemCount);
    }
  }

  @Test
  void putMultipleRejectsValuesTooShortForTheCount() {
    final Dbi db =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT, MDB_DUPFIXED)
            .open();
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      if (Env.SHOULD_CHECK) {
        assertThatThrownBy(() -> c.putMultiple(bb(100), bb(1), Integer.BYTES, 2))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> c.putMultiple(bb(100), bb(1), 0, 1))
            .isInstanceOf(IllegalArgumentException.class);
      }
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

    // Renewing after the first transaction ended is safe, but the close must come before the end
    try (Txn txn = env.txnRead()) {
      c.renew(txn);
      c.close();
      txn.commit();
    }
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
      assertThat(c.reserve(bb(5), BYTES, PutFlagSet.EMPTY).size()).isEqualTo(BYTES);
    }
  }

  @Test
  void reserve() {
    final Dbi db =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    final MemorySegment key = bb(5);
    try (Txn txn = env.txnWrite()) {
      assertThat(TestUtils.get(db, txn, key)).isNull();
      try (Cursor c = db.openCursor(txn)) {
        final Reserved val = c.reserve(key, BYTES * 2);
        assertThat(TestUtils.get(db, txn, key)).isNotNull();
        val.set(JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN), 0, MIN_VALUE);
      }
      txn.commit();
    }
    try (Txn txn = env.txnWrite()) {
      final MemorySegment val = TestUtils.get(db, txn, key);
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

    TestUtils.put(db, bb(1), bb(10));
    TestUtils.put(db, bb(2), bb(20));
    TestUtils.put(db, bb(2), bb(30));
    TestUtils.put(db, bb(4), bb(40));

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
