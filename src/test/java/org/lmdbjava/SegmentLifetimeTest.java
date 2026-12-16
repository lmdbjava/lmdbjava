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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.EnvFlags.MDB_NOTLS;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.getInt;

import java.lang.foreign.MemorySegment;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.lmdbjava.Txn.NotReadyException;

/** Tests a segment returned by a transaction cannot be read once the transaction ends. */
final class SegmentLifetimeTest {

  private TempDir tempDir;
  private Env env;
  private Dbi db;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    env = Env.create().setMapSize(1, ByteUnit.MEBIBYTES).setMaxDbs(1).open(tempDir.createTempDir());
    db = env.createDbi().setDbName("db").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    db.put(bb(1), bb(10));
  }

  @AfterEach
  void after() {
    env.close();
    tempDir.cleanup();
  }

  @Test
  void readableUntilClose() {
    final MemorySegment val;
    try (Txn txn = env.txnRead()) {
      val = db.get(txn, bb(1));
      assertThat(getInt(val)).isEqualTo(10);
    }
    assertThatThrownBy(() -> getInt(val)).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void unreadableAfterCommit() {
    final MemorySegment val;
    try (Txn txn = env.txnWrite()) {
      val = db.get(txn, bb(1));
      txn.commit();
    }
    assertThatThrownBy(() -> getInt(val)).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void unreadableAfterResetButRenewedTxnServesNewSegments() {
    try (Txn txn = env.txnRead()) {
      final MemorySegment before = db.get(txn, bb(1));
      txn.reset();
      assertThatThrownBy(() -> getInt(before)).isInstanceOf(IllegalStateException.class);
      txn.renew();
      assertThat(getInt(db.get(txn, bb(1)))).isEqualTo(10);
    }
  }

  @Test
  void cursorKeyUnreadableAfterClose() {
    final MemorySegment key;
    try (Txn txn = env.txnRead();
        Cursor c = db.openCursor(txn)) {
      assertThat(c.first()).isTrue();
      key = c.key();
    }
    assertThatThrownBy(() -> getInt(key)).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void cursorKeyAskedForAfterCloseIsUnreadable() {
    try (Cursor c = openCursorAndCloseTxn()) {
      assertThatThrownBy(() -> getInt(c.key())).isInstanceOf(IllegalStateException.class);
    }
  }

  @Test
  void txnValDeniedAfterReset() {
    try (Txn txn = env.txnRead()) {
      db.get(txn, bb(1));
      txn.reset();
      assertThatThrownBy(txn::val).isInstanceOf(NotReadyException.class);
    }
  }

  @Test
  void iteratorEntryUnreadableAfterClose() {
    final MemorySegment key;
    try (Txn txn = env.txnRead();
        CursorIterable it = db.iterate(txn)) {
      key = it.iterator().next().key();
    }
    assertThatThrownBy(() -> getInt(key)).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void childSegmentUnreadableAfterParentCommits() {
    final MemorySegment val;
    try (Txn parent = env.txnWrite()) {
      final Txn child = env.txn(parent);
      val = db.get(child, bb(1));
      parent.commit();
    }
    assertThatThrownBy(() -> getInt(val)).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void unreadableOnAnotherThreadWhileOpen() {
    try (Txn txn = env.txnRead()) {
      final MemorySegment val = db.get(txn, bb(1));
      assertThat(onAnotherThread(() -> getInt(val))).isInstanceOf(WrongThreadException.class);
      assertThat(getInt(val)).isEqualTo(10);
    }
  }

  @Test
  void closeOnAnotherThreadLeavesTxnOpen() {
    final Txn txn = env.txnRead();
    final MemorySegment val = db.get(txn, bb(1));
    assertThat(onAnotherThread(txn::close)).isInstanceOf(WrongThreadException.class);
    assertThat(getInt(val)).isEqualTo(10);
    txn.close();
  }

  @Test
  void commitOnAnotherThreadLeavesTxnOpen() {
    try (Txn txn = env.txnWrite()) {
      db.put(txn, bb(2), bb(20));
      assertThat(onAnotherThread(txn::commit)).isInstanceOf(WrongThreadException.class);
      txn.commit();
    }
    try (Txn txn = env.txnRead()) {
      assertThat(getInt(db.get(txn, bb(2)))).isEqualTo(20);
    }
  }

  @Test
  void readableAndClosableOnAnotherThreadWithNoTls() {
    try (Env notls =
        Env.create()
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .setEnvFlags(MDB_NOTLS)
            .open(tempDir.createTempDir())) {
      final Dbi dbi =
          notls.createDbi().setDbName("db").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
      dbi.put(bb(1), bb(10));
      final Txn txn = notls.txnRead();
      final MemorySegment val = dbi.get(txn, bb(1));
      assertThat(onAnotherThread(() -> assertThat(getInt(val)).isEqualTo(10))).isNull();
      assertThat(onAnotherThread(txn::close)).isNull();
    }
  }

  @Test
  void noTlsWriteSegmentsEndWithTheTransaction() {
    try (Env notls =
        Env.create()
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .setEnvFlags(MDB_NOTLS)
            .open(tempDir.createTempDir())) {
      final Dbi dbi =
          notls.createDbi().setDbName("db").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
      final MemorySegment val;
      try (Txn txn = notls.txnWrite()) {
        dbi.put(txn, bb(1), bb(10));
        // A dirty page, which LMDB frees when the transaction ends
        val = dbi.get(txn, bb(1));
        assertThat(getInt(val)).isEqualTo(10);
        txn.commit();
      }
      assertThatThrownBy(() -> getInt(val)).isInstanceOf(IllegalStateException.class);
    }
  }

  @Test
  void noTlsSegmentsEndWithTheMapNotTheTransaction() {
    try (Env notls =
        Env.create()
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .setEnvFlags(MDB_NOTLS)
            .open(tempDir.createTempDir())) {
      final Dbi dbi =
          notls.createDbi().setDbName("db").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
      dbi.put(bb(1), bb(10));
      final MemorySegment val;
      try (Txn txn = notls.txnRead()) {
        val = dbi.get(txn, bb(1));
      }
      // Shared by every NOTLS transaction, so still open, and still within the map
      assertThat(getInt(val)).isEqualTo(10);
      notls.setMapSize(2, ByteUnit.MEBIBYTES);
      assertThatThrownBy(() -> getInt(val)).isInstanceOf(IllegalStateException.class);
      final MemorySegment again;
      try (Txn txn = notls.txnRead()) {
        again = dbi.get(txn, bb(1));
      }
      notls.close();
      assertThatThrownBy(() -> getInt(again)).isInstanceOf(IllegalStateException.class);
    }
  }

  private Cursor openCursorAndCloseTxn() {
    try (Txn txn = env.txnRead()) {
      final Cursor c = db.openCursor(txn);
      assertThat(c.first()).isTrue();
      return c;
    }
  }

  private static Throwable onAnotherThread(final Runnable action) {
    final AtomicReference<Throwable> thrown = new AtomicReference<>();
    final Thread thread =
        new Thread(
            () -> {
              try {
                action.run();
              } catch (final Throwable t) {
                thrown.set(t);
              }
            });
    thread.start();
    try {
      thread.join();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
    return thrown.get();
  }
}
