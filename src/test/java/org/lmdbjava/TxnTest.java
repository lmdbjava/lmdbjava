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
import static org.lmdbjava.Env.builder;
import static org.lmdbjava.EnvFlags.MDB_NOLOCK;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.EnvFlags.MDB_NOTLS;
import static org.lmdbjava.EnvFlags.MDB_RDONLY_ENV;
import static org.lmdbjava.MemorySegmentKeyRange.closed;
import static org.lmdbjava.TestUtils.DB_1;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.getInt;
import static org.lmdbjava.TestUtils.getString;
import static org.lmdbjava.Txn.State.DONE;
import static org.lmdbjava.Txn.State.READY;
import static org.lmdbjava.Txn.State.RELEASED;
import static org.lmdbjava.Txn.State.RESET;
import static org.lmdbjava.TxnFlags.MDB_RDONLY_TXN;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.lmdbjava.Dbi.BadValueSizeException;
import org.lmdbjava.Env.AlreadyClosedException;
import org.lmdbjava.Env.EnvInUseException;
import org.lmdbjava.Txn.BadReaderLockException;
import org.lmdbjava.Txn.EnvIsReadOnlyException;
import org.lmdbjava.Txn.IncompatibleParentException;
import org.lmdbjava.Txn.NotReadyException;
import org.lmdbjava.Txn.NotResetException;
import org.lmdbjava.Txn.ReadOnlyRequiredException;
import org.lmdbjava.Txn.ReadWriteRequiredException;
import org.lmdbjava.Txn.ResetException;

/** Test {@link Txn}. */
public final class TxnTest {

  private Path file;
  private Env env;

  private TempDir tempDir;

  @BeforeEach
  void beforeEach() {
    tempDir = new TempDir();
    file = tempDir.createTempFile();
    env =
        builder()
            .mapSize(256, ByteUnit.KIBIBYTES)
            .maxReaders(1)
            .maxDbs(2)
            .flags(MDB_NOSUBDIR)
            .open(file);
  }

  @AfterEach
  void afterEach() {
    env.close();
    tempDir.cleanup();
  }

  @Test
  void noLockTxnEndsOnAnotherThread() throws Exception {
    try (Env noLock =
        builder()
            .mapSize(256, ByteUnit.KIBIBYTES)
            .maxDbs(1)
            .flags(MDB_NOSUBDIR, MDB_NOLOCK)
            .open(tempDir.createTempFile())) {
      final MemorySegmentDbi dbi =
          noLock.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();
      final Txn txn = noLock.txnWrite();
      dbi.put(txn, bb(1), bb(2));
      CompletableFuture.runAsync(
              () -> {
                txn.commit();
                txn.close();
              })
          .get();
      try (Txn read = noLock.txnRead()) {
        final MemorySegment found = dbi.get(read, bb(1));
        CompletableFuture.runAsync(() -> assertThat(getInt(found)).isEqualTo(2)).get();
        assertThat(CompletableFuture.supplyAsync(read::id).get()).isNotNegative();
      }
    }
  }

  @Test
  void keyUntouchedByTxnBeginAndCursorOpen() {
    final MemorySegmentDbi dbi =
        env.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();
    dbi.put(bb(1), bb(10));
    try (Txn txn = env.txnRead()) {
      assertThat(txn.key().byteSize()).isZero();
      dbi.get(txn, bb(1));
      try (Cursor cursor = dbi.openCursor(txn)) {
        assertThat(txn.key().byteSize()).isEqualTo(Integer.BYTES);
      }
    }
  }

  @Test
  void valClearedByReset() {
    final MemorySegmentDbi dbi =
        env.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();
    dbi.put(bb(1), bb(10));
    try (Txn txn = env.txnRead()) {
      dbi.get(txn, bb(1));
      txn.reset();
      txn.renew();
      assertThat(txn.key().byteSize()).isZero();
      assertThat(txn.val().byteSize()).isZero();
    }
  }

  @Test
  void keyAndValDeniedAfterClose() {
    final Txn txn = env.txnWrite();
    txn.commit();
    assertThatThrownBy(txn::key).isInstanceOf(NotReadyException.class);
    assertThatThrownBy(txn::val).isInstanceOf(NotReadyException.class);
  }

  @Test
  void largeKeysRejected() {
    assertThatThrownBy(
            () -> {
              final MemorySegmentDbi dbi =
                  env.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();
              dbi.put(Arena.ofAuto().allocate(env.maxKeySize() + 1), bb(2));
            })
        .isInstanceOf(BadValueSizeException.class);
  }

  @Test
  void rangeSearch() {
    final MemorySegmentDbi db =
        env.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();

    db.put(bb("cherry"), bb(1));
    db.put(bb("strawberry"), bb(3));
    db.put(bb("pineapple"), bb(2));

    try (Txn txn = env.txnRead()) {
      final MemorySegment start = bb("a");
      final MemorySegment end = bb("z");

      final List<String> keysFound = new ArrayList<>();
      try (MemorySegmentCursorIterable ckr = db.iterate(txn, closed(start, end))) {
        for (final MemorySegmentKeyVal kv : ckr) {
          keysFound.add(getString(kv.key()));
        }
      }

      assertThat(keysFound.size()).isEqualTo(3);
    }
  }

  @Test
  void readOnlyTxnAllowedInReadOnlyEnv() {
    env.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();
    try (Env roEnv = builder().maxReaders(1).flags(MDB_NOSUBDIR, MDB_RDONLY_ENV).open(file)) {
      try (Txn txn = roEnv.txnRead()) {
        assertThat(txn).isNotNull();
      }
    }
  }

  @Test
  void readWriteTxnDeniedInReadOnlyEnv() {
    assertThatThrownBy(
            () -> {
              env.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();
              env.close();
              try (Env roEnv =
                  builder().maxReaders(1).flags(MDB_NOSUBDIR, MDB_RDONLY_ENV).open(file)) {
                roEnv.txnWrite(); // error
              }
            })
        .isInstanceOf(EnvIsReadOnlyException.class);
  }

  @Test
  void testCheckNotCommitted() {
    assertThatThrownBy(
            () -> {
              try (Txn txn = env.txnRead()) {
                txn.commit();
                txn.checkReady();
              }
            })
        .isInstanceOf(NotReadyException.class);
  }

  @Test
  void testCheckReadOnly() {
    assertThatThrownBy(
            () -> {
              try (Txn txn = env.txnWrite()) {
                txn.checkReadOnly();
              }
            })
        .isInstanceOf(ReadOnlyRequiredException.class);
  }

  @Test
  void testCheckWritesAllowed() {
    assertThatThrownBy(
            () -> {
              try (Txn txn = env.txnRead()) {
                txn.checkWritesAllowed();
              }
            })
        .isInstanceOf(ReadWriteRequiredException.class);
  }

  @Test
  void testGetId() {
    final MemorySegmentDbi db =
        env.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();
    final AtomicLong txId1 = new AtomicLong();
    final AtomicLong txId2 = new AtomicLong();

    try (Txn tx1 = env.txnRead()) {
      txId1.set(tx1.id());
    }

    db.put(bb(1), bb(2));

    try (Txn tx2 = env.txnRead()) {
      txId2.set(tx2.id());
    }
    // should not see the same snapshot
    assertThat(txId1.get()).isNotEqualTo(txId2.get());
  }

  @Test
  void txCanCommitThenCloseWithoutError() {
    try (Txn txn = env.txnRead()) {
      assertThat(txn.getState()).isEqualTo(READY);
      txn.commit();
      assertThat(txn.getState()).isEqualTo(DONE);
    }
  }

  @Test
  void txCannotAbortIfAlreadyCommitted() {
    assertThatThrownBy(
            () -> {
              try (Txn txn = env.txnRead()) {
                assertThat(txn.getState()).isEqualTo(READY);
                txn.commit();
                assertThat(txn.getState()).isEqualTo(DONE);
                txn.abort();
              }
            })
        .isInstanceOf(NotReadyException.class);
  }

  @Test
  void txCannotCommitTwice() {
    assertThatThrownBy(
            () -> {
              try (Txn txn = env.txnRead()) {
                txn.commit();
                txn.commit(); // error
              }
            })
        .isInstanceOf(NotReadyException.class);
  }

  @Test
  void txConstructionDeniedIfEnvClosed() {
    assertThatThrownBy(
            () -> {
              env.close();
              env.txnRead();
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void txRenewDeniedIfEnvClosed() {
    assertThatThrownBy(
            () -> {
              final Txn txnRead = env.txnRead();
              txnRead.close();
              env.close();
              txnRead.renew();
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void txCloseAfterCommitAndEnvClosed() {
    final Txn txnRead = env.txnRead();
    txnRead.commit();
    env.close();
    txnRead.close();
  }

  @Test
  void txCloseAgainAfterEnvClosed() {
    final Txn txnRead = env.txnRead();
    txnRead.close();
    env.close();
    txnRead.close();
  }

  @Test
  void txCloseAfterResetFreesReaderSlot() {
    try (Env notls =
        builder()
            .mapSize(256, ByteUnit.KIBIBYTES)
            .maxReaders(1)
            .flags(MDB_NOSUBDIR, MDB_NOTLS)
            .open(tempDir.createTempFile())) {
      for (int i = 0; i < 3; i++) {
        final Txn txn = notls.txnRead();
        txn.reset();
        txn.close();
      }
    }
  }

  @Test
  void txCloseAfterAbortAndEnvClosed() {
    final Txn txnRead = env.txnRead();
    txnRead.abort();
    env.close();
    txnRead.close();
  }

  @Test
  void txCommitDeniedIfEnvClosed() {
    assertThatThrownBy(
            () -> {
              final Txn txnRead = env.txnRead();
              txnRead.abort();
              env.close();
              txnRead.commit();
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void txAbortDeniedIfEnvClosed() {
    assertThatThrownBy(
            () -> {
              final Txn txnRead = env.txnRead();
              txnRead.commit();
              env.close();
              txnRead.abort();
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void txResetDeniedIfEnvClosed() {
    assertThatThrownBy(
            () -> {
              final Txn txnRead = env.txnRead();
              txnRead.abort();
              env.close();
              txnRead.reset();
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  public void txParent() {
    try (Txn txRoot = env.txnWrite();
        Txn txChild = env.txn(txRoot)) {
      assertThat(txRoot.parent()).isNull();
      assertThat(txChild.parent()).isEqualTo(txRoot);
    }
  }

  @Test
  public void txParent2() {
    try (Txn txRoot = env.txnWrite();
        Txn txChild = env.txn(txRoot, (TxnFlags) null)) {
      assertThat(txChild.parent()).isEqualTo(txRoot);
      assertThat(txChild.isReadOnly()).isFalse();
    }
  }

  @Test
  public void txParent3() {
    try (Txn txRoot = env.txnWrite();
        Txn txChild = env.txn(txRoot, TxnFlagSet.empty())) {
      assertThat(txRoot.parent()).isNull();
      assertThat(txChild.parent()).isEqualTo(txRoot);
    }
  }

  @Test
  void txChildEndsWithParentAbort() {
    final MemorySegmentDbi db =
        env.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();
    try (Txn txRoot = env.txnWrite();
        Txn txChild = env.txn(txRoot)) {
      db.put(txChild, bb(1), bb(1));
      txRoot.abort();
      assertThat(txChild.getState()).isEqualTo(DONE);
    }
    try (Txn txn = env.txnRead()) {
      assertThat(db.get(txn, bb(1))).isNull();
    }
  }

  @Test
  void txChildEndsWithParentCommit() {
    final MemorySegmentDbi db =
        env.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();
    try (Txn txRoot = env.txnWrite();
        Txn txChild = env.txn(txRoot);
        Txn txGrandchild = env.txn(txChild)) {
      db.put(txGrandchild, bb(1), bb(1));
      txRoot.commit();
      assertThat(txChild.getState()).isEqualTo(DONE);
      assertThat(txGrandchild.getState()).isEqualTo(DONE);
    }
    try (Txn txn = env.txnRead()) {
      assertThat(db.get(txn, bb(1))).isNotNull();
    }
  }

  @Test
  void txParentDeniedIfEnvClosed() {
    assertThatThrownBy(
            () -> {
              try (Txn txRoot = env.txnWrite();
                  Txn txChild = env.txn(txRoot)) {
                env.close();
                assertThat(txChild.parent()).isEqualTo(txRoot);
              }
            })
        .isInstanceOf(EnvInUseException.class);
  }

  @Test
  void txParentDeniedIfParentCommitted() {
    try (Txn txRoot = env.txnWrite()) {
      txRoot.commit();
      try (Txn txLive = env.txnWrite()) {
        assertThatThrownBy(() -> env.txn(txRoot)).isInstanceOf(NotReadyException.class);
      }
    }
  }

  @Test
  void txParentROChildRWIncompatible() {
    assertThatThrownBy(
            () -> {
              try (Txn txRoot = env.txnRead()) {
                env.txn(txRoot); // error
              }
            })
        .isInstanceOf(IncompatibleParentException.class);
  }

  @Test
  void getIdRejectsEndedTxn() {
    final Txn txn = env.txnRead();
    txn.commit();
    assertThatThrownBy(txn::id).isInstanceOf(NotReadyException.class);
    txn.close();
  }

  @Test
  void txParentFromAnotherEnvIncompatible() {
    try (Env other = builder().maxReaders(1).flags(MDB_NOSUBDIR).open(tempDir.createTempFile());
        Txn txRoot = other.txnWrite()) {
      assertThatThrownBy(() -> env.txn(txRoot)).isInstanceOf(IncompatibleParentException.class);
    }
  }

  @Test
  void txParentRWChildROIncompatible() {
    assertThatThrownBy(
            () -> {
              try (Txn txRoot = env.txnWrite()) {
                env.txn(txRoot, MDB_RDONLY_TXN); // error
              }
            })
        .isInstanceOf(IncompatibleParentException.class);
  }

  @Test
  void txReadOnly() {
    try (Txn txn = env.txnRead()) {
      assertThat(txn.parent()).isNull();
      assertThat(txn.getState()).isEqualTo(READY);
      assertThat(txn.isReadOnly()).isTrue();
      txn.checkReady();
      txn.checkReadOnly();
      txn.reset();
      assertThat(txn.getState()).isEqualTo(RESET);
      txn.renew();
      assertThat(txn.getState()).isEqualTo(READY);
      txn.commit();
      assertThat(txn.getState()).isEqualTo(DONE);
      txn.close();
      assertThat(txn.getState()).isEqualTo(RELEASED);
    }
  }

  @Test
  void txReadWrite() {
    final Txn txn = env.txnWrite();
    assertThat(txn.parent()).isNull();
    assertThat(txn.getState()).isEqualTo(READY);
    assertThat(txn.isReadOnly()).isFalse();
    txn.checkReady();
    txn.checkWritesAllowed();
    txn.commit();
    assertThat(txn.getState()).isEqualTo(DONE);
    txn.close();
    assertThat(txn.getState()).isEqualTo(RELEASED);
  }

  @Test
  void txRenewRetriedAfterFailure() {
    try (Txn txn = env.txnRead()) {
      txn.reset();
      try (Txn other = env.txnRead()) {
        assertThatThrownBy(txn::renew).isInstanceOf(BadReaderLockException.class);
        assertThat(txn.getState()).isEqualTo(RESET);
      }
      txn.renew();
      assertThat(txn.getState()).isEqualTo(READY);
    }
  }

  @Test
  void txRenewDeniedWithoutPriorReset() {
    assertThatThrownBy(
            () -> {
              try (Txn txn = env.txnRead()) {
                txn.renew();
              }
            })
        .isInstanceOf(NotResetException.class);
  }

  @Test
  void txResetDeniedForAlreadyResetTransaction() {
    assertThatThrownBy(
            () -> {
              try (Txn txn = env.txnRead()) {
                txn.reset();
                txn.renew();
                txn.reset();
                txn.reset();
              }
            })
        .isInstanceOf(ResetException.class);
  }

  @Test
  void txResetDeniedForCommittedTransaction() {
    final MemorySegmentDbi db =
        env.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();
    try (Txn txn = env.txnRead()) {
      txn.commit();
      try (Txn live = env.txnRead()) {
        assertThatThrownBy(txn::reset).isInstanceOf(NotReadyException.class);
        assertThat(db.get(live, bb(1))).isNull();
      }
    }
  }

  @Test
  void txResetDeniedForReadWriteTransaction() {
    assertThatThrownBy(
            () -> {
              try (Txn txn = env.txnWrite()) {
                txn.reset();
              }
            })
        .isInstanceOf(ReadOnlyRequiredException.class);
  }

  @Test
  void zeroByteKeysRejected() {
    assertThatThrownBy(
            () -> {
              final MemorySegmentDbi dbi =
                  env.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();
              dbi.put(bb(new byte[0]), bb(2));
            })
        .isInstanceOf(BadValueSizeException.class);
  }
}
