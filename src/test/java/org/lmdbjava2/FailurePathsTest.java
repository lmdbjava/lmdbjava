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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;
import static org.lmdbjava2.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava2.EnvFlags.MDB_NOSYNC;
import static org.lmdbjava2.EnvFlags.MDB_NOTLS;
import static org.lmdbjava2.PutFlags.MDB_MULTIPLE;
import static org.lmdbjava2.TestUtils.bb;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.lmdbjava2.Env.AlreadyOpenException;
import org.lmdbjava2.Env.EnvInUseException;
import org.lmdbjava2.Txn.NotReadyException;

/** Tests that failures leave the environment, the slot pool and LMDB consistent. */
public final class FailurePathsTest {

  /** A shared arena whose allocations can be made to fail, as when native memory runs out. */
  private static final class FailingArena implements Arena {
    private final Arena delegate = Arena.ofShared();
    volatile boolean fail;

    @Override
    public MemorySegment allocate(final long byteSize, final long byteAlignment) {
      if (fail) {
        throw new OutOfMemoryError("Test allocation failure");
      }
      return delegate.allocate(byteSize, byteAlignment);
    }

    @Override
    public MemorySegment.Scope scope() {
      return delegate.scope();
    }

    @Override
    public void close() {
      delegate.close();
    }
  }

  private TempDir tempDir;
  private FailingArena arena;
  private Env env;
  private Dbi db;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    arena = new FailingArena();
    env =
        Env.create(arena)
            .setMaxReaders(8)
            .setEnvFlags(MDB_NOSUBDIR, MDB_NOTLS, MDB_NOSYNC)
            .open(tempDir.createTempFile());
    db = env.createDbi().setDbName("db").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    TestUtils.put(db, bb(1), bb(1));
  }

  @AfterEach
  void after() {
    env.close();
    arena.close();
    tempDir.cleanup();
  }

  @Test
  void failedBlockAllocationLeavesTheEnvClosable() {
    try (Txn held = env.txnRead()) {
      // Every block is in use, so the next transaction must allocate one, and that fails
      arena.fail = true;
      for (int i = 0; i < 5; i++) {
        assertThatThrownBy(env::txnWrite).isInstanceOf(OutOfMemoryError.class);
      }
      arena.fail = false;
      assertThat(held.isReadOnly()).isTrue();
    }
    // The failed transactions were not counted as open
    env.close();
    assertThat(env.isClosed()).isTrue();
  }

  @Test
  void failedBlockAllocationOpensNoCursor() {
    try (Txn txn = env.txnRead()) {
      final int before = env.slots().allocated();
      arena.fail = true;
      assertThatThrownBy(() -> db.openCursor(txn)).isInstanceOf(OutOfMemoryError.class);
      arena.fail = false;
      assertThat(env.slots().allocated()).isEqualTo(before);
      try (Cursor cursor = db.openCursor(txn)) {
        assertThat(cursor.first()).isTrue();
      }
    }
  }

  @Test
  void closingAWriteCursorAfterCommitIsQuietAndGivesItsBlockBack() {
    final int warm;
    try (Txn txn = env.txnWrite();
        Cursor cursor = db.openCursor(txn)) {
      txn.commit();
      warm = env.slots().allocated();
      cursor.close();
    }
    for (int i = 0; i < 100; i++) {
      final Txn txn = env.txnWrite();
      final Cursor cursor = db.openCursor(txn);
      cursor.put(bb(i), bb(i));
      txn.commit();
      // The usual try-with-resources order: the cursor closes after the commit
      cursor.close();
      cursor.close();
      txn.close();
    }
    assertThat(env.slots().allocated()).isLessThanOrEqualTo(warm);
  }

  @Test
  void aFailedCloseNeverRefusesATransaction() throws InterruptedException {
    final AtomicBoolean stop = new AtomicBoolean();
    final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
    try (Txn held = env.txnRead()) {
      final Thread reader =
          new Thread(
              () -> {
                while (!stop.get()) {
                  try (Txn txn = env.txnRead()) {
                    txn.getId();
                  } catch (final Throwable t) {
                    errors.add(t);
                    return;
                  }
                }
              });
      reader.start();
      final long end = System.nanoTime() + 300_000_000L;
      while (System.nanoTime() < end && errors.isEmpty()) {
        // The held transaction makes every close fail
        assertThatThrownBy(env::close).isInstanceOf(EnvInUseException.class);
      }
      stop.set(true);
      reader.join();
      assertThat(held.isReadOnly()).isTrue();
    }
    assertThat(errors).isEmpty();
    assertThat(env.isClosed()).isFalse();
  }

  @Test
  void putMultipleRejectsValuesThatDoNotSplit() {
    try (Txn txn = env.txnWrite();
        Cursor cursor = db.openCursor(txn)) {
      final MemorySegment ten = arena.allocate(10);
      assertThatThrownBy(() -> cursor.putMultiple(bb(2), ten, 4, 3))
          .isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> cursor.putMultiple(bb(2), ten, 4, 0))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  void putMultipleRejectsSizesThatOverflowAndReserve() {
    try (Txn txn = env.txnWrite();
        Cursor cursor = db.openCursor(txn)) {
      final MemorySegment eight = arena.allocate(8);
      assertThatThrownBy(() -> cursor.putMultiple(bb(2), eight, Long.MAX_VALUE / 2 + 1, 2))
          .isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(
              () -> cursor.putMultiple(bb(2), eight, 4, 2, PutFlagSet.of(PutFlags.MDB_RESERVE)))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  void reserveRejectsMultipleAndNullFlags() {
    try (Txn txn = env.txnWrite()) {
      assertThatThrownBy(() -> db.reserve(txn, bb(2), 4, MDB_MULTIPLE))
          .isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> db.reserve(txn, bb(2), 4, null))
          .isInstanceOf(NullPointerException.class);
      try (Cursor cursor = db.openCursor(txn)) {
        assertThatThrownBy(() -> cursor.reserve(bb(3), 4, MDB_MULTIPLE))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> cursor.reserve(bb(3), 4, null))
            .isInstanceOf(NullPointerException.class);
      }
    }
  }

  @Test
  void reserveRejectsANegativeSize() {
    try (Txn txn = env.txnWrite()) {
      assertThatThrownBy(() -> db.reserve(txn, bb(2), -1))
          .isInstanceOf(IllegalArgumentException.class);
      try (Cursor cursor = db.openCursor(txn)) {
        assertThatThrownBy(() -> cursor.reserve(bb(2), -1))
            .isInstanceOf(IllegalArgumentException.class);
      }
    }
  }

  @Test
  void flagsCannotChangeAfterOpen() {
    final Env.Builder builder = Env.create(arena).setEnvFlags(MDB_NOSUBDIR);
    try (Env other = builder.open(tempDir.createTempFile())) {
      assertThatThrownBy(() -> builder.addEnvFlag(MDB_NOSYNC))
          .isInstanceOf(AlreadyOpenException.class);
      assertThatThrownBy(() -> builder.setEnvFlags(MDB_NOSYNC))
          .isInstanceOf(AlreadyOpenException.class);
      assertThat(other.isClosed()).isFalse();
    }
  }

  @Test
  void openingAnEnvTakesNoMemoryOutsideThePool() {
    // The shared-arena check uses the pool's first block, which the first transaction reuses
    try (Env other = Env.create(arena).setEnvFlags(MDB_NOSUBDIR).open(tempDir.createTempFile())) {
      assertThat(other.slots().allocated()).isEqualTo(1);
      try (Txn txn = other.txnRead()) {
        assertThat(other.slots().allocated()).isEqualTo(1);
      }
    }
  }

  @Test
  void transactionsEndedWithoutCloseGiveTheirBlocksBack() {
    final int warm = env.slots().allocated();
    for (int i = 0; i < 200; i++) {
      final Txn write = env.txnWrite();
      db.put(write, bb(i), bb(i));
      write.commit();
      final Txn read = env.txnRead();
      read.abort();
      final Txn parent = env.txnWrite();
      final Txn child = env.txn(parent);
      db.put(child, bb(i), bb(i + 1));
      // Ends the child with it
      parent.abort();
      assertThat(child.getState()).isEqualTo(Txn.State.DONE);
    }
    // At most a parent and its child at once
    assertThat(env.slots().allocated()).isLessThanOrEqualTo(Math.max(warm, 2));
  }

  @Test
  void anEndedTransactionsSlotsCannotBeRead() {
    final Txn txn = env.txnWrite();
    txn.commit();
    final Entry found = txn.found();
    assertThatThrownBy(found::key).isInstanceOf(NotReadyException.class);
    assertThatThrownBy(found::val).isInstanceOf(NotReadyException.class);
    txn.close();
  }

  @Test
  void reserveRefusesMultiple() {
    try (Txn txn = env.txnWrite()) {
      assertThatThrownBy(() -> db.reserve(txn, bb(2), 8, MDB_MULTIPLE))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }
}
