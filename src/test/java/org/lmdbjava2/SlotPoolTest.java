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
import static org.lmdbjava2.EnvFlags.MDB_NOTLS;
import static org.lmdbjava2.TestUtils.bb;

import java.lang.foreign.Arena;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.lmdbjava2.Txn.BadReaderLockException;
import org.lmdbjava2.internal.SlotPool;

/** Tests the slot pool, directly and through the transactions and cursors that borrow from it. */
public final class SlotPoolTest {

  private TempDir tempDir;
  private Arena arena;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    arena = Arena.ofShared();
  }

  @AfterEach
  void after() {
    arena.close();
    tempDir.cleanup();
  }

  @Test
  void blocksAreReusedOnceGivenBack() {
    final SlotPool pool = new SlotPool(arena);
    final SlotPool.Block first = pool.take();
    pool.give(first);
    assertThat(pool.take()).isSameAs(first);
    final SlotPool.Block second = pool.take();
    assertThat(second).isNotSameAs(first);
    assertThat(pool.allocated()).isEqualTo(2);
  }

  @Test
  void blocksAreDistinctAndTheSlotsDoNotOverlap() {
    final SlotPool pool = new SlotPool(arena);
    final SlotPool.Block block = pool.take();
    assertThat(block.key.byteSize()).isEqualTo(16);
    assertThat(block.val.byteSize()).isEqualTo(16);
    assertThat(block.vals.byteSize()).isEqualTo(32);
    assertThat(block.out.byteSize()).isEqualTo(8);
    assertThat(block.val.address()).isEqualTo(block.key.address() + 16);
    assertThat(block.vals.address()).isEqualTo(block.val.address());
    assertThat(block.out.address()).isEqualTo(block.key.address() + 48);
    final SlotPool.Block other = pool.take();
    final long gap = Math.abs(other.key.address() - block.key.address());
    assertThat(gap).isGreaterThanOrEqualTo(SlotPool.BLOCK_BYTES);
  }

  @Test
  void growsPastTheInitialIndexCapacity() {
    final SlotPool pool = new SlotPool(arena);
    final List<SlotPool.Block> taken = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      taken.add(pool.take());
    }
    taken.forEach(pool::give);
    final Set<SlotPool.Block> again = Collections.newSetFromMap(new IdentityHashMap<>());
    for (int i = 0; i < 100; i++) {
      again.add(pool.take());
    }
    assertThat(again).hasSize(100).containsExactlyInAnyOrderElementsOf(taken);
    assertThat(pool.allocated()).isEqualTo(100);
  }

  @Test
  void concurrentTakeAndGiveStaysBoundedAndExclusive() throws InterruptedException {
    final SlotPool pool = new SlotPool(arena);
    final int threads = 8;
    final int rounds = 200_000;
    final ConcurrentLinkedQueue<Throwable> failures = new ConcurrentLinkedQueue<>();
    final CountDownLatch start = new CountDownLatch(1);
    final List<Thread> workers = new ArrayList<>();
    for (int t = 0; t < threads; t++) {
      final long mark = t + 1L;
      final Thread worker =
          new Thread(
              () -> {
                try {
                  start.await();
                  for (int i = 0; i < rounds; i++) {
                    final SlotPool.Block block = pool.take();
                    // A block held by two threads at once would see the other's mark
                    block.out.set(java.lang.foreign.ValueLayout.JAVA_LONG, 0, mark);
                    Thread.onSpinWait();
                    final long seen = block.out.get(java.lang.foreign.ValueLayout.JAVA_LONG, 0);
                    if (seen != mark) {
                      failures.add(new AssertionError("block shared: saw " + seen));
                      return;
                    }
                    pool.give(block);
                  }
                } catch (final Throwable e) {
                  failures.add(e);
                }
              });
      workers.add(worker);
      worker.start();
    }
    start.countDown();
    for (final Thread worker : workers) {
      worker.join();
    }
    assertThat(failures).isEmpty();
    // Each thread holds at most one block at a time
    assertThat(pool.allocated()).isBetween(1, threads);
  }

  @Test
  void transactionsAndCursorsGiveTheirBlocksBack() {
    try (Env env =
        Env.builder()
            .arena(arena)
            .maxReaders(4)
            .flags(MDB_NOSUBDIR)
            .open(tempDir.createTempFile())) {
      final Dbi db = env.dbiBuilder().unnamed().defaultComparator().open();
      TestUtils.put(db, bb(1), bb(2));
      final int warm = env.slots().allocated();
      for (int i = 0; i < 1_000; i++) {
        try (Txn txn = env.txnRead();
            Cursor cursor = db.openCursor(txn)) {
          assertThat(cursor.first()).isTrue();
        }
        try (Txn txn = env.txnWrite()) {
          db.put(txn, bb(i), bb(i));
          txn.commit();
        }
      }
      // One transaction and one cursor at a time
      assertThat(env.slots().allocated()).isLessThanOrEqualTo(Math.max(warm, 2));
    }
  }

  @Test
  void failedBeginGivesTheBlockBack() {
    try (Env env =
        Env.builder()
            .arena(arena)
            .maxReaders(4)
            .flags(MDB_NOSUBDIR)
            .open(tempDir.createTempFile())) {
      env.dbiBuilder().name("db").defaultComparator().flags(MDB_CREATE).open();
      try (Txn first = env.txnRead()) {
        final int before = env.slots().allocated();
        // Without MDB_NOTLS a thread may hold one read transaction at a time
        for (int i = 0; i < 10; i++) {
          assertThatThrownBy(env::txnRead).isInstanceOf(BadReaderLockException.class);
        }
        assertThat(env.slots().allocated()).isEqualTo(before + 1);
        assertThat(first.isReadOnly()).isTrue();
      }
      // The failed transactions were not counted as open
      env.close();
      assertThat(env.isClosed()).isTrue();
    }
  }

  @Test
  void manyConcurrentReadTransactionsWithNoTls() throws InterruptedException {
    final int threads = 6;
    try (Env env =
        Env.builder()
            .arena(arena)
            .maxReaders(threads)
            .flags(EnvFlagSet.of(MDB_NOSUBDIR, MDB_NOTLS))
            .open(tempDir.createTempFile())) {
      final Dbi db = env.dbiBuilder().unnamed().defaultComparator().open();
      TestUtils.put(db, bb(7), bb(70));
      final ConcurrentLinkedQueue<Throwable> failures = new ConcurrentLinkedQueue<>();
      final List<Thread> workers = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        final Thread worker =
            new Thread(
                () -> {
                  try {
                    for (int i = 0; i < 2_000; i++) {
                      try (Txn txn = env.txnRead()) {
                        if (TestUtils.getInt(TestUtils.get(db, txn, bb(7))) != 70) {
                          failures.add(new AssertionError("wrong value"));
                          return;
                        }
                      }
                    }
                  } catch (final Throwable e) {
                    failures.add(e);
                  }
                });
        workers.add(worker);
        worker.start();
      }
      for (final Thread worker : workers) {
        worker.join();
      }
      assertThat(failures).isEmpty();
      assertThat(env.slots().allocated()).isLessThanOrEqualTo(threads + 1);
    }
  }
}
