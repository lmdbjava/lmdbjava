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
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.EnvFlags.MDB_NOTLS;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.getInt;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.lmdbjava.Env.AlreadyClosedException;
import org.lmdbjava.Env.EnvInUseException;

final class TxnCounterTest {

  private Env env;
  private TempDir tempDir;

  @BeforeEach
  void beforeEach() {
    tempDir = new TempDir();
    env =
        Env.create()
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .setMaxReaders(64)
            .setEnvFlags(MDB_NOSUBDIR)
            .open(tempDir.createTempFile());
  }

  @AfterEach
  void afterEach() {
    env.close();
    tempDir.cleanup();
  }

  @Test
  void closeRefusedWhileReadTxnOpen() {
    final Txn txn = env.txnRead();
    assertThatThrownBy(env::close).isInstanceOf(EnvInUseException.class);
    assertThat(env.isClosed()).isFalse();
    txn.close();
    env.close();
    assertThat(env.isClosed()).isTrue();
  }

  @Test
  void closeRefusedWhileWriteTxnOpen() {
    final Txn txn = env.txnWrite();
    final Txn child = env.txn(txn);
    assertThatThrownBy(env::close)
        .isInstanceOf(EnvInUseException.class)
        .hasMessageContaining("2 open");
    child.close();
    txn.close();
    env.close();
  }

  @Test
  void committedTxnNoLongerCounted() {
    final Txn txn = env.txnWrite();
    txn.commit();
    env.close();
    assertThat(env.isClosed()).isTrue();
  }

  @Test
  void childEndedWithParentNoLongerCounted() {
    final Txn txn = env.txnWrite();
    env.txn(txn);
    txn.commit();
    env.close();
    assertThat(env.isClosed()).isTrue();
  }

  @Test
  void abortedTxnNoLongerCounted() {
    final Txn txn = env.txnRead();
    txn.abort();
    env.close();
    assertThat(env.isClosed()).isTrue();
  }

  @Test
  void resetTxnCountedUntilClosed() {
    final Txn txn = env.txnRead();
    txn.reset();
    assertThatThrownBy(env::close).isInstanceOf(EnvInUseException.class);
    txn.renew();
    assertThatThrownBy(env::close).isInstanceOf(EnvInUseException.class);
    txn.close();
    env.close();
    assertThat(env.isClosed()).isTrue();
  }

  @Test
  void renewedCursorCoveredByItsTxn() {
    final Dbi db =
        env.createDbi().setDbName("db").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    final Txn first = env.txnRead();
    final Cursor cursor = db.openCursor(first);
    first.close();
    try (Txn second = env.txnRead()) {
      cursor.renew(second);
      assertThatThrownBy(env::close).isInstanceOf(EnvInUseException.class);
      cursor.close();
    }
    env.close();
    assertThat(env.isClosed()).isTrue();
  }

  @Test
  void envUsableAfterRefusedClose() {
    final Txn held = env.txnRead();
    assertThatThrownBy(env::close).isInstanceOf(EnvInUseException.class);
    held.close();
    try (Txn txn = env.txnRead()) {
      assertThat(txn.getId()).isNotNegative();
    }
  }

  @Test
  void refusedCloseNeverRefusesOtherTxns() throws InterruptedException {
    final Txn held = env.txnRead();
    final AtomicBoolean stop = new AtomicBoolean();
    final AtomicLong closesRefused = new AtomicLong();
    final AtomicLong txnsRefused = new AtomicLong();
    final ConcurrentLinkedQueue<Throwable> unexpected = new ConcurrentLinkedQueue<>();
    final Thread closer =
        new Thread(
            () -> {
              while (!stop.get()) {
                try {
                  env.close();
                } catch (final EnvInUseException expected) {
                  // held is open
                  closesRefused.incrementAndGet();
                } catch (final Throwable e) {
                  unexpected.add(e);
                  return;
                }
              }
            });
    final List<Thread> readers = new ArrayList<>();
    for (int i = 0; i < 2; i++) {
      readers.add(
          new Thread(
              () -> {
                for (int n = 0; n < 200_000; n++) {
                  try (Txn txn = env.txnRead()) {
                    if (txn.getId() < 0) {
                      throw new IllegalStateException("Negative txn id " + txn.getId());
                    }
                  } catch (final AlreadyClosedException e) {
                    txnsRefused.incrementAndGet();
                  } catch (final Throwable e) {
                    unexpected.add(e);
                    return;
                  }
                }
              }));
    }
    closer.start();
    // Start the readers only once closes are being refused, so the two overlap
    while (closesRefused.get() == 0 && closer.isAlive()) {
      Thread.onSpinWait();
    }
    readers.forEach(Thread::start);
    for (final Thread t : readers) {
      t.join();
    }
    stop.set(true);
    closer.join();
    held.close();
    assertThat(unexpected).isEmpty();
    assertThat(closesRefused.get()).isPositive();
    assertThat(env.isClosed()).isFalse();
    assertThat(txnsRefused.get()).isZero();
  }

  @Test
  void txnAfterCloseRejected() {
    env.close();
    assertThatThrownBy(env::txnRead).isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void txnClosedOnAnotherThreadReleasesItsCount() throws InterruptedException {
    try (Env notls =
        Env.create()
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setEnvFlags(MDB_NOSUBDIR, MDB_NOTLS)
            .open(tempDir.createTempFile())) {
      final Txn txn = notls.txnRead();
      final Thread closer = new Thread(txn::close);
      closer.start();
      closer.join();
      notls.close();
      assertThat(notls.isClosed()).isTrue();
    }
  }

  @Test
  void closeDuringConcurrentReadsNeverUnmapsBeneathThem() throws InterruptedException {
    final Dbi db =
        env.createDbi().setDbName("db").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    db.put(bb(1), bb(42));

    final int threads = 16;
    final AtomicBoolean stop = new AtomicBoolean();
    final AtomicLong reads = new AtomicLong();
    final CountDownLatch running = new CountDownLatch(threads);
    final ConcurrentLinkedQueue<Throwable> unexpected = new ConcurrentLinkedQueue<>();
    final List<Thread> readers = new ArrayList<>();
    for (int i = 0; i < threads; i++) {
      final Thread t =
          new Thread(
              () -> {
                final MemorySegment k = bb(1);
                running.countDown();
                while (!stop.get()) {
                  try (Txn txn = env.txnRead()) {
                    assertThat(getInt(db.get(txn, k))).isEqualTo(42);
                    reads.incrementAndGet();
                  } catch (final AlreadyClosedException expected) {
                    return;
                  } catch (final Throwable e) {
                    unexpected.add(e);
                    return;
                  }
                }
              });
      readers.add(t);
      t.start();
    }
    final CountDownLatch holding = new CountDownLatch(1);
    final CountDownLatch refusedOnce = new CountDownLatch(1);
    final Thread holder =
        new Thread(
            () -> {
              try (Txn txn = env.txnRead()) {
                holding.countDown();
                refusedOnce.await();
              } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
              }
            });
    holder.start();
    running.await();
    holding.await();
    // Readers that fail return early, so stop waiting once none is left
    while (reads.get() < 10_000 && readers.stream().anyMatch(Thread::isAlive)) {
      Thread.yield();
    }
    assertThat(unexpected).isEmpty();
    assertThat(reads.get()).isGreaterThanOrEqualTo(10_000);
    long refused = 0;
    while (!env.isClosed()) {
      try {
        env.close();
      } catch (final EnvInUseException e) {
        // Readers wait out a refused close rather than fail, so stop them starting more; those
        // already past the stop check still race the close
        refused++;
        refusedOnce.countDown();
        stop.set(true);
      }
    }
    holder.join();
    for (final Thread t : readers) {
      t.join();
    }
    assertThat(unexpected).isEmpty();
    assertThat(refused).isPositive();
  }

  @Test
  void stripeCountGivesAtLeastFourPerProcessor() {
    assertThat(TxnCounter.stripeCount(1)).isEqualTo(64);
    assertThat(TxnCounter.stripeCount(16)).isEqualTo(64);
    assertThat(TxnCounter.stripeCount(17)).isEqualTo(128);
    assertThat(TxnCounter.stripeCount(24)).isEqualTo(128);
    assertThat(TxnCounter.stripeCount(32)).isEqualTo(128);
    assertThat(TxnCounter.stripeCount(48)).isEqualTo(256);
    assertThat(TxnCounter.stripeCount(1_024)).isEqualTo(256);
  }
}
