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
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.Env.create;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.PoolArenaMetric;
import io.netty.buffer.PooledByteBufAllocator;
import java.util.Comparator;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Tests that the callback comparator buffers of ended threads go back to the proxy. */
final class CallbackKeysCleanupTest {

  private static final int THREADS = 20;

  @Test
  void releasesNettyCallbackBuffersOfEndedThreads() throws InterruptedException {
    // No thread caches, so the arena counts every buffer not yet released
    final PooledByteBufAllocator allocator =
        new PooledByteBufAllocator(true, 0, 1, 8192, 9, 0, 0, false);
    final ByteBufProxy proxy = new ByteBufProxy(allocator);
    try (TempDir tempDir = new TempDir();
        Env<ByteBuf> env =
            create(proxy)
                .setMapSize(1, ByteUnit.MEBIBYTES)
                .setMaxDbs(1)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final AtomicInteger comparisons = new AtomicInteger();
      final Dbi<ByteBuf> db =
          env.createDbi()
              .setDbName("db")
              .withCallbackComparator(
                  flags -> {
                    final Comparator<ByteBuf> comparator = proxy.getComparator(flags);
                    return (a, b) -> {
                      comparisons.incrementAndGet();
                      return comparator.compare(a, b);
                    };
                  })
              .setDbiFlags(MDB_CREATE)
              .open();
      try (Txn<ByteBuf> txn = env.txnWrite()) {
        for (int i = 0; i < 10; i++) {
          db.put(txn, TestUtils.nb(i), TestUtils.nb(i));
        }
        txn.commit();
      }
      final long before = active(allocator);
      final int comparedBefore = comparisons.get();
      getOnNewThread(env, db);
      // What one ended thread holds: its two callback buffers, and any other per-thread buffers
      final long perThread = active(allocator) - before;
      for (int i = 1; i < THREADS; i++) {
        getOnNewThread(env, db);
      }
      assertThat(comparisons.get()).isGreaterThan(comparedBefore);
      // Each ended thread still holds its two callback buffers
      assertThat(active(allocator)).isGreaterThanOrEqualTo(before + 2L * THREADS);

      // The newest thread's buffers are released by the next thread after it, so they may remain
      for (int i = 0; i < 100 && active(allocator) > before + perThread; i++) {
        System.gc();
        Thread.sleep(20);
        getOnNewThread(env, db);
      }
      assertThat(active(allocator)).isLessThanOrEqualTo(before + perThread);
    }
  }

  private static void getOnNewThread(final Env<ByteBuf> env, final Dbi<ByteBuf> db)
      throws InterruptedException {
    final Thread thread =
        new Thread(
            () -> {
              final ByteBuf key = TestUtils.nb(5);
              try (Txn<ByteBuf> txn = env.txnRead()) {
                assertThat(db.get(txn, key)).isNotNull();
              } finally {
                key.release();
              }
            });
    thread.start();
    thread.join();
  }

  private static long active(final PooledByteBufAllocator allocator) {
    long active = 0;
    for (final PoolArenaMetric arena : allocator.metric().directArenas()) {
      active += arena.numActiveAllocations();
    }
    return active;
  }
}
