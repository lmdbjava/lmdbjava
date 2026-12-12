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
import static org.lmdbjava.Env.create;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.PoolArenaMetric;
import io.netty.buffer.PooledByteBufAllocator;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Tests that pooled buffers of ended threads go back to the proxy. */
final class ThreadCleanupTest {

  private static final int THREADS = 20;

  @Test
  void releasesNettyBuffersOfEndedThreads() throws InterruptedException {
    // No thread caches, so the arena counts every buffer not yet released
    final PooledByteBufAllocator allocator =
        new PooledByteBufAllocator(true, 0, 1, 8192, 9, 0, 0, false);
    final ByteBufProxy proxy = new ByteBufProxy(allocator);
    try (TempDir tempDir = new TempDir();
        Env<ByteBuf> env =
            create(proxy)
                .setMapSize(1, ByteUnit.MEBIBYTES)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final long before = active(allocator);
      for (int i = 0; i < THREADS; i++) {
        readOnNewThread(env);
      }
      // Each ended thread still pools a KeyVal with a key and a value buffer
      assertThat(active(allocator)).isGreaterThanOrEqualTo(before + 2L * THREADS);

      // The newest thread's pool is released by the next thread after it, so it may remain
      for (int i = 0; i < 100 && active(allocator) > before + 2; i++) {
        System.gc();
        Thread.sleep(20);
        readOnNewThread(env);
      }
      assertThat(active(allocator)).isLessThanOrEqualTo(before + 2);
    }
  }

  @Test
  void oneFailedReleaseDoesNotStopTheOthers() throws InterruptedException {
    final AtomicInteger released = new AtomicInteger();
    for (int i = 0; i < 3; i++) {
      final boolean fail = i == 1;
      ThreadCleanup.register(
          new Object(),
          () -> {
            released.incrementAndGet();
            if (fail) {
              throw new IllegalStateException("release failed");
            }
          });
    }
    for (int i = 0; i < 100 && released.get() < 3; i++) {
      System.gc();
      Thread.sleep(20);
      ThreadCleanup.releaseUnreachable();
    }
    assertThat(released.get()).isEqualTo(3);
  }

  private static void readOnNewThread(final Env<ByteBuf> env) throws InterruptedException {
    final Thread thread =
        new Thread(
            () -> {
              try (Txn<ByteBuf> txn = env.txnRead()) {
                assertThat(txn.isReadOnly()).isTrue();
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
