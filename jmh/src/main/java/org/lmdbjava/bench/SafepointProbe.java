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
package org.lmdbjava.bench;

import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.nio.ByteOrder.BIG_ENDIAN;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.EnvFlags.MDB_NOMETASYNC;
import static org.lmdbjava.EnvFlags.MDB_NOSYNC;
import static org.lmdbjava.EnvFlags.MDB_NORDAHEAD;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import org.lmdbjava.ByteUnit;
import org.lmdbjava.MemorySegmentDbi;
import org.lmdbjava.Env;
import org.lmdbjava.Meta;
import org.lmdbjava.Txn;

/**
 * Random gets from a database larger than the page cache it is given, while the main thread
 * allocates to force collections. Run with {@code -Xlog:safepoint} to see how long the JVM waits
 * for the readers to reach a safepoint.
 *
 * <p>Usage: {@code SafepointProbe <dir> <populate|read> <entries> <threads> <seconds>}
 */
public final class SafepointProbe {

  static final int VAL_SIZE = 2_048;
  static final ValueLayout.OfLong LONG = JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN);

  private SafepointProbe() {}

  public static void main(final String[] args) throws Exception {
    final Path dir = Path.of(args[0]);
    final boolean populate = args[1].equals("populate");
    final long entries = Long.parseLong(args[2]);
    final int threads = Integer.parseInt(args[3]);
    final int seconds = Integer.parseInt(args[4]);
    final Meta.Version v = Meta.version();
    System.out.println("LMDB-VERSION " + v.major + "." + v.minor + "." + v.patch);
    Files.createDirectories(dir);
    try (Env env =
        Env.builder()
            .mapSize(entries * (VAL_SIZE + 64) * 2, ByteUnit.BYTES)
            .maxReaders(threads + 8)
            .flags(MDB_NOSYNC, MDB_NOMETASYNC, MDB_NORDAHEAD)
            .open(dir)) {
      final MemorySegmentDbi dbi =
          env.dbiBuilder().unnamed().defaultComparator().flags(MDB_CREATE).open();
      if (populate) {
        populate(env, dbi, entries);
        return;
      }
      read(env, dbi, entries, threads, seconds);
    }
  }

  private static void populate(final Env env, final MemorySegmentDbi dbi, final long entries) {
    final MemorySegment key = Arena.ofAuto().allocate(Long.BYTES);
    final MemorySegment val = Arena.ofAuto().allocate(VAL_SIZE);
    for (long start = 0; start < entries; start += 100_000) {
      try (Txn txn = env.txnWrite()) {
        for (long i = start; i < Math.min(entries, start + 100_000); i++) {
          key.set(LONG, 0, i);
          val.set(LONG, 0, i * 3);
          dbi.put(txn, key, val);
        }
        txn.commit();
      }
    }
    System.out.println("POPULATED " + entries);
  }

  private static void read(
      final Env env, final MemorySegmentDbi dbi, final long entries, final int threads, final int seconds)
      throws InterruptedException {
    final AtomicBoolean stop = new AtomicBoolean();
    final LongAdder gets = new LongAdder();
    final Thread[] readers = new Thread[threads];
    for (int t = 0; t < threads; t++) {
      final SplittableRandom random = new SplittableRandom(t);
      readers[t] =
          Thread.ofPlatform()
              .start(
                  () -> {
                    final MemorySegment key = Arena.ofAuto().allocate(Long.BYTES);
                    long sum = 0;
                    try (Txn txn = env.txnRead()) {
                      while (!stop.get()) {
                        final long k = random.nextLong(entries);
                        key.set(LONG, 0, k);
                        sum += dbi.get(txn, key).get(LONG, 0);
                        gets.increment();
                      }
                    }
                    if (sum == 42) {
                      System.out.println();
                    }
                  });
    }
    final long end = System.nanoTime() + seconds * 1_000_000_000L;
    long sink = 0;
    while (System.nanoTime() < end) {
      final byte[] garbage = new byte[64 * 1024];
      sink += garbage.length;
    }
    stop.set(true);
    for (final Thread reader : readers) {
      reader.join();
    }
    System.out.println("GETS " + gets.sum() + " in " + seconds + " s (" + sink % 7 + ")");
  }
}
