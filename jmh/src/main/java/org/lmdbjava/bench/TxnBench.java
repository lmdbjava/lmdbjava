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
import static org.lmdbjava.EnvFlags.MDB_NOTLS;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import org.lmdbjava.ByteUnit;
import org.lmdbjava.MemorySegmentDbi;
import org.lmdbjava.Env;
import org.lmdbjava.EnvFlags;
import org.lmdbjava.Txn;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

/** Transaction lifecycle costs: a read transaction per get, and reset and renew of a kept one. */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Fork(3)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
public class TxnBench {

  static final int ENTRIES = 10_000;
  static final ValueLayout.OfLong LONG = JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN);

  @State(Scope.Benchmark)
  public static class Db {
    @Param({"false", "true"})
    boolean notls;

    Path dir;
    Env env;
    MemorySegmentDbi dbi;

    @Setup(Level.Trial)
    public void setup() throws IOException {
      dir = Files.createTempDirectory("txnbench");
      env =
          Env.builder()
              .mapSize(64, ByteUnit.MEBIBYTES)
              .maxReaders(64)
              .flags(
                  notls
                      ? new EnvFlags[] {MDB_NOSYNC, MDB_NOMETASYNC, MDB_NOTLS}
                      : new EnvFlags[] {MDB_NOSYNC, MDB_NOMETASYNC})
              .open(dir);
      dbi = env.dbiBuilder().unnamed().defaultComparator().flags(MDB_CREATE).open();
      final MemorySegment key = Arena.ofAuto().allocate(Long.BYTES);
      final MemorySegment val = Arena.ofAuto().allocate(Long.BYTES);
      try (Txn txn = env.txnWrite()) {
        for (long i = 0; i < ENTRIES; i++) {
          key.set(LONG, 0, i);
          val.set(LONG, 0, i * 3);
          dbi.put(txn, key, val);
        }
        txn.commit();
      }
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
      env.close();
      try (var files = Files.list(dir)) {
        for (final Path file : files.toList()) {
          Files.delete(file);
        }
      }
      Files.delete(dir);
    }
  }

  @State(Scope.Thread)
  public static class Reader {
    final SplittableRandom random = new SplittableRandom(42);
    final MemorySegment key = Arena.ofAuto().allocate(Long.BYTES);
    Txn kept;

    @Setup(Level.Iteration)
    public void setup(final Db db) {
      kept = db.env.txnRead();
      kept.reset();
    }

    @TearDown(Level.Iteration)
    public void tearDown() {
      kept.renew();
      kept.close();
    }
  }

  @Benchmark
  public long ownTxn(final Db db, final Reader r) {
    r.key.set(LONG, 0, r.random.nextLong(ENTRIES));
    try (Txn txn = db.env.txnRead()) {
      return db.dbi.get(txn, r.key).get(LONG, 0);
    }
  }

  @Benchmark
  public long renewedTxn(final Db db, final Reader r) {
    r.key.set(LONG, 0, r.random.nextLong(ENTRIES));
    r.kept.renew();
    try {
      return db.dbi.get(r.kept, r.key).get(LONG, 0);
    } finally {
      r.kept.reset();
    }
  }
}
