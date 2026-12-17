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

import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.nio.ByteOrder.BIG_ENDIAN;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.EnvFlags.MDB_NOMETASYNC;
import static org.lmdbjava.EnvFlags.MDB_NOSYNC;
import static org.lmdbjava.Library.LIB;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

/** Peels gets back one layer at a time, to show where their time goes. */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Fork(3)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@State(Scope.Thread)
public class GetAblation {

  private static final int ENTRIES = 100_000;
  private static final ValueLayout.OfLong LONG = JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN);

  private Path dir;
  private Env env;
  private MemorySegmentDbi dbi;
  private Txn txn;
  private final SplittableRandom random = new SplittableRandom(42);
  private final MemorySegment nativeKey = Arena.ofAuto().allocate(Long.BYTES);
  private final MemorySegment heapKey = MemorySegment.ofArray(new byte[Long.BYTES]);
  private final MemorySegment rawKey = Arena.ofAuto().allocate(16, Long.BYTES);
  private final MemorySegment rawVal = Arena.ofAuto().allocate(16, Long.BYTES);

  @Setup(Level.Trial)
  public void setup() throws IOException {
    dir = Files.createTempDirectory("getablation");
    env =
        Env.builder()
            .mapSize(256, ByteUnit.MEBIBYTES)
            .flags(MDB_NOSYNC, MDB_NOMETASYNC)
            .open(dir);
    dbi = env.dbiBuilder().unnamed().defaultComparator().flags(MDB_CREATE).open();
    final MemorySegment val = Arena.ofAuto().allocate(100);
    try (Txn write = env.txnWrite()) {
      for (long i = 0; i < ENTRIES; i++) {
        nativeKey.set(LONG, 0, i);
        val.set(LONG, 0, i * 3);
        dbi.put(write, nativeKey, val);
      }
      write.commit();
    }
    txn = env.txnRead();
  }

  @TearDown(Level.Trial)
  public void tearDown() throws IOException {
    txn.close();
    env.close();
    try (var files = Files.list(dir)) {
      for (final Path file : files.toList()) {
        Files.delete(file);
      }
    }
    Files.delete(dir);
  }

  /** {@link MemorySegmentDbi#get} with a native key, as {@code ApiBench.getInLongTxn} uses it. */
  @Benchmark
  public long getNativeKey() {
    nativeKey.set(LONG, 0, random.nextLong(ENTRIES));
    return dbi.get(txn, nativeKey).get(LONG, 0);
  }

  /** {@link MemorySegmentDbi#get} with a heap key, which LmdbJava copies to native memory. */
  @Benchmark
  public long getHeapKey() {
    heapKey.set(LONG, 0, random.nextLong(ENTRIES));
    return dbi.get(txn, heapKey).get(LONG, 0);
  }

  /** The floor: {@code mdb_get} through the binding alone. */
  @Benchmark
  public long libGet() {
    nativeKey.set(LONG, 0, random.nextLong(ENTRIES));
    rawKey.set(JAVA_LONG, 0, Long.BYTES);
    rawKey.set(JAVA_LONG, 8, nativeKey.address());
    LIB.mdb_get(txn.pointer(), dbi.pointer(), rawKey.address(), rawVal.address());
    return MemorySegment.ofAddress(rawVal.get(JAVA_LONG, 8)).reinterpret(Long.BYTES).get(LONG, 0);
  }

}
