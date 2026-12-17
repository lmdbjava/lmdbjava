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

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.lmdbjava.ByteUnit;
import org.lmdbjava.Cursor;
import org.lmdbjava.MemorySegmentCursorIterable;
import org.lmdbjava.GetOp;
import org.lmdbjava.MemorySegmentKeyVal;
import org.lmdbjava.MemorySegmentDbi;
import org.lmdbjava.Env;
import org.lmdbjava.MemorySegmentKeyRange;
import org.lmdbjava.Meta;
import org.lmdbjava.Txn;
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
import org.openjdk.jmh.infra.Blackhole;

/** The ffm-poc API with MemorySegment. Twin of master's ApiBench. */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Fork(3)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
public class ApiBench {

  static final int ENTRIES = 100_000;
  static final int RANGE = 1_000;
  // Under the 32 entries after which a range is ended by key address
  static final int SHORT_RANGE = 16;
  static final int BATCH = 1_000;
  static final int VAL_SIZE = 100;
  static final ValueLayout.OfLong LONG = JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN);

  @State(Scope.Benchmark)
  public static class Db {
    Path dir;
    Env env;
    MemorySegmentDbi dbi;
    long scanSum;
    final AtomicInteger snapshots = new AtomicInteger();

    @Setup(Level.Trial)
    public void setup() throws IOException {
      dir = Files.createTempDirectory("apibench");
      final Meta.Version v = Meta.version();
      System.out.println("LMDB-VERSION " + v.major + "." + v.minor + "." + v.patch);
      env =
          Env.builder()
              .mapSize(256, ByteUnit.MEBIBYTES)
              .maxReaders(64)
              .flags(MDB_NOSYNC, MDB_NOMETASYNC)
              .open(dir);
      dbi = env.dbiBuilder().unnamed().defaultComparator().flags(MDB_CREATE).open();
      final MemorySegment key = Arena.ofAuto().allocate(Long.BYTES);
      final MemorySegment val = Arena.ofAuto().allocate(VAL_SIZE);
      try (Txn txn = env.txnWrite()) {
        for (long i = 0; i < ENTRIES; i++) {
          key.set(LONG, 0, i);
          val.set(LONG, 0, i * 3);
          dbi.put(txn, key, val);
          scanSum += i + i * 3;
        }
        txn.commit();
      }
      try (Txn txn = env.txnRead()) {
        if (scan(dbi, txn, MemorySegmentKeyRange.all()) != scanSum) {
          throw new IllegalStateException("Checksum mismatch");
        }
      }
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
      // Other threads may still be closing their snapshots when the last one gets here.
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      while (snapshots.get() > 0) {
        if (System.nanoTime() > deadline) {
          throw new IllegalStateException(snapshots.get() + " snapshots still open");
        }
        Thread.onSpinWait();
      }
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
    final MemorySegment start = Arena.ofAuto().allocate(Long.BYTES);
    final MemorySegment stop = Arena.ofAuto().allocate(Long.BYTES);
    final MemorySegment val = Arena.ofAuto().allocate(VAL_SIZE);
  }

  // Iteration fixtures, so each txn closes before the trial teardown closes the Env.
  @State(Scope.Thread)
  public static class Snapshot {
    Txn txn;

    @Setup(Level.Iteration)
    public void setup(final Db db) {
      txn = db.env.txnRead();
      db.snapshots.incrementAndGet();
    }

    @TearDown(Level.Iteration)
    public void tearDown(final Db db) {
      txn.close();
      db.snapshots.decrementAndGet();
    }
  }

  static long scan(final MemorySegmentDbi dbi, final Txn txn, final MemorySegmentKeyRange range) {
    long sum = 0;
    try (MemorySegmentCursorIterable it = dbi.iterate(txn, range)) {
      for (final MemorySegmentKeyVal kv : it) {
        sum += kv.key().get(LONG, 0) + kv.val().get(LONG, 0);
      }
    }
    return sum;
  }

  @Benchmark
  public long getInOwnTxn(final Db db, final Reader r) {
    r.key.set(LONG, 0, r.random.nextLong(ENTRIES));
    try (Txn txn = db.env.txnRead()) {
      return db.dbi.get(txn, r.key).get(LONG, 0);
    }
  }

  @Benchmark
  public long getInLongTxn(final Db db, final Reader r, final Snapshot s) {
    r.key.set(LONG, 0, r.random.nextLong(ENTRIES));
    return db.dbi.get(s.txn, r.key).get(LONG, 0);
  }

  @Benchmark
  public long scanAll(final Db db, final Snapshot s) {
    return scan(db.dbi, s.txn, MemorySegmentKeyRange.all());
  }

  @Benchmark
  public long scanRange(final Db db, final Reader r, final Snapshot s) {
    final long first = r.random.nextLong(ENTRIES - RANGE);
    r.start.set(LONG, 0, first);
    r.stop.set(LONG, 0, first + RANGE - 1);
    return scan(db.dbi, s.txn, MemorySegmentKeyRange.builder().startInclusive(r.start).stopInclusive(r.stop).build());
  }

  @Benchmark
  public void putBatch(final Db db, final Reader r, final Blackhole bh) {
    try (Txn txn = db.env.txnWrite()) {
      for (int i = 0; i < BATCH; i++) {
        final long k = r.random.nextLong(ENTRIES);
        r.key.set(LONG, 0, k);
        r.val.set(LONG, 0, k * 3);
        bh.consume(db.dbi.put(txn, r.key, r.val));
      }
      txn.commit();
    }
  }

  /** A heap key, for callers that use byte arrays; the FFM API reads them without a copy. */
  @State(Scope.Thread)
  public static class HeapReader {
    final SplittableRandom random = new SplittableRandom(42);
    final MemorySegment key = MemorySegment.ofArray(new byte[Long.BYTES]);
  }

  /** A read transaction and a cursor in it, kept for an iteration. */
  @State(Scope.Thread)
  public static class CursorSnapshot {
    Txn txn;
    Cursor cursor;

    @Setup(Level.Iteration)
    public void setup(final Db db) {
      txn = db.env.txnRead();
      cursor = db.dbi.openCursor(txn);
      db.snapshots.incrementAndGet();
    }

    @TearDown(Level.Iteration)
    public void tearDown(final Db db) {
      cursor.close();
      txn.close();
      db.snapshots.decrementAndGet();
    }
  }

  /**
   * One 7-byte prefix: 256 entries, the first 128 tested for the prefix one by one, then ended by
   * key address.
   */
  @Benchmark
  public long scanPrefix(final Db db, final Reader r, final Snapshot s) {
    final long group = r.random.nextLong(ENTRIES / 256);
    r.key.set(LONG, 0, group << 8);
    return scan(db.dbi, s.txn, MemorySegmentKeyRange.prefix(r.key.asSlice(0, 7)));
  }

  @Benchmark
  public long scanShortRange(final Db db, final Reader r, final Snapshot s) {
    final long first = r.random.nextLong(ENTRIES - SHORT_RANGE);
    r.start.set(LONG, 0, first);
    r.stop.set(LONG, 0, first + SHORT_RANGE - 1);
    return scan(db.dbi, s.txn, MemorySegmentKeyRange.builder().startInclusive(r.start).stopInclusive(r.stop).build());
  }

  @Benchmark
  public long cursorSeek(final Reader r, final CursorSnapshot s) {
    r.key.set(LONG, 0, r.random.nextLong(ENTRIES));
    s.cursor.get(r.key, GetOp.MDB_SET_KEY);
    return s.cursor.val().get(LONG, 0);
  }

  @Benchmark
  public long cursorWalk(final Reader r, final CursorSnapshot s) {
    r.key.set(LONG, 0, r.random.nextLong(ENTRIES - RANGE));
    final Cursor c = s.cursor;
    long sum = 0;
    boolean found = c.get(r.key, GetOp.MDB_SET_RANGE);
    for (int i = 0; i < RANGE && found; i++) {
      sum += c.key().get(LONG, 0) + c.val().get(LONG, 0);
      found = c.next();
    }
    return sum;
  }

  @Benchmark
  public long getHeapKey(final Db db, final HeapReader r) {
    r.key.set(LONG, 0, r.random.nextLong(ENTRIES));
    try (Txn txn = db.env.txnRead()) {
      return db.dbi.get(txn, r.key).get(LONG, 0);
    }
  }
}
