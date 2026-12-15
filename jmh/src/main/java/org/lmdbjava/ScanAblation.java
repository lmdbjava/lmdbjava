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

import static java.lang.foreign.ValueLayout.ADDRESS;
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

/** Peels the full scan back one layer at a time, to show where its time goes. */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(3)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@State(Scope.Thread)
public class ScanAblation {

  private static final int ENTRIES = 100_000;
  private static final ValueLayout.OfLong LONG = JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN);
  private static final int FIRST = SeekOp.MDB_FIRST.getCode();
  private static final int NEXT = SeekOp.MDB_NEXT.getCode();

  private Path dir;
  private Env env;
  private Dbi dbi;
  private long scanSum;
  private Txn txn;
  private Cursor cursor;
  private MemorySegment rawCursor;
  private MemorySegment autoKey;
  private MemorySegment autoVal;
  private MemorySegment globalKey;
  private MemorySegment globalVal;

  @Setup(Level.Trial)
  public void setup() throws IOException {
    dir = Files.createTempDirectory("ablation");
    env =
        Env.create()
            .setMapSize(256, ByteUnit.MEBIBYTES)
            .setEnvFlags(MDB_NOSYNC, MDB_NOMETASYNC)
            .open(dir);
    dbi = env.createDbi().withoutDbName().withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    final MemorySegment key = Arena.ofAuto().allocate(Long.BYTES);
    final MemorySegment val = Arena.ofAuto().allocate(100);
    try (Txn write = env.txnWrite()) {
      for (long i = 0; i < ENTRIES; i++) {
        key.set(LONG, 0, i);
        val.set(LONG, 0, i * 3);
        dbi.put(write, key, val);
        scanSum += i + i * 3;
      }
      write.commit();
    }
    txn = env.txnRead();
    cursor = dbi.openCursor(txn);
    final MemorySegment cursorPtr = Arena.ofAuto().allocate(ADDRESS);
    if (LIB.mdb_cursor_open(txn.pointer().address(), dbi.pointer(), cursorPtr.address()) != 0) {
      throw new IllegalStateException("mdb_cursor_open");
    }
    rawCursor = cursorPtr.get(ADDRESS, 0);
    final Arena auto = Arena.ofAuto();
    autoKey = auto.allocate(Segments.MDB_VAL_STRUCT_SIZE, Long.BYTES);
    autoVal = auto.allocate(Segments.MDB_VAL_STRUCT_SIZE, Long.BYTES);
    globalKey = Arena.global().allocate(Segments.MDB_VAL_STRUCT_SIZE, Long.BYTES);
    globalVal = Arena.global().allocate(Segments.MDB_VAL_STRUCT_SIZE, Long.BYTES);
    for (final long sum :
        new long[] {iterable(), cursor(), lib(), libGlobal(), libAddresses(), libNoSegments()}) {
      if (sum != scanSum) {
        throw new IllegalStateException("Checksum mismatch");
      }
    }
  }

  @TearDown(Level.Trial)
  public void tearDown() throws IOException {
    LIB.mdb_cursor_close(rawCursor.address());
    cursor.close();
    txn.close();
    env.close();
    try (var files = Files.list(dir)) {
      for (final Path file : files.toList()) {
        Files.delete(file);
      }
    }
    Files.delete(dir);
  }

  /** The public iterator, as {@code ApiBench.scanAll} uses it. */
  @Benchmark
  public long iterable() {
    long sum = 0;
    try (CursorIterable it = dbi.iterate(txn)) {
      for (final CursorIterable.KeyVal kv : it) {
        sum += kv.key().get(LONG, 0) + kv.val().get(LONG, 0);
      }
    }
    return sum;
  }

  /** The public {@link Cursor}, without the iterator. */
  @Benchmark
  public long cursor() {
    long sum = 0;
    for (boolean found = cursor.first(); found; found = cursor.next()) {
      sum += cursor.key().get(LONG, 0) + cursor.val().get(LONG, 0);
    }
    return sum;
  }

  /** The binding and {@link Segments#out}, with structs from an automatic arena as now. */
  @Benchmark
  public long lib() {
    return scan(autoKey, autoVal);
  }

  /** As {@link #lib()}, with structs from the global arena. */
  @Benchmark
  public long libGlobal() {
    return scan(globalKey, globalVal);
  }

  /** As {@link #lib()}, reading the struct fields but building the value segments directly. */
  @Benchmark
  public long libAddresses() {
    long sum = 0;
    int op = FIRST;
    while (LIB.mdb_cursor_get(rawCursor.address(), autoKey.address(), autoVal.address(), op) == 0) {
      op = NEXT;
      final MemorySegment k =
          MemorySegment.ofAddress(autoKey.get(JAVA_LONG, Segments.STRUCT_FIELD_OFFSET_DATA))
              .reinterpret(Long.BYTES);
      final MemorySegment v =
          MemorySegment.ofAddress(autoVal.get(JAVA_LONG, Segments.STRUCT_FIELD_OFFSET_DATA))
              .reinterpret(Long.BYTES);
      sum += k.get(LONG, 0) + v.get(LONG, 0);
    }
    return sum;
  }

  /** The floor: the binding alone, reading only the struct fields. */
  @Benchmark
  public long libNoSegments() {
    long sum = 0;
    int op = FIRST;
    while (LIB.mdb_cursor_get(rawCursor.address(), autoKey.address(), autoVal.address(), op) == 0) {
      op = NEXT;
      sum +=
          autoKey.get(JAVA_LONG, Segments.STRUCT_FIELD_OFFSET_SIZE)
              + autoVal.get(JAVA_LONG, Segments.STRUCT_FIELD_OFFSET_SIZE);
    }
    return sum == (long) ENTRIES * (Long.BYTES + 100) ? scanSum : sum;
  }

  private long scan(final MemorySegment key, final MemorySegment val) {
    long sum = 0;
    int op = FIRST;
    while (LIB.mdb_cursor_get(rawCursor.address(), key.address(), val.address(), op) == 0) {
      op = NEXT;
      sum += Segments.out(key, null).get(LONG, 0) + Segments.out(val, null).get(LONG, 0);
    }
    return sum;
  }
}
