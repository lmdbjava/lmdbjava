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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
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
import java.util.Random;
import java.util.concurrent.TimeUnit;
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

/**
 * A/B of {@link LexicographicKeyComparator}, the word-at-a-time loop {@link CursorIterable} uses
 * in place for LMDB's default key order, against {@link LexicographicKeyComparatorWithMismatch}, a
 * candidate built on {@link MemorySegment#mismatch(MemorySegment, long, long, MemorySegment, long,
 * long)}.
 *
 * <p>Each benchmark walks a forward cursor over every entry of a database (no {@code
 * MDB_INTEGERKEY}), as the stop-key test in a {@code CursorIterable} scan would, comparing each key
 * in place against a fixed needle with the method under test. {@code keyLength} covers short keys
 * (LMDB's common case) and long ones (where a vectorised mismatch has more room to win). {@code
 * scenario} covers a needle that differs from every key in its first byte ({@code QUICK}, the
 * cheapest possible comparison) against one that shares every byte but the last two with every key
 * ({@code DEEP}, forcing both algorithms to scan almost the whole key before they can tell them
 * apart).
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(3)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@State(Scope.Thread)
public class CompareLexicographicallyBench {

  private static final int ENTRIES = 50_000;
  private static final int FIRST = SeekOp.MDB_FIRST.code();
  private static final int NEXT = SeekOp.MDB_NEXT.code();
  private static final ValueLayout.OfLong LONG = JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN);
  // compareRaw is only reachable through a package-private TrustedKeyComparator, so these need
  // concrete-typed instances rather than the public, KeyComparator-typed INSTANCE fields.
  private static final LexicographicKeyComparator EXISTING = new LexicographicKeyComparator();
  private static final LexicographicKeyComparatorWithMismatch MISMATCH_CANDIDATE =
      new LexicographicKeyComparatorWithMismatch();

  /** Short keys are typical of LMDB use; long ones give a vectorised mismatch room to win. */
  @Param({"16", "512"})
  public int keyLength;

  /**
   * {@code QUICK}: the needle differs from every key in its first byte. {@code DEEP}: the needle
   * shares every byte with every key but the last two, so the mismatch is found only at the very
   * end of the key.
   */
  @Param({"QUICK", "DEEP"})
  public String scenario;

  private Path dir;
  private Env env;
  private Dbi dbi;
  private Txn txn;
  private MemorySegment rawCursor;
  private MemorySegment autoKey;
  private MemorySegment autoVal;
  private MemorySegment needle;

  @Setup(Level.Trial)
  public void setup() throws IOException {
    dir = Files.createTempDirectory("comparebench");
    env =
        Env.builder()
            .mapSize(1, ByteUnit.GIBIBYTES)
            .flags(MDB_NOSYNC, MDB_NOMETASYNC)
            .open(dir);
    dbi = env.dbiBuilder().unnamed().defaultComparator().flags(MDB_CREATE).open();

    // Every key shares a random prefix and ends with its big-endian index, so entries sort in
    // index order and (with ENTRIES < 2^16) share every byte but the last two.
    final Random random = new Random(20261221L);
    final byte[] prefix = new byte[keyLength - Long.BYTES];
    random.nextBytes(prefix);
    final MemorySegment key = Arena.ofAuto().allocate(keyLength);
    MemorySegment.copy(prefix, 0, key, JAVA_BYTE, 0, prefix.length);
    final MemorySegment val = Arena.ofAuto().allocate(16);
    try (Txn write = env.txnWrite()) {
      for (long i = 0; i < ENTRIES; i++) {
        key.set(LONG, prefix.length, i);
        val.set(LONG, 0, i);
        dbi.put(write, key, val);
      }
      write.commit();
    }

    needle = Arena.ofAuto().allocate(keyLength);
    MemorySegment.copy(prefix, 0, needle, JAVA_BYTE, 0, prefix.length);
    if ("QUICK".equals(scenario)) {
      needle.set(JAVA_BYTE, 0, (byte) (key.get(JAVA_BYTE, 0) + 1));
    } else if ("DEEP".equals(scenario)) {
      // Past ENTRIES - 1, so every key's last two bytes differ from the needle's.
      needle.set(LONG, prefix.length, ENTRIES);
    } else {
      throw new IllegalArgumentException("Unknown scenario: " + scenario);
    }

    txn = env.txnRead();
    final MemorySegment cursorPtr = Arena.ofAuto().allocate(ValueLayout.ADDRESS);
    if (LIB.mdb_cursor_open(txn.pointer(), dbi.pointer(), cursorPtr.address()) != 0) {
      throw new IllegalStateException("mdb_cursor_open");
    }
    rawCursor = cursorPtr.get(ValueLayout.ADDRESS, 0);
    final Arena auto = Arena.ofAuto();
    autoKey = auto.allocate(Segments.MDB_VAL_STRUCT_SIZE, Long.BYTES);
    autoVal = auto.allocate(Segments.MDB_VAL_STRUCT_SIZE, Long.BYTES);

    if (existing() != mismatch()) {
      throw new IllegalStateException("Checksum mismatch between candidate and existing compare");
    }
  }

  @TearDown(Level.Trial)
  public void tearDown() throws IOException {
    LIB.mdb_cursor_close(rawCursor.address());
    txn.close();
    env.close();
    try (var files = Files.list(dir)) {
      for (final Path file : files.toList()) {
        Files.delete(file);
      }
    }
    Files.delete(dir);
  }

  /** The word-at-a-time loop {@link CursorIterable} uses today for the default key order. */
  @Benchmark
  public long existing() {
    long sum = 0;
    int op = FIRST;
    while (LIB.mdb_cursor_get(rawCursor.address(), autoKey.address(), autoVal.address(), op)
        == 0) {
      op = NEXT;
      final long address = autoKey.get(JAVA_LONG, Segments.STRUCT_FIELD_OFFSET_DATA);
      final long size = autoKey.get(JAVA_LONG, Segments.STRUCT_FIELD_OFFSET_SIZE);
      final MemorySegment keySegment = MemorySegment.ofAddress(address).reinterpret(size);
      sum += Integer.signum(EXISTING.compareRaw(keySegment, 0, size, needle));
    }
    return sum;
  }

  /** The {@link MemorySegment#mismatch} candidate. */
  @Benchmark
  public long mismatch() {
    long sum = 0;
    int op = FIRST;
    while (LIB.mdb_cursor_get(rawCursor.address(), autoKey.address(), autoVal.address(), op)
        == 0) {
      op = NEXT;
      final long address = autoKey.get(JAVA_LONG, Segments.STRUCT_FIELD_OFFSET_DATA);
      final long size = autoKey.get(JAVA_LONG, Segments.STRUCT_FIELD_OFFSET_SIZE);
      final MemorySegment keySegment = MemorySegment.ofAddress(address).reinterpret(size);
      sum += Integer.signum(MISMATCH_CANDIDATE.compareRaw(keySegment, 0, size, needle));
    }
    return sum;
  }
}
