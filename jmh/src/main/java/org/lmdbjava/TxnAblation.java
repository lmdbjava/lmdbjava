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
import static org.lmdbjava.EnvFlags.MDB_NOMETASYNC;
import static org.lmdbjava.EnvFlags.MDB_NOSYNC;
import static org.lmdbjava.Library.LIB;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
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

/** Peels read transactions back one layer at a time, to show where their time goes. */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Fork(3)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@State(Scope.Thread)
public class TxnAblation {

  private Path dir;
  private Env env;
  private final MemorySegment rawTxn = Arena.ofAuto().allocate(ADDRESS);

  @Setup(Level.Trial)
  public void setup() throws IOException {
    dir = Files.createTempDirectory("txnablation");
    env =
        Env.create()
            .setMapSize(256, ByteUnit.MEBIBYTES)
            .setEnvFlags(MDB_NOSYNC, MDB_NOMETASYNC)
            .open(dir);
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

  /** {@link Env#txnRead} and {@link Txn#close}. */
  @Benchmark
  public void txnReadClose() {
    env.txnRead().close();
  }

  /** The floor: {@code mdb_txn_begin} and {@code mdb_txn_abort} through the binding alone. */
  @Benchmark
  public void libTxnBeginAbort() {
    if (LIB.mdb_txn_begin(env.pointer().address(), 0, 0x20000, rawTxn.address()) != 0) {
      throw new IllegalStateException("mdb_txn_begin");
    }
    LIB.mdb_txn_abort(rawTxn.get(ADDRESS, 0).address());
  }
}
