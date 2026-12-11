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

import static java.nio.ByteBuffer.allocateDirect;
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.EnvFlags.MDB_NOTLS;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.Random;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Readers on their own threads see a consistent snapshot while a writer moves amounts between
 * accounts, so the total they read never changes within or across their transactions.
 */
final class SnapshotIsolationTest {

  private static final int ACCOUNTS = 32;
  private static final long OPENING_BALANCE = 1_000;
  private static final long TOTAL = ACCOUNTS * OPENING_BALANCE;
  private static final int TRANSFERS = 300;
  private static final int READERS = 4;
  private static final int MIN_READS = 20;

  private TempDir tempDir;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
  }

  @AfterEach
  void after() {
    tempDir.cleanup();
  }

  private static ByteBuffer account(final ByteBuffer buffer, final int account) {
    buffer.clear();
    buffer.putInt(0, account);
    buffer.limit(Integer.BYTES);
    return buffer;
  }

  private static ByteBuffer balance(final ByteBuffer buffer, final long balance) {
    buffer.clear();
    buffer.putLong(0, balance);
    buffer.limit(Long.BYTES);
    return buffer;
  }

  @ParameterizedTest(name = "notls={0}")
  @ValueSource(booleans = {false, true})
  void readersSeeAConstantTotal(final boolean notls) throws InterruptedException {
    final Env.Builder<ByteBuffer> builder =
        Env.create().setMapSize(16, ByteUnit.MEBIBYTES).setMaxDbs(1).setMaxReaders(16);
    try (Env<ByteBuffer> env =
        notls
            ? builder.setEnvFlags(MDB_NOTLS).open(tempDir.createTempDir())
            : builder.open(tempDir.createTempDir())) {
      final Dbi<ByteBuffer> dbi =
          env.createDbi()
              .setDbName("accounts")
              .withDefaultComparator()
              .setDbiFlags(MDB_CREATE)
              .open();
      final ByteBuffer key = allocateDirect(Integer.BYTES);
      final ByteBuffer val = allocateDirect(Long.BYTES);
      try (Txn<ByteBuffer> txn = env.txnWrite()) {
        for (int a = 0; a < ACCOUNTS; a++) {
          dbi.put(txn, account(key, a), balance(val, OPENING_BALANCE));
        }
        txn.commit();
      }

      final AtomicBoolean writing = new AtomicBoolean(true);
      final Queue<String> failures = new ConcurrentLinkedQueue<>();
      final List<Thread> readers = new ArrayList<>();
      for (int r = 0; r < READERS; r++) {
        final Thread reader = new Thread(() -> read(env, dbi, writing, failures));
        readers.add(reader);
        reader.start();
      }
      try {
        transfer(env, dbi);
      } finally {
        writing.set(false);
        for (final Thread reader : readers) {
          reader.join();
        }
      }
      assertThat(failures).isEmpty();
      try (Txn<ByteBuffer> txn = env.txnRead()) {
        assertThat(sumByIteration(dbi, txn)).isEqualTo(TOTAL);
      }
    }
  }

  private static void transfer(final Env<ByteBuffer> env, final Dbi<ByteBuffer> dbi) {
    final Random random = new Random(7);
    final ByteBuffer key = allocateDirect(Integer.BYTES);
    final ByteBuffer val = allocateDirect(Long.BYTES);
    for (int t = 0; t < TRANSFERS; t++) {
      final int from = random.nextInt(ACCOUNTS);
      final int to = random.nextInt(ACCOUNTS);
      final long amount = random.nextInt(100);
      try (Txn<ByteBuffer> txn = env.txnWrite()) {
        final long fromBalance = dbi.get(txn, account(key, from)).getLong(0);
        dbi.put(txn, account(key, from), balance(val, fromBalance - amount));
        final long toBalance = dbi.get(txn, account(key, to)).getLong(0);
        dbi.put(txn, account(key, to), balance(val, toBalance + amount));
        txn.commit();
      }
    }
  }

  private static void read(
      final Env<ByteBuffer> env,
      final Dbi<ByteBuffer> dbi,
      final AtomicBoolean writing,
      final Queue<String> failures) {
    final ByteBuffer key = allocateDirect(Integer.BYTES);
    try {
      for (int reads = 0; writing.get() || reads < MIN_READS; reads++) {
        try (Txn<ByteBuffer> txn = env.txnRead()) {
          final long iterated = sumByIteration(dbi, txn);
          Thread.yield();
          long looked = 0;
          for (int a = 0; a < ACCOUNTS; a++) {
            looked += dbi.get(txn, account(key, a)).getLong(0);
          }
          if (iterated != TOTAL || looked != TOTAL) {
            failures.add("iterated " + iterated + ", looked up " + looked);
          }
        }
      }
    } catch (final RuntimeException e) {
      failures.add(e.toString());
    }
  }

  private static long sumByIteration(final Dbi<ByteBuffer> dbi, final Txn<ByteBuffer> txn) {
    long sum = 0;
    try (CursorIterable<ByteBuffer> iterable = dbi.iterate(txn)) {
      for (final CursorIterable.KeyVal<ByteBuffer> kv : iterable) {
        sum += kv.val().getLong(0);
      }
    }
    return sum;
  }
}
