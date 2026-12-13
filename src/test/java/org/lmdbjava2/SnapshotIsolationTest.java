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
package org.lmdbjava2;

import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.nio.ByteOrder.BIG_ENDIAN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;
import static org.lmdbjava2.EnvFlags.MDB_NOTLS;
import static org.lmdbjava2.TestUtils.ARENA;
import static org.lmdbjava2.TestUtils.getLong;

import java.lang.foreign.MemorySegment;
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

  private static MemorySegment account(final MemorySegment buffer, final int account) {
    final MemorySegment key = buffer.asSlice(0, Integer.BYTES);
    key.set(JAVA_INT_UNALIGNED.withOrder(BIG_ENDIAN), 0, account);
    return key;
  }

  private static MemorySegment balance(final MemorySegment buffer, final long balance) {
    final MemorySegment val = buffer.asSlice(0, Long.BYTES);
    val.set(JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN), 0, balance);
    return val;
  }

  @ParameterizedTest(name = "notls={0}")
  @ValueSource(booleans = {false, true})
  void readersSeeAConstantTotal(final boolean notls) throws InterruptedException {
    final Env.Builder builder =
        Env.create(ARENA).setMapSize(16, ByteUnit.MEBIBYTES).setMaxDbs(1).setMaxReaders(16);
    try (Env env =
        notls
            ? builder.setEnvFlags(MDB_NOTLS).open(tempDir.createTempDir())
            : builder.open(tempDir.createTempDir())) {
      final Dbi dbi =
          env.createDbi()
              .setDbName("accounts")
              .withDefaultComparator()
              .setDbiFlags(MDB_CREATE)
              .open();
      final MemorySegment key = ARENA.allocate(Integer.BYTES);
      final MemorySegment val = ARENA.allocate(Long.BYTES);
      try (Txn txn = env.txnWrite()) {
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
      try (Txn txn = env.txnRead()) {
        assertThat(sumByIteration(dbi, txn)).isEqualTo(TOTAL);
      }
    }
  }

  private static void transfer(final Env env, final Dbi dbi) {
    final Random random = new Random(7);
    final MemorySegment key = ARENA.allocate(Integer.BYTES);
    final MemorySegment val = ARENA.allocate(Long.BYTES);
    for (int t = 0; t < TRANSFERS; t++) {
      final int from = random.nextInt(ACCOUNTS);
      final int to = random.nextInt(ACCOUNTS);
      final long amount = random.nextInt(100);
      try (Txn txn = env.txnWrite()) {
        final long fromBalance = getLong(TestUtils.get(dbi, txn, account(key, from)));
        dbi.put(txn, account(key, from), balance(val, fromBalance - amount));
        final long toBalance = getLong(TestUtils.get(dbi, txn, account(key, to)));
        dbi.put(txn, account(key, to), balance(val, toBalance + amount));
        txn.commit();
      }
    }
  }

  private static void read(
      final Env env, final Dbi dbi, final AtomicBoolean writing, final Queue<String> failures) {
    final MemorySegment key = ARENA.allocate(Integer.BYTES);
    try {
      for (int reads = 0; writing.get() || reads < MIN_READS; reads++) {
        try (Txn txn = env.txnRead()) {
          final long iterated = sumByIteration(dbi, txn);
          Thread.yield();
          long looked = 0;
          for (int a = 0; a < ACCOUNTS; a++) {
            looked += getLong(TestUtils.get(dbi, txn, account(key, a)));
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

  private static long sumByIteration(final Dbi dbi, final Txn txn) {
    long sum = 0;
    // Iterated with a cursor: CursorIterable comes later in lmdbjava2
    try (Cursor cursor = dbi.openCursor(txn)) {
      for (boolean found = cursor.first(); found; found = cursor.next()) {
        sum += getLong(cursor.val());
      }
    }
    return sum;
  }
}
