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
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.Env.builder;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.getInt;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public final class SlotTrackingTest {

  private static final Comparator<MemorySegment> NATURAL = LexicographicKeyComparator.INSTANCE;

  private static Env openEnv(final TempDir tempDir) {
    return builder()
        .mapSize(4, ByteUnit.MEBIBYTES)
        .maxDbs(1)
        .flags(MDB_NOSUBDIR)
        .open(tempDir.createTempFile());
  }

  @Test
  void abortOnAnotherThreadThenAbortForgetsCallbackOrder() {
    try (TempDir tempDir = new TempDir();
        Env env = openEnv(tempDir)) {
      final Txn txn = env.txnWrite();
      env.dbiBuilder()
          .name("reversed")
          .callbackComparator(ignored -> TestUtils.reverse(NATURAL))
          .txn(txn)
          .flags(MDB_CREATE)
          .open();
      assertThat(onAnotherThread(txn::abort)).isInstanceOf(WrongThreadException.class);
      // The transaction is still open, as documented, so abort it on its own thread
      txn.abort();
      txn.close();
      // LMDB freed the slot, and reuses it with its default order
      final Dbi natural =
          env.dbiBuilder().name("natural").defaultComparator().flags(MDB_CREATE).open();
      assertThat(rangeOf(env, natural)).containsExactly(2, 3, 4);
    }
  }

  @Test
  void closeOnAnotherThreadThenCloseForgetsCallbackOrder() {
    try (TempDir tempDir = new TempDir();
        Env env = openEnv(tempDir)) {
      final Txn txn = env.txnWrite();
      env.dbiBuilder()
          .name("reversed")
          .callbackComparator(ignored -> TestUtils.reverse(NATURAL))
          .txn(txn)
          .flags(MDB_CREATE)
          .open();
      assertThat(onAnotherThread(txn::close)).isInstanceOf(WrongThreadException.class);
      txn.close();
      final Dbi natural =
          env.dbiBuilder().name("natural").defaultComparator().flags(MDB_CREATE).open();
      assertThat(rangeOf(env, natural)).containsExactly(2, 3, 4);
    }
  }

  @Test
  void commitOnAnotherThreadThenCommitLosesOpenSlot() {
    try (TempDir tempDir = new TempDir();
        Env env = openEnv(tempDir)) {
      try (Txn txn = env.txnWrite()) {
        env.dbiBuilder()
            .name("db")
            .callbackComparator(ignored -> TestUtils.reverse(NATURAL))
            .txn(txn)
            .flags(MDB_CREATE)
            .open();
        assertThat(onAnotherThread(txn::commit)).isInstanceOf(WrongThreadException.class);
        txn.commit();
      }
      // Reopening the committed database in a transaction that aborts leaves LMDB's slot open
      try (Txn txn = env.txnWrite()) {
        env.dbiBuilder().name("db").defaultComparator().txn(txn).open();
        txn.abort();
      }
      final Dbi again = env.dbiBuilder().name("db").defaultComparator().open();
      assertThat(rangeOf(env, again)).containsExactly(4, 3, 2);
    }
  }

  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = {"same", "childDrops", "parentDrops"})
  void openDropDeleteCommitThenAbortedOpenForgetsCallbackOrder(final String where) {
    try (TempDir tempDir = new TempDir();
        Env env = openEnv(tempDir)) {
      try (Txn txn = env.txnWrite()) {
        // Deleting closes the slot at once, so it is free when the transactions commit
        switch (where) {
          case "same" -> temp(env, txn).drop(txn, true);
          case "childDrops" -> {
            final Dbi temp = temp(env, txn);
            try (Txn child = env.txn(txn)) {
              temp.drop(child, true);
              child.commit();
            }
          }
          default -> {
            final Dbi temp;
            try (Txn child = env.txn(txn)) {
              temp = temp(env, child);
              child.commit();
            }
            temp.drop(txn, true);
          }
        }
        txn.commit();
      }
      try (Txn txn = env.txnWrite()) {
        env.dbiBuilder()
            .name("reversed")
            .callbackComparator(ignored -> TestUtils.reverse(NATURAL))
            .txn(txn)
            .flags(MDB_CREATE)
            .open();
        // LMDB frees a slot opened in a transaction that does not commit
        txn.abort();
      }
      final Dbi natural =
          env.dbiBuilder().name("natural").defaultComparator().flags(MDB_CREATE).open();
      assertThat(rangeOf(env, natural)).containsExactly(2, 3, 4);
    }
  }

  private static Dbi temp(final Env env, final Txn txn) {
    return env.dbiBuilder().name("temp").defaultComparator().txn(txn).flags(MDB_CREATE).open();
  }

  private static List<Integer> rangeOf(final Env env, final Dbi db) {
    for (int i = 1; i <= 5; i++) {
      db.put(bb(i), bb(i));
    }
    final List<Integer> found = new ArrayList<>();
    try (Txn txn = env.txnRead()) {
      final boolean reversed;
      try (CursorIterable it = db.iterate(txn)) {
        reversed = getInt(it.iterator().next().key()) == 5;
      }
      final KeyRange range =
          reversed
              ? KeyRange.builder().startInclusive(bb(4)).stopInclusive(bb(2)).build()
              : KeyRange.builder().startInclusive(bb(2)).stopInclusive(bb(4)).build();
      try (CursorIterable it = db.iterate(txn, range)) {
        for (final CursorIterable.KeyVal kv : it) {
          found.add(getInt(kv.key()));
        }
      }
    }
    return found;
  }

  private static Throwable onAnotherThread(final Runnable action) {
    final AtomicReference<Throwable> thrown = new AtomicReference<>();
    final Thread thread =
        new Thread(
            () -> {
              try {
                action.run();
              } catch (final Throwable t) {
                thrown.set(t);
              }
            });
    thread.start();
    try {
      thread.join();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    return thrown.get();
  }
}
