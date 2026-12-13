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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;
import static org.lmdbjava2.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava2.GetOp.MDB_SET_RANGE;
import static org.lmdbjava2.KeyRange.closed;
import static org.lmdbjava2.TestUtils.ARENA;
import static org.lmdbjava2.TestUtils.bb;
import static org.lmdbjava2.TestUtils.getInt;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests that a database with a callback comparator reads through the normal bindings, as a critical
 * call must not call back into Java, and that every other database reads through the critical ones.
 */
final class CriticalHandlesTest {

  private TempDir tempDir;
  private Env env;
  private final AtomicInteger calls = new AtomicInteger();

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    env =
        Env.create(ARENA)
            .setMapSize(4, ByteUnit.MEBIBYTES)
            .setMaxDbs(8)
            .open(tempDir.createTempDir());
  }

  @AfterEach
  void after() {
    env.close();
    tempDir.cleanup();
  }

  /** Unsigned byte order, recording each call. It never throws. */
  private Comparator<MemorySegment> recording() {
    final Comparator<MemorySegment> natural = KeyComparators.getComparator();
    return (a, b) -> {
      calls.incrementAndGet();
      return natural.compare(a, b);
    };
  }

  private static boolean cursorCritical(final Dbi dbi, final Txn txn) {
    try (Cursor c = dbi.openCursor(txn)) {
      return c.critical();
    }
  }

  @Test
  void callbackComparatorUsesNormalHandles() {
    final Dbi dbi =
        env.createDbi()
            .setDbName("callback")
            .withCallbackComparator(flags -> recording())
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT)
            .open();
    assertThat(dbi.critical()).isFalse();
    try (Txn txn = env.txnWrite()) {
      for (int k = 1; k <= 50; k++) {
        dbi.put(txn, bb(k), bb(k));
        dbi.put(txn, bb(k), bb(k + 1000));
      }
      txn.commit();
    }

    try (Txn txn = env.txnRead()) {
      assertThat(cursorCritical(dbi, txn)).isFalse();

      // Dbi.get searches the tree, so calls back
      calls.set(0);
      assertThat(getInt(TestUtils.get(dbi, txn, bb(25)))).isEqualTo(25);
      assertThat(TestUtils.get(dbi, txn, bb(51))).isNull();
      assertThat(calls.get()).as("get").isPositive();

      // Cursor reads that search call back too
      calls.set(0);
      try (Cursor c = dbi.openCursor(txn)) {
        assertThat(c.get(bb(10), MDB_SET_RANGE)).isTrue();
        assertThat(getInt(c.key())).isEqualTo(10);
        assertThat(c.next()).isTrue();
        assertThat(c.last()).isTrue();
        assertThat(getInt(c.key())).isEqualTo(50);
      }
      assertThat(calls.get()).as("cursor").isPositive();

      // Range iteration uses the comparator and the cursor
      calls.set(0);
      final List<Integer> keys = new ArrayList<>();
      try (CursorIterable it = dbi.iterate(txn, KeyRange.closedBackward(bb(40), bb(38)))) {
        for (final CursorIterable.KeyVal kv : it) {
          keys.add(getInt(kv.key()));
        }
      }
      assertThat(keys).containsExactly(40, 40, 39, 39, 38, 38);
      assertThat(calls.get()).as("iterate").isPositive();
    }
  }

  @Test
  void otherComparatorsUseCriticalHandles() {
    final Dbi defaultDbi =
        env.createDbi().setDbName("default").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    final Dbi nativeDbi =
        env.createDbi().setDbName("native").withNativeComparator().setDbiFlags(MDB_CREATE).open();
    final Dbi iteratorDbi =
        env.createDbi()
            .setDbName("iterator")
            .withIteratorComparator(flags -> recording())
            .setDbiFlags(MDB_CREATE)
            .open();
    for (final Dbi dbi : List.of(defaultDbi, nativeDbi, iteratorDbi)) {
      assertThat(dbi.critical()).isTrue();
      TestUtils.put(dbi, bb(1), bb(1));
      try (Txn txn = env.txnRead()) {
        assertThat(cursorCritical(dbi, txn)).isTrue();
        assertThat(getInt(TestUtils.get(dbi, txn, bb(1)))).isEqualTo(1);
      }
    }
  }

  @Test
  void laterDbiOnCallbackDatabaseTakesItsComparator() {
    final Dbi first =
        env.createDbi()
            .setDbName("shared")
            .withCallbackComparator(flags -> recording())
            .setDbiFlags(MDB_CREATE)
            .open();
    for (int k = 1; k <= 20; k++) {
      TestUtils.put(first, bb(k), bb(k));
    }
    final List<Dbi> later =
        List.of(
            env.createDbi().setDbName("shared").withDefaultComparator().setDbiFlags().open(),
            env.createDbi().setDbName("shared").withNativeComparator().setDbiFlags().open(),
            env.createDbi()
                .setDbName("shared")
                .withIteratorComparator(flags -> KeyComparators.getComparator())
                .setDbiFlags()
                .open());
    for (final Dbi dbi : later) {
      assertThat(dbi.critical()).isFalse();
      assertThat(dbi.comparator()).isSameAs(first.comparator());
      try (Txn txn = env.txnRead()) {
        assertThat(cursorCritical(dbi, txn)).isFalse();
        calls.set(0);
        assertThat(getInt(TestUtils.get(dbi, txn, bb(7)))).isEqualTo(7);
        final List<Integer> keys = new ArrayList<>();
        try (CursorIterable it = dbi.iterate(txn, closed(bb(3), bb(5)))) {
          for (final CursorIterable.KeyVal kv : it) {
            keys.add(getInt(kv.key()));
          }
        }
        assertThat(keys).containsExactly(3, 4, 5);
        assertThat(calls.get()).isPositive();
      }
    }
  }

  @Test
  void callbackComparatorRefusedOnDatabaseOpenWithout() {
    final Dbi plain =
        env.createDbi().setDbName("plain").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    assertThat(plain.critical()).isTrue();
    assertThatThrownBy(
            () ->
                env.createDbi()
                    .setDbName("plain")
                    .withCallbackComparator(flags -> recording())
                    .setDbiFlags()
                    .open())
        .isInstanceOf(IllegalStateException.class);

    // Once the handle is closed, the database can be opened with a callback comparator
    plain.close();
    final Dbi callback =
        env.createDbi()
            .setDbName("plain")
            .withCallbackComparator(flags -> recording())
            .setDbiFlags()
            .open();
    assertThat(callback.critical()).isFalse();
  }

  @Test
  void callbackComparatorRefusedOnUnnamedDatabase() {
    assertThatThrownBy(
            () ->
                env.createDbi().withoutDbName().withCallbackComparator(flags -> recording()).open())
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void callbackOpenInAbortedTxnIsForgotten() {
    try (Txn txn = env.txnWrite()) {
      final Dbi dbi =
          env.createDbi()
              .setDbName("aborted")
              .withCallbackComparator(flags -> recording())
              .setDbiFlags(MDB_CREATE)
              .setTxn(txn)
              .open();
      assertThat(dbi.critical()).isFalse();
      txn.abort();
    }
    final Dbi later =
        env.createDbi().setDbName("aborted").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    assertThat(later.critical()).isTrue();
  }

  @Test
  void plainOpenInAbortedTxnDoesNotRefuseCallback() {
    try (Txn txn = env.txnWrite()) {
      env.createDbi()
          .setDbName("plainAborted")
          .withDefaultComparator()
          .setDbiFlags(MDB_CREATE)
          .setTxn(txn)
          .open();
      // closed without commit
    }
    final Dbi callback =
        env.createDbi()
            .setDbName("plainAborted")
            .withCallbackComparator(flags -> recording())
            .setDbiFlags(MDB_CREATE)
            .open();
    assertThat(callback.critical()).isFalse();
  }

  @Test
  void openInCommittedChildIsForgottenWhenParentAborts() {
    try (Txn parent = env.txnWrite()) {
      try (Txn child = env.txn(parent)) {
        env.createDbi()
            .setDbName("child")
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE)
            .setTxn(child)
            .open();
        child.commit();
      }
      parent.abort();
    }
    final Dbi callback =
        env.createDbi()
            .setDbName("child")
            .withCallbackComparator(flags -> recording())
            .setDbiFlags(MDB_CREATE)
            .open();
    assertThat(callback.critical()).isFalse();
  }

  @Test
  void openInCommittedTxnIsKept() {
    try (Txn txn = env.txnWrite()) {
      env.createDbi()
          .setDbName("kept")
          .withCallbackComparator(flags -> recording())
          .setDbiFlags(MDB_CREATE)
          .setTxn(txn)
          .open();
      txn.commit();
    }
    final Dbi later =
        env.createDbi().setDbName("kept").withDefaultComparator().setDbiFlags().open();
    assertThat(later.critical()).isFalse();
  }

  @Test
  void heapRangeKeyGivesSlotBack() {
    final Dbi dbi =
        env.createDbi().setDbName("heap").withNativeComparator().setDbiFlags(MDB_CREATE).open();
    TestUtils.put(dbi, bb(1), bb(1));
    try (Txn txn = env.txnRead()) {
      // The first call allocates the blocks the cursor and range use, which later calls reuse
      assertThatThrownBy(
              () -> dbi.iterate(txn, KeyRange.atMost(MemorySegment.ofArray(new byte[] {5}))))
          .isInstanceOf(IllegalArgumentException.class);
      final int before = env.slots().allocated();
      for (int i = 0; i < 20; i++) {
        assertThatThrownBy(
                () -> dbi.iterate(txn, KeyRange.atMost(MemorySegment.ofArray(new byte[] {5}))))
            .isInstanceOf(IllegalArgumentException.class);
      }
      assertThat(env.slots().allocated()).isEqualTo(before);
    }
  }
}
