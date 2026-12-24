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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.Env.builder;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.getInt;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.lmdbjava.Dbi.ComparatorException;

/// Test callback comparators outlive the [Dbi] that set them.
public final class CallbackComparatorTest {

  private static final Comparator<MemorySegment> NATURAL = LexicographicKeyComparator.INSTANCE;

  @Test
  void callbackOutlivesItsDbi() {
    try (TempDir tempDir = new TempDir();
        Env env =
            builder()
                .mapSize(4, ByteUnit.MEBIBYTES)
                .maxDbs(40)
                .flags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      // Env keeps the upcall, and through it the Dbi, so it stays usable unreferenced
      open(env, "reversed", TestUtils.reverse(NATURAL));
      final List<Dbi> natural = new ArrayList<>();
      for (int i = 0; i < 30; i++) {
        System.gc();
        natural.add(open(env, "natural" + i, NATURAL));
      }

      final Dbi again = env.dbiBuilder().name("reversed").defaultComparator().open();
      for (int i = 0; i < 200; i++) {
        again.put(bb(i), bb(i));
      }
      try (Txn txn = env.txnRead();
          Cursor cursor = again.openCursor(txn)) {
        assertThat(cursor.first()).isTrue();
        assertThat(getInt(cursor.key())).isEqualTo(199);
      }
      assertThat(natural).hasSize(30);
    }
  }

  @Test
  void laterDbiRangesInCallbackOrder() {
    try (TempDir tempDir = new TempDir();
        Env env =
            builder()
                .mapSize(4, ByteUnit.MEBIBYTES)
                .maxDbs(2)
                .flags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final Dbi reversed = open(env, "reversed", TestUtils.reverse(NATURAL));
      for (int i = 1; i <= 5; i++) {
        reversed.put(bb(i), bb(i));
      }
      final Dbi again = env.dbiBuilder().name("reversed").defaultComparator().open();
      final List<Integer> found = new ArrayList<>();
      try (Txn txn = env.txnRead();
          CursorIterable it = again.iterate(txn, KeyRange.closed(bb(4), bb(2)))) {
        for (final CursorIterable.KeyVal kv : it) {
          found.add(getInt(kv.key()));
        }
      }
      assertThat(found).containsExactly(4, 3, 2);
      reversed.close();
    }
  }

  @Test
  void droppedDbiOrderNotInheritedBySlotReuse() {
    try (TempDir tempDir = new TempDir();
        Env env =
            builder()
                .mapSize(4, ByteUnit.MEBIBYTES)
                .maxDbs(1)
                .flags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final Dbi reversed = open(env, "reversed", TestUtils.reverse(NATURAL));
      try (Txn txn = env.txnWrite()) {
        reversed.drop(txn, true);
        txn.commit();
      }
      // One database slot, so LMDB reuses the dropped one with its default order
      final Dbi natural =
          env.dbiBuilder().name("natural").defaultComparator().flags(MDB_CREATE).open();
      for (int i = 1; i <= 5; i++) {
        natural.put(bb(i), bb(i));
      }
      final List<Integer> found = new ArrayList<>();
      try (Txn txn = env.txnRead();
          CursorIterable it = natural.iterate(txn, KeyRange.closed(bb(2), bb(4)))) {
        for (final CursorIterable.KeyVal kv : it) {
          found.add(getInt(kv.key()));
        }
      }
      assertThat(found).containsExactly(2, 3, 4);
    }
  }

  @Test
  void abortedOpenOrderNotInheritedBySlotReuse() {
    try (TempDir tempDir = new TempDir();
        Env env =
            builder()
                .mapSize(4, ByteUnit.MEBIBYTES)
                .maxDbs(1)
                .flags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      try (Txn txn = env.txnWrite()) {
        env.dbiBuilder()
            .name("reversed")
            .callbackComparator(f -> TestUtils.reverse(NATURAL))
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

  @Test
  void childOpenFreedWhenItsParentAborts() {
    try (TempDir tempDir = new TempDir();
        Env env =
            builder()
                .mapSize(4, ByteUnit.MEBIBYTES)
                .maxDbs(1)
                .flags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      try (Txn parent = env.txnWrite()) {
        try (Txn child = env.txn(parent)) {
          env.dbiBuilder()
              .name("reversed")
              .callbackComparator(ignored -> TestUtils.reverse(NATURAL))
              .txn(child)
              .flags(MDB_CREATE)
              .open();
          child.commit();
        }
        parent.abort();
      }
      final Dbi natural =
          env.dbiBuilder().name("natural").defaultComparator().flags(MDB_CREATE).open();
      assertThat(rangeOf(env, natural)).containsExactly(2, 3, 4);
    }
  }

  @Test
  void abortedReopenOfAnOpenDbiKeepsItsNewOrder() {
    try (TempDir tempDir = new TempDir();
        Env env =
            builder()
                .mapSize(4, ByteUnit.MEBIBYTES)
                .maxDbs(1)
                .flags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      env.dbiBuilder().name("db").defaultComparator().flags(MDB_CREATE).open();
      try (Txn txn = env.txnWrite()) {
        env.dbiBuilder()
            .name("db")
            .callbackComparator(ignored -> TestUtils.reverse(NATURAL))
            .txn(txn)
            .open();
        // The slot was already open, so LMDB keeps it and the comparator just set
        txn.abort();
      }
      final Dbi again = env.dbiBuilder().name("db").defaultComparator().open();
      assertThat(rangeOf(env, again)).containsExactly(4, 3, 2);
    }
  }

  /// Puts keys 1 to 5 and returns those a closed range from 4 down to 2, or 2 up to 4, finds.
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

  @Test
  void unnamedReopenKeepsTheCallbackOrder() {
    try (TempDir tempDir = new TempDir();
        Env env =
            builder()
                .mapSize(4, ByteUnit.MEBIBYTES)
                .maxDbs(1)
                .flags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      env.dbiBuilder().unnamed().callbackComparator(ignored -> TestUtils.reverse(NATURAL)).open();
      // Opening the unnamed database again makes LMDB reset its comparator
      final Dbi again = env.dbiBuilder().unnamed().defaultComparator().open();
      for (int i = 1; i <= 5; i++) {
        again.put(bb(i), bb(i));
      }
      final List<Integer> all = new ArrayList<>();
      final List<Integer> range = new ArrayList<>();
      try (Txn txn = env.txnRead()) {
        try (CursorIterable it = again.iterate(txn)) {
          for (final CursorIterable.KeyVal kv : it) {
            all.add(getInt(kv.key()));
          }
        }
        try (CursorIterable it = again.iterate(txn, KeyRange.closed(bb(4), bb(2)))) {
          for (final CursorIterable.KeyVal kv : it) {
            range.add(getInt(kv.key()));
          }
        }
      }
      assertThat(all).containsExactly(5, 4, 3, 2, 1);
      assertThat(range).containsExactly(4, 3, 2);
    }
  }

  @Test
  void throwingCallbackAbortsItsTxn() {
    try (TempDir tempDir = new TempDir();
        Env env =
            builder()
                .mapSize(4, ByteUnit.MEBIBYTES)
                .maxDbs(1)
                .flags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final Comparator<MemorySegment> keyComparator =
          (o1, o2) -> {
            if (o1.byteSize() != Integer.BYTES || o2.byteSize() != Integer.BYTES) {
              throw new IllegalArgumentException("not an int");
            }
            return NATURAL.compare(o1, o2);
          };
      final Dbi db = open(env, "db", keyComparator);
      db.put(bb(1), bb(10));
      final Txn txn = env.txnWrite();
      db.put(txn, bb(2), bb(20));
      db.put(txn, MemorySegment.ofArray(new byte[] {3}), bb(30));
      assertThatThrownBy(txn::commit)
          .isInstanceOf(ComparatorException.class)
          .hasCauseInstanceOf(IllegalArgumentException.class);
      txn.close();
      try (Txn read = env.txnRead()) {
        assertThat(db.get(read, bb(1))).isNotNull();
        assertThat(db.get(read, bb(2))).isNull();
      }
    }
  }

  @Test
  void callbackKeysAreReadOnly() {
    try (TempDir tempDir = new TempDir();
        Env env =
            builder()
                .mapSize(4, ByteUnit.MEBIBYTES)
                .maxDbs(1)
                .flags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final List<Boolean> readOnly = new ArrayList<>();
      final Comparator<MemorySegment> keyComparator =
          (o1, o2) -> {
            readOnly.add(o1.isReadOnly() && o2.isReadOnly());
            return NATURAL.compare(o1, o2);
          };
      final Dbi db = open(env, "db", keyComparator);
      for (int i = 0; i < 10; i++) {
        db.put(bb(i), bb(i));
      }
      assertThat(readOnly).isNotEmpty().containsOnly(true);
    }
  }

  @Test
  void getDbiNamesKeepsUnnamedCallback() {
    try (TempDir tempDir = new TempDir();
        Env env =
            builder()
                .mapSize(4, ByteUnit.MEBIBYTES)
                .flags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final Dbi db =
          env.dbiBuilder()
              .unnamed()
              .callbackComparator(ignored -> TestUtils.reverse(NATURAL))
              .open();
      db.put(bb(0), bb(0));
      env.dbiNames();
      db.put(bb(1), bb(1));
      try (Txn txn = env.txnRead();
          Cursor cursor = db.openCursor(txn)) {
        assertThat(cursor.first()).isTrue();
        assertThat(getInt(cursor.key())).isEqualTo(1);
      }
    }
  }

  @Test
  void unnamedCallbackOutlivesClose() {
    try (TempDir tempDir = new TempDir();
        Env env =
            builder()
                .mapSize(4, ByteUnit.MEBIBYTES)
                .maxDbs(40)
                .flags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final AtomicInteger calls = new AtomicInteger();
      final Comparator<MemorySegment> counting =
          (o1, o2) -> {
            calls.incrementAndGet();
            return NATURAL.compare(o1, o2);
          };
      final Dbi unnamed = env.dbiBuilder().unnamed().callbackComparator(f -> counting).open();
      for (int i = 0; i < 20; i++) {
        open(env, "named" + i, NATURAL);
      }
      unnamed.close();
      final int before = calls.get();
      open(env, "last", NATURAL);
      assertThat(calls.get()).isGreaterThan(before);
    }
  }

  private static Dbi open(
      final Env env, final String name, final Comparator<MemorySegment> comparator) {
    return env.dbiBuilder()
        .name(name)
        .callbackComparator(ignored -> comparator)
        .flags(MDB_CREATE)
        .open();
  }
}
