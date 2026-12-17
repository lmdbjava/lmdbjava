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
import static org.lmdbjava.Env.create;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.getInt;

import java.lang.foreign.MemorySegment;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.lmdbjava.Dbi.ComparatorException;

/** Test callback comparators outlive the {@link Dbi} that set them. */
public final class CallbackComparatorTest {

  private static final Comparator<MemorySegment> NATURAL = KeyComparators.lexicographic();

  @Test
  void callbackOutlivesItsDbi() throws InterruptedException {
    try (TempDir tempDir = new TempDir();
        Env env =
            create()
                .setMapSize(4, ByteUnit.MEBIBYTES)
                .setMaxDbs(40)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final WeakReference<Dbi> reversed =
          new WeakReference<>(open(env, "reversed", NATURAL.reversed()));
      for (int i = 0; i < 20 && reversed.get() != null; i++) {
        System.gc();
        Thread.sleep(50);
      }
      final List<Dbi> natural = new ArrayList<>();
      for (int i = 0; i < 30; i++) {
        System.gc();
        natural.add(open(env, "natural" + i, NATURAL));
      }

      final Dbi again = env.createDbi().setDbName("reversed").withDefaultComparator().open();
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
            create()
                .setMapSize(4, ByteUnit.MEBIBYTES)
                .setMaxDbs(2)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final Dbi reversed = open(env, "reversed", NATURAL.reversed());
      for (int i = 1; i <= 5; i++) {
        reversed.put(bb(i), bb(i));
      }
      final Dbi again = env.createDbi().setDbName("reversed").withDefaultComparator().open();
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
            create()
                .setMapSize(4, ByteUnit.MEBIBYTES)
                .setMaxDbs(1)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final Dbi reversed = open(env, "reversed", NATURAL.reversed());
      try (Txn txn = env.txnWrite()) {
        reversed.drop(txn, true);
        txn.commit();
      }
      // One database slot, so LMDB reuses the dropped one with its default order
      final Dbi natural =
          env.createDbi()
              .setDbName("natural")
              .withDefaultComparator()
              .setDbiFlags(MDB_CREATE)
              .open();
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
  void unnamedReopenKeepsTheCallbackOrder() {
    try (TempDir tempDir = new TempDir();
        Env env =
            create()
                .setMapSize(4, ByteUnit.MEBIBYTES)
                .setMaxDbs(1)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      env.createDbi().withoutDbName().withCallbackComparator(f -> NATURAL.reversed()).open();
      // Opening the unnamed database again makes LMDB reset its comparator
      final Dbi again = env.createDbi().withoutDbName().withDefaultComparator().open();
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
            create()
                .setMapSize(4, ByteUnit.MEBIBYTES)
                .setMaxDbs(1)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final Dbi db =
          open(
              env,
              "db",
              (a, b) -> {
                if (a.byteSize() != Integer.BYTES || b.byteSize() != Integer.BYTES) {
                  throw new IllegalArgumentException("not an int");
                }
                return NATURAL.compare(a, b);
              });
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
            create()
                .setMapSize(4, ByteUnit.MEBIBYTES)
                .setMaxDbs(1)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final List<Boolean> readOnly = new ArrayList<>();
      final Dbi db =
          open(
              env,
              "db",
              (a, b) -> {
                readOnly.add(a.isReadOnly() && b.isReadOnly());
                return NATURAL.compare(a, b);
              });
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
            create()
                .setMapSize(4, ByteUnit.MEBIBYTES)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final Dbi db =
          env.createDbi().withoutDbName().withCallbackComparator(f -> NATURAL.reversed()).open();
      db.put(bb(0), bb(0));
      env.getDbiNames();
      db.put(bb(1), bb(1));
      try (Txn txn = env.txnRead();
          Cursor cursor = db.openCursor(txn)) {
        assertThat(cursor.first()).isTrue();
        assertThat(getInt(cursor.key())).isEqualTo(1);
      }
    }
  }

  @Test
  void unnamedCallbackOutlivesClose() throws InterruptedException {
    try (TempDir tempDir = new TempDir();
        Env env =
            create()
                .setMapSize(4, ByteUnit.MEBIBYTES)
                .setMaxDbs(40)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final AtomicInteger calls = new AtomicInteger();
      final Comparator<MemorySegment> counting =
          (a, b) -> {
            calls.incrementAndGet();
            return NATURAL.compare(a, b);
          };
      final WeakReference<Dbi> unnamed =
          new WeakReference<>(
              env.createDbi().withoutDbName().withCallbackComparator(f -> counting).open());
      for (int i = 0; i < 20; i++) {
        open(env, "named" + i, NATURAL);
      }
      unnamed.get().close();
      for (int i = 0; i < 20 && unnamed.get() != null; i++) {
        System.gc();
        Thread.sleep(50);
      }
      final int before = calls.get();
      open(env, "last", NATURAL);
      assertThat(calls.get()).isGreaterThan(before);
    }
  }

  private static Dbi open(
      final Env env, final String name, final Comparator<MemorySegment> comparator) {
    return env.createDbi()
        .setDbName(name)
        .withCallbackComparator(flags -> comparator)
        .setDbiFlags(MDB_CREATE)
        .open();
  }
}
