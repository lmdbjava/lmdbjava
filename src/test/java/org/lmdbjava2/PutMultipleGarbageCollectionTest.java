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
import static java.nio.ByteOrder.BIG_ENDIAN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;
import static org.lmdbjava2.DbiFlags.MDB_DUPFIXED;
import static org.lmdbjava2.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava2.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava2.PutFlags.MDB_MULTIPLE;
import static org.lmdbjava2.TestUtils.bb;
import static org.lmdbjava2.TestUtils.getInt;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Replaces the old <code>KeyValTest</code>, which checked that the native copy <code>putMultiple
 * </code> made of a byte array outlived a garbage collection. lmdbjava2 makes no copy: LMDB reads
 * the caller's segment. So this checks that a values segment nobody else references stays valid
 * through a collection that runs after it is written into the <code>MDB_val</code>s and before LMDB
 * reads it, with freed native memory reused and overwritten meanwhile.
 */
public final class PutMultipleGarbageCollectionTest {

  private static final ValueLayout.OfInt BE_INT = JAVA_INT_UNALIGNED.withOrder(BIG_ENDIAN);
  private static final int ELEMENTS = 100;

  @Test
  void valuesOutliveGarbageCollectionDuringTheCall() {
    try (TempDir tempDir = new TempDir();
        Arena arena = Arena.ofShared();
        Env env = Env.builder().arena(arena).flags(MDB_NOSUBDIR).open(tempDir.createTempFile())) {
      final Dbi db =
          env.dbiBuilder()
              .name("multi")
              .defaultComparator()
              .flags(DbiFlagSet.of(MDB_CREATE, MDB_DUPSORT, MDB_DUPFIXED))
              .open();

      // The flag set's mask is read after the values are written into the MDB_vals and before
      // mdb_cursor_put, so collect and reuse freed native memory there
      final List<MemorySegment> held = new ArrayList<>();
      final CollectingPutFlagSet collecting =
          new CollectingPutFlagSet(
              MDB_MULTIPLE, () -> reuseFreedNativeMemory(arena, ELEMENTS * Integer.BYTES, held));

      try (Txn txn = env.txnWrite()) {
        // A write cursor must close before its transaction commits
        try (Cursor c = db.openCursor(txn)) {
          putValues(c, collecting);
        }
        txn.commit();
      }
      assertThat(collecting.masksRead()).isOne();
      assertThat(held).hasSize(200);

      try (Txn txn = env.txnRead();
          Cursor c = db.openCursor(txn)) {
        assertThat(c.first()).isTrue();
        assertThat(c.count()).isEqualTo(ELEMENTS);
        for (int i = 0; i < ELEMENTS; i++) {
          assertThat(getInt(c.val())).as("value %d", i).isEqualTo(i);
          assertThat(c.next()).isEqualTo(i < ELEMENTS - 1);
        }
      }
    }
  }

  /** Puts the values from an automatic-arena segment that is dropped when this returns. */
  private static void putValues(final Cursor c, final PutFlagSet flags) {
    final MemorySegment values = Arena.ofAuto().allocate((long) ELEMENTS * Integer.BYTES);
    for (int i = 0; i < ELEMENTS; i++) {
      values.set(BE_INT, (long) i * Integer.BYTES, i);
    }
    c.putMultiple(bb(1), values, Integer.BYTES, ELEMENTS, flags);
  }

  /**
   * Collects garbage, then fills newly allocated native memory of the given size with -1, so a
   * native segment freed by the collection is likely overwritten, as the old test's helper did.
   */
  private static void reuseFreedNativeMemory(
      final Arena arena, final int size, final List<MemorySegment> held) {
    for (int i = 0; i < 5; i++) {
      System.gc();
      try {
        Thread.sleep(20);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
    for (int i = 0; i < 200; i++) {
      held.add(arena.allocate(size).fill((byte) -1));
    }
  }
}
