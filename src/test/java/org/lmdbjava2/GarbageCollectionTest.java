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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

/**
 * Checks that a key and value nobody else references survive a garbage collection in the middle of
 * a put: after they are written into the <code>MDB_val</code>s and before LMDB reads them.
 */
class GarbageCollectionTest {

  private static final String DB_NAME = "my DB";
  private static final String KEY_PREFIX = "Uncorruptedkey";
  private static final String VAL_PREFIX = "Uncorruptedval";

  @Test
  void buffersNotGarbageCollectedTest() {
    try (final TempDir tempDir = new TempDir();
        Arena arena = Arena.ofShared()) {
      final Path dir = tempDir.createTempDir();
      try (Env env = Env.create(arena).setMapSize(2_085_760_999).setMaxDbs(1).open(dir)) {
        final Dbi db =
            env.createDbi()
                .setDbName(DB_NAME)
                .withDefaultComparator()
                .setDbiFlags(MDB_CREATE)
                .open();

        try (Txn txn = env.txnWrite()) {
          for (int i = 0; i < 5_000; i++) {
            putBuffer(db, txn, i, PutFlagSet.EMPTY);
          }
          txn.commit();
        }

        // The old test made the static MaskedFlag.mask call System.gc(). lmdbjava2's put never
        // calls it without flags; it reads the flag set's mask after writing the key and value
        // into the MDB_vals and before calling mdb_put, so a flag set that collects there does
        // the same.
        final CollectingPutFlagSet collecting =
            new CollectingPutFlagSet(PutFlagSet.EMPTY, System::gc);
        final int gcRecordWrites = Integer.getInteger("gcRecordWrites", 50);
        try (Txn txn = env.txnWrite()) {
          for (int i = 0; i < gcRecordWrites; i++) {
            putBuffer(db, txn, i, collecting);
          }
          txn.commit();
        }
        assertThat(collecting.masksRead()).isEqualTo(gcRecordWrites);

        // Find corrupt keys
        try (Txn txn = env.txnRead();
            Cursor c = db.openCursor(txn)) {
          for (boolean found = c.first(); found; found = c.next()) {
            assertThat(new String(c.key().toArray(JAVA_BYTE), UTF_8)).startsWith(KEY_PREFIX);
            assertThat(new String(c.val().toArray(JAVA_BYTE), UTF_8)).startsWith(VAL_PREFIX);
          }
        }
      }
    }
  }

  /** Puts a key and value held only in automatic-arena segments that are dropped afterwards. */
  private static void putBuffer(final Dbi db, final Txn txn, final int i, final PutFlagSet flags) {
    final MemorySegment key = Arena.ofAuto().allocate(24);
    final MemorySegment val = Arena.ofAuto().allocate(24);
    final byte[] k = (KEY_PREFIX + i).getBytes(UTF_8);
    final byte[] v = (VAL_PREFIX + i).getBytes(UTF_8);
    MemorySegment.copy(k, 0, key, JAVA_BYTE, 0, k.length);
    MemorySegment.copy(v, 0, val, JAVA_BYTE, 0, v.length);
    db.put(txn, key.asSlice(0, k.length), val.asSlice(0, v.length), flags);
  }
}
