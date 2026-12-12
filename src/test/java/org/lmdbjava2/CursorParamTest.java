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

import static java.lang.Integer.BYTES;
import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.nio.ByteOrder.BIG_ENDIAN;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;
import static org.lmdbjava2.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava2.Env.create;
import static org.lmdbjava2.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava2.GetOp.MDB_SET_KEY;
import static org.lmdbjava2.GetOp.MDB_SET_RANGE;
import static org.lmdbjava2.PutFlags.MDB_NOOVERWRITE;
import static org.lmdbjava2.SeekOp.MDB_FIRST;
import static org.lmdbjava2.SeekOp.MDB_LAST;
import static org.lmdbjava2.SeekOp.MDB_NEXT;
import static org.lmdbjava2.SeekOp.MDB_PREV;
import static org.lmdbjava2.TestUtils.ARENA;
import static org.lmdbjava2.TestUtils.DB_1;
import static org.lmdbjava2.TestUtils.bb;
import static org.lmdbjava2.TestUtils.getInt;

import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Cursor gets, seeks, puts and reserve, end to end.
 *
 * <p>The old test ran this once per buffer proxy. There is one buffer type here, the native <code>
 * MemorySegment</code>, so it runs once; the byte-array runner's put in place of reserve is not
 * needed.
 */
public final class CursorParamTest {

  @Test
  void execute(@TempDir final Path tmp) {
    try (Env env = env(tmp)) {
      assertThat(env.getDbiNames()).isEmpty();
      final Dbi db =
          env.createDbi()
              .setDbName(DB_1)
              .withDefaultComparator()
              .setDbiFlags(MDB_CREATE, MDB_DUPSORT)
              .open();
      assertThat(env.getDbiNames().get(0)).isEqualTo(DB_1.getBytes(UTF_8));
      try (Txn txn = env.txnWrite();
          Cursor c = db.openCursor(txn)) {
        // populate data
        c.put(bb(1), bb(2), PutFlagSet.of(MDB_NOOVERWRITE));
        c.put(bb(3), bb(4));
        c.put(bb(5), bb(6));
        final MemorySegment valForKey7 = c.reserve(bb(7), BYTES);
        valForKey7.set(JAVA_INT_UNALIGNED.withOrder(BIG_ENDIAN), 0, 8);

        // check MDB_SET operations
        assertThat(c.get(bb(3), MDB_SET_KEY)).isTrue();
        assertThat(getInt(c.key())).isEqualTo(3);
        assertThat(getInt(c.val())).isEqualTo(4);
        assertThat(c.get(bb(6), MDB_SET_RANGE)).isTrue();
        assertThat(getInt(c.key())).isEqualTo(7);
        assertThat(getInt(c.val())).isEqualTo(8);
        assertThat(c.get(bb(999), MDB_SET_KEY)).isFalse();

        // check MDB navigation operations
        assertThat(c.seek(MDB_LAST)).isTrue();
        final MemorySegment lastKey = c.key();
        final MemorySegment lastVal = c.val();

        assertThat(c.seek(MDB_PREV)).isTrue();
        final MemorySegment prevKey = c.key();
        final MemorySegment prevVal = c.val();

        assertThat(c.seek(MDB_NEXT)).isTrue();
        final MemorySegment nextKey = c.key();
        final MemorySegment nextVal = c.val();

        assertThat(c.seek(MDB_FIRST)).isTrue();
        final MemorySegment firstKey = c.key();
        final MemorySegment firstVal = c.val();

        // Read afterwards, so the segments over LMDB's memory must stay valid within the
        // transaction and across cursor movement
        assertThat(getInt(lastKey)).isEqualTo(7);
        assertThat(getInt(lastVal)).isEqualTo(8);
        assertThat(getInt(prevKey)).isEqualTo(5);
        assertThat(getInt(prevVal)).isEqualTo(6);
        assertThat(getInt(nextKey)).isEqualTo(7);
        assertThat(getInt(nextVal)).isEqualTo(8);
        assertThat(getInt(firstKey)).isEqualTo(1);
        assertThat(getInt(firstVal)).isEqualTo(2);
      }
    }
  }

  private static Env env(final Path tmp) {
    return create(ARENA)
        .setMapSize(1, ByteUnit.MEBIBYTES)
        .setMaxReaders(1)
        .setMaxDbs(1)
        .setEnvFlags(MDB_NOSUBDIR)
        .open(tmp.resolve("db"));
  }
}
