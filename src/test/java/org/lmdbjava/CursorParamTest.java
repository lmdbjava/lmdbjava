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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava.Env.create;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.GetOp.MDB_SET_KEY;
import static org.lmdbjava.GetOp.MDB_SET_RANGE;
import static org.lmdbjava.PutFlags.MDB_NOOVERWRITE;
import static org.lmdbjava.SeekOp.MDB_FIRST;
import static org.lmdbjava.SeekOp.MDB_LAST;
import static org.lmdbjava.SeekOp.MDB_NEXT;
import static org.lmdbjava.SeekOp.MDB_PREV;
import static org.lmdbjava.TestUtils.DB_1;
import static org.lmdbjava.TestUtils.INT_BE;
import static org.lmdbjava.TestUtils.getBytes;
import static org.lmdbjava.TestUtils.getInt;

import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.function.IntFunction;
import java.util.stream.Stream;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** Test {@link Cursor} with native and heap segments. */
public final class CursorParamTest {

  static Stream<Arguments> segments() {
    return Stream.of(
        Arguments.argumentSet("native", (IntFunction<MemorySegment>) TestUtils::bb),
        Arguments.argumentSet(
            "heap",
            (IntFunction<MemorySegment>) v -> MemorySegment.ofArray(getBytes(TestUtils.bb(v)))));
  }

  @ParameterizedTest
  @MethodSource("segments")
  void execute(final IntFunction<MemorySegment> set, @TempDir final Path tmp) {
    try (Env env =
        create()
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxReaders(1)
            .setMaxDbs(1)
            .setEnvFlags(MDB_NOSUBDIR)
            .open(tmp.resolve("db"))) {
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
        c.put(set.apply(1), set.apply(2), MDB_NOOVERWRITE);
        c.put(set.apply(3), set.apply(4));
        c.put(set.apply(5), set.apply(6));
        c.reserve(set.apply(7), Integer.BYTES).set(INT_BE, 0, 8);

        // check MDB_SET operations
        assertThat(c.get(set.apply(3), MDB_SET_KEY)).isTrue();
        assertThat(getInt(c.key())).isEqualTo(3);
        assertThat(getInt(c.val())).isEqualTo(4);
        assertThat(c.get(set.apply(6), MDB_SET_RANGE)).isTrue();
        assertThat(getInt(c.key())).isEqualTo(7);
        assertThat(getInt(c.val())).isEqualTo(8);
        assertThat(c.get(set.apply(999), MDB_SET_KEY)).isFalse();

        // check MDB navigation operations
        assertThat(c.seek(MDB_LAST)).isTrue();
        final int mdb1 = getInt(c.key());
        final int mdb2 = getInt(c.val());

        assertThat(c.seek(MDB_PREV)).isTrue();
        final int mdb3 = getInt(c.key());
        final int mdb4 = getInt(c.val());

        assertThat(c.seek(MDB_NEXT)).isTrue();
        final int mdb5 = getInt(c.key());
        final int mdb6 = getInt(c.val());

        assertThat(c.seek(MDB_FIRST)).isTrue();
        final int mdb7 = getInt(c.key());
        final int mdb8 = getInt(c.val());

        // assert afterwards to ensure memory address from LMDB
        // are valid within same txn and across cursor movement
        assertThat(mdb1).isEqualTo(7);
        assertThat(mdb2).isEqualTo(8);
        assertThat(mdb3).isEqualTo(5);
        assertThat(mdb4).isEqualTo(6);
        assertThat(mdb5).isEqualTo(7);
        assertThat(mdb6).isEqualTo(8);
        assertThat(mdb7).isEqualTo(1);
        assertThat(mdb8).isEqualTo(2);
      }
    }
  }
}
