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
import static org.lmdbjava.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava.KeyRange.atLeastBackward;
import static org.lmdbjava.KeyRange.closedBackward;
import static org.lmdbjava.KeyRange.closedOpenBackward;
import static org.lmdbjava.KeyRange.greaterThanBackward;
import static org.lmdbjava.TestUtils.DB_1;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.lmdbjava.CursorIterable.KeyVal;

final class CursorIterableDupsortTest {

  private static final int[] KEYS = {0x01, 0x02, 0x80};

  private TempDir tempDir;
  private Dbi<ByteBuffer> db;
  private Env<ByteBuffer> env;

  @BeforeEach
  void beforeEach() {
    tempDir = new TempDir();
  }

  private void populate(final boolean unsigned) {
    final Path dir = tempDir.createTempDir();
    env = Env.create().setMaxDbs(1).open(dir);
    final DbiBuilder.Stage2<ByteBuffer> stage2 = env.createDbi().setDbName(DB_1);
    db =
        (unsigned
                ? stage2.withDefaultComparator()
                : stage2.withIteratorComparator(ignored -> ByteBuffer::compareTo))
            .setDbiFlags(MDB_CREATE, MDB_DUPSORT)
            .open();
    try (Txn<ByteBuffer> txn = env.txnWrite()) {
      for (final int key : KEYS) {
        for (int val = 1; val <= 3; val++) {
          db.put(txn, bb(key), bb(val));
        }
      }
      txn.commit();
    }
  }

  @AfterEach
  void afterEach() {
    env.close();
    tempDir.cleanup();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void atLeastBackwardStartsAtLastDuplicate(final boolean unsigned) {
    populate(unsigned);
    assertThat(iterate(atLeastBackward(bb(0x02))))
        .containsExactly("2/3", "2/2", "2/1", "1/3", "1/2", "1/1");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void closedBackwardStartsAtLastDuplicate(final boolean unsigned) {
    populate(unsigned);
    assertThat(iterate(closedBackward(bb(0x02), bb(0x01))))
        .containsExactly("2/3", "2/2", "2/1", "1/3", "1/2", "1/1");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void closedOpenBackwardStartsAtLastDuplicate(final boolean unsigned) {
    populate(unsigned);
    assertThat(iterate(closedOpenBackward(bb(0x02), bb(0x01))))
        .containsExactly("2/3", "2/2", "2/1");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void greaterThanBackwardSkipsStartKey(final boolean unsigned) {
    populate(unsigned);
    assertThat(iterate(greaterThanBackward(bb(0x02)))).containsExactly("1/3", "1/2", "1/1");
  }

  @Test
  void atLeastBackwardFromLastKeyUnsigned() {
    populate(true);
    assertThat(iterate(atLeastBackward(bb(0x80))))
        .containsExactly("80/3", "80/2", "80/1", "2/3", "2/2", "2/1", "1/3", "1/2", "1/1");
  }

  private List<String> iterate(final KeyRange<ByteBuffer> range) {
    final List<String> result = new ArrayList<>();
    try (Txn<ByteBuffer> txn = env.txnRead();
        CursorIterable<ByteBuffer> iterable = db.iterate(txn, range)) {
      for (final KeyVal<ByteBuffer> kv : iterable) {
        result.add(Integer.toHexString(kv.key().get(0) & 0xFF) + "/" + kv.val().get(0));
      }
    }
    return result;
  }

  private static ByteBuffer bb(final int value) {
    final ByteBuffer bb = ByteBuffer.allocateDirect(1);
    bb.put((byte) value).flip();
    return bb;
  }
}
