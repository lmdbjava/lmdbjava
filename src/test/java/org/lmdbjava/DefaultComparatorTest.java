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
import static org.lmdbjava.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava.TestUtils.bbNative;
import static org.lmdbjava.TestUtils.getNativeInt;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests the default comparator {@link MemorySegmentCursorIterable} uses for range bounds. */
final class DefaultComparatorTest {

  private TempDir tempDir;
  private Env env;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    env = Env.builder().mapSize(1, ByteUnit.MEBIBYTES).maxDbs(1).open(tempDir.createTempDir());
  }

  @AfterEach
  void after() {
    env.close();
    tempDir.cleanup();
  }

  // The comparator follows the flags LMDB stored, so a database created with MDB_INTEGERKEY and
  // reopened without it still compares its range bounds as integers.
  @Test
  void comparatorFollowsStoredFlags() {
    final MemorySegmentDbi created =
        env.dbiBuilder().name("db").defaultComparator().flags(MDB_CREATE, MDB_INTEGERKEY).open();
    for (final int key : new int[] {1, 2, 256}) {
      created.put(bbNative(key), bbNative(key));
    }
    final MemorySegmentDbi reopened = env.dbiBuilder().name("db").defaultComparator().open();
    final List<Integer> keys = new ArrayList<>();
    try (Txn txn = env.txnRead();
        MemorySegmentCursorIterable it =
            reopened.iterate(txn, MemorySegmentKeyRange.closed(bbNative(1), bbNative(2)))) {
      for (final MemorySegmentKeyVal kv : it) {
        keys.add(getNativeInt(kv.key()));
      }
    }
    // A byte-wise comparison would let 256 through on a little-endian machine.
    assertThat(keys).containsExactly(1, 2);
  }
}
