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
import static org.lmdbjava.Env.create;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.TestUtils.DB_1;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.getInt;

import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests for {@link Dbi#stream(Txn)} and {@link Dbi#stream(Txn, KeyRange)}. */
final class DbiStreamTest {

  private TempDir tempDir;
  private Env env;
  private Dbi dbi;

  @BeforeEach
  void beforeEach() {
    tempDir = new TempDir();
    final Path file = tempDir.createTempFile();
    env =
        create()
            .setMapSize(64, ByteUnit.MEBIBYTES)
            .setMaxReaders(2)
            .setMaxDbs(2)
            .setEnvFlags(MDB_NOSUBDIR)
            .open(file);
    dbi = env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    try (Txn txn = env.txnWrite()) {
      for (int i = 1; i <= 5; i++) {
        dbi.put(txn, bb(i), bb(i * 10));
      }
      txn.commit();
    }
  }

  @AfterEach
  void afterEach() {
    env.close();
    tempDir.cleanup();
  }

  private static List<Integer> keys(final Stream<CursorIterable.KeyVal> stream) {
    return stream.map(kv -> getInt(kv.key())).collect(Collectors.toList());
  }

  @Test
  void streamsEveryEntryInKeyOrder() {
    try (Txn txn = env.txnRead();
        Stream<CursorIterable.KeyVal> stream = dbi.stream(txn)) {
      assertThat(stream.map(kv -> getInt(kv.key()) + ":" + getInt(kv.val())))
          .containsExactly("1:10", "2:20", "3:30", "4:40", "5:50");
    }
  }

  @Test
  void honoursForwardAndBackwardRanges() {
    try (Txn txn = env.txnRead()) {
      try (Stream<CursorIterable.KeyVal> stream = dbi.stream(txn, KeyRange.closed(bb(2), bb(4)))) {
        assertThat(keys(stream)).containsExactly(2, 3, 4);
      }
      try (Stream<CursorIterable.KeyVal> stream =
          dbi.stream(txn, KeyRange.closedBackward(bb(4), bb(2)))) {
        assertThat(keys(stream)).containsExactly(4, 3, 2);
      }
    }
  }

  @Test
  void isLazyAndStopsEarly() {
    try (Txn txn = env.txnRead();
        Stream<CursorIterable.KeyVal> stream = dbi.stream(txn)) {
      assertThat(stream.map(kv -> getInt(kv.key())).filter(k -> k > 2).findFirst()).contains(3);
    }
  }

  @Test
  void closingTheStreamClosesItsCursor() {
    try (Txn txn = env.txnWrite()) {
      try (Stream<CursorIterable.KeyVal> stream = dbi.stream(txn)) {
        assertThat(stream.count()).isEqualTo(5);
      }
      // With the cursor closed, the write transaction can still be committed.
      dbi.put(txn, bb(6), bb(60));
      txn.commit();
    }
    try (Txn txn = env.txnRead();
        Stream<CursorIterable.KeyVal> stream = dbi.stream(txn)) {
      assertThat(stream.count()).isEqualTo(6);
    }
  }

  // Every element is the same reused holder, so the spliterator must never hand a batch of them to
  // another part of the pipeline. The JDK's iterator spliterator would, giving [5, 5, 5, 5, 5].
  @Test
  void neverSplits() {
    try (Txn txn = env.txnRead();
        Stream<CursorIterable.KeyVal> stream = dbi.stream(txn)) {
      assertThat(stream.spliterator().trySplit()).isNull();
    }
  }

  @Test
  void copiesCanBeSorted() {
    try (Txn txn = env.txnRead();
        Stream<CursorIterable.KeyVal> stream = dbi.stream(txn)) {
      assertThat(
              stream
                  .map(kv -> getInt(kv.key()))
                  .sorted(Comparator.reverseOrder())
                  .collect(Collectors.toList()))
          .containsExactly(5, 4, 3, 2, 1);
    }
  }
}
