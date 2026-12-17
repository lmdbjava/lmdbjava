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
import static org.lmdbjava.TestUtils.DB_1;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.getInt;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests for {@link MemorySegmentDbi#forEach(Txn, EntryConsumer)} and its overloads. */
final class DbiForEachTest {

  private TempDir tempDir;
  private Env env;
  private MemorySegmentDbi dbi;

  @BeforeEach
  void beforeEach() {
    tempDir = new TempDir();
    final Path file = tempDir.createTempFile();
    env =
        builder()
            .mapSize(64, ByteUnit.MEBIBYTES)
            .maxReaders(2)
            .maxDbs(2)
            .flags(MDB_NOSUBDIR)
            .open(file);
    dbi = env.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();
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

  @Test
  void visitsEveryEntry() {
    final List<Integer> keys = new ArrayList<>();
    final List<Integer> vals = new ArrayList<>();
    try (Txn txn = env.txnRead()) {
      dbi.forEach(
          txn,
          (k, v) -> {
            keys.add(getInt(k));
            vals.add(getInt(v));
          });
    }
    assertThat(keys).containsExactly(1, 2, 3, 4, 5);
    assertThat(vals).containsExactly(10, 20, 30, 40, 50);
  }

  @Test
  void honoursKeyRange() {
    final List<Integer> keys = new ArrayList<>();
    try (Txn txn = env.txnRead()) {
      dbi.forEach(txn, MemorySegmentKeyRange.closed(bb(2), bb(4)), (k, v) -> keys.add(getInt(k)));
    }
    assertThat(keys).containsExactly(2, 3, 4);
  }

  @Test
  void honoursBackwardKeyRange() {
    final List<Integer> keys = new ArrayList<>();
    try (Txn txn = env.txnRead()) {
      dbi.forEach(
          txn, MemorySegmentKeyRange.closedBackward(bb(4), bb(2)), (k, v) -> keys.add(getInt(k)));
    }
    assertThat(keys).containsExactly(4, 3, 2);
  }

  @Test
  void exceptionStopsIterationAndClosesCursor() {
    final List<Integer> keys = new ArrayList<>();
    try (Txn txn = env.txnRead()) {
      final IllegalStateException failure = new IllegalStateException("stop");
      assertThatThrownBy(
              () ->
                  dbi.forEach(
                      txn,
                      (k, v) -> {
                        keys.add(getInt(k));
                        if (keys.size() == 2) {
                          throw failure;
                        }
                      }))
          .isSameAs(failure);
      // The cursor was closed, so the transaction can still be used for another iteration.
      keys.clear();
      dbi.forEach(txn, (k, v) -> keys.add(getInt(k)));
    }
    assertThat(keys).containsExactly(1, 2, 3, 4, 5);
  }

  @Test
  void nullConsumerIsRejected() {
    try (Txn txn = env.txnRead()) {
      assertThatThrownBy(() -> dbi.forEach(txn, (EntryConsumer) null))
          .isInstanceOf(NullPointerException.class);
      assertThatThrownBy(() -> dbi.forEach(txn, MemorySegmentKeyRange.all(), (EntryConsumer) null))
          .isInstanceOf(NullPointerException.class);
      assertThatThrownBy(() -> dbi.forEach(txn, (Consumer<MemorySegmentKeyVal>) null))
          .isInstanceOf(NullPointerException.class);
    }
  }

  @Test
  void entryActionVisitsEveryEntry() {
    final List<Integer> keys = new ArrayList<>();
    final List<Integer> vals = new ArrayList<>();
    try (Txn txn = env.txnRead()) {
      dbi.forEach(
          txn,
          kv -> {
            keys.add(getInt(kv.key()));
            vals.add(getInt(kv.val()));
          });
    }
    assertThat(keys).containsExactly(1, 2, 3, 4, 5);
    assertThat(vals).containsExactly(10, 20, 30, 40, 50);
  }

  @Test
  void entryActionHonoursKeyRange() {
    final List<Integer> keys = new ArrayList<>();
    try (Txn txn = env.txnRead()) {
      dbi.forEach(
          txn,
          MemorySegmentKeyRange.closedBackward(bb(4), bb(2)),
          kv -> keys.add(getInt(kv.key())));
    }
    assertThat(keys).containsExactly(4, 3, 2);
  }
}
