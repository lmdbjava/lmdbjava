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
import static org.lmdbjava.TestUtils.DB_1;
import static org.lmdbjava.TestUtils.bb;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests for {@link Dbi#forEach(Txn, EntryConsumer)} and its {@link KeyRange} overload. */
final class DbiForEachTest {

  private TempDir tempDir;
  private Env<ByteBuffer> env;
  private Dbi<ByteBuffer> dbi;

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
    dbi = env.openDbi(DB_1, MDB_CREATE);
    try (Txn<ByteBuffer> txn = env.txnWrite()) {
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
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      dbi.forEach(
          txn,
          (k, v) -> {
            keys.add(k.getInt(0));
            vals.add(v.getInt(0));
          });
    }
    assertThat(keys).containsExactly(1, 2, 3, 4, 5);
    assertThat(vals).containsExactly(10, 20, 30, 40, 50);
  }

  @Test
  void honoursKeyRange() {
    final List<Integer> keys = new ArrayList<>();
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      dbi.forEach(txn, KeyRange.closed(bb(2), bb(4)), (k, v) -> keys.add(k.getInt(0)));
    }
    assertThat(keys).containsExactly(2, 3, 4);
  }

  @Test
  void honoursBackwardKeyRange() {
    final List<Integer> keys = new ArrayList<>();
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      dbi.forEach(txn, KeyRange.closedBackward(bb(4), bb(2)), (k, v) -> keys.add(k.getInt(0)));
    }
    assertThat(keys).containsExactly(4, 3, 2);
  }

  @Test
  void exceptionStopsIterationAndClosesCursor() {
    final List<Integer> keys = new ArrayList<>();
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      final IllegalStateException failure = new IllegalStateException("stop");
      assertThatThrownBy(
              () ->
                  dbi.forEach(
                      txn,
                      (k, v) -> {
                        keys.add(k.getInt(0));
                        if (keys.size() == 2) {
                          throw failure;
                        }
                      }))
          .isSameAs(failure);
      // The cursor was closed, so the transaction can still be used for another iteration.
      keys.clear();
      dbi.forEach(txn, (k, v) -> keys.add(k.getInt(0)));
    }
    assertThat(keys).containsExactly(1, 2, 3, 4, 5);
  }

  @Test
  void nullConsumerIsRejected() {
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      assertThatThrownBy(() -> dbi.forEach(txn, null)).isInstanceOf(NullPointerException.class);
      assertThatThrownBy(() -> dbi.forEach(txn, KeyRange.all(), null))
          .isInstanceOf(NullPointerException.class);
    }
  }
}
