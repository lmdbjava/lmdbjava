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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;
import static org.lmdbjava2.TestUtils.ARENA;
import static org.lmdbjava2.TestUtils.bytes;
import static org.lmdbjava2.TestUtils.getBytes;

import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests for the {@link Env} read and write helpers that run a lambda in a transaction. */
final class EnvTxnHelpersTest {

  private static final byte[] K1 = {1};
  private static final byte[] K2 = {2};
  private static final byte[] V1 = {10};
  private static final byte[] V2 = {20};

  private TempDir tempDir;
  private Env env;
  private Dbi dbi;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    env =
        Env.create(ARENA)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .open(tempDir.createTempDir());
    dbi = env.createDbi().setDbName("db").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
  }

  @AfterEach
  void after() {
    env.close();
    tempDir.cleanup();
  }

  private byte[] get(final byte[] key) {
    try (Txn txn = env.txnRead()) {
      return getBytes(TestUtils.get(dbi, txn, bytes(key)));
    }
  }

  @Test
  void writeCommits() {
    env.write(txn -> dbi.put(txn, bytes(K1), bytes(V1)));
    assertThat(get(K1)).isEqualTo(V1);
  }

  @Test
  void writeValueCommitsAndReturnsResult() {
    final boolean added = env.writeValue(txn -> dbi.put(txn, bytes(K1), bytes(V1)));
    assertThat(added).isTrue();
    assertThat(get(K1)).isEqualTo(V1);
  }

  @Test
  void writeAbortsWhenWorkThrows() {
    final RuntimeException failure = new RuntimeException("discard");
    assertThatThrownBy(
            () ->
                env.write(
                    txn -> {
                      dbi.put(txn, bytes(K1), bytes(V1));
                      throw failure;
                    }))
        .isSameAs(failure);
    assertThat(get(K1)).isNull();
  }

  @Test
  void writeValueAbortsWhenWorkThrows() {
    final RuntimeException failure = new RuntimeException("discard");
    assertThatThrownBy(
            () ->
                env.writeValue(
                    txn -> {
                      dbi.put(txn, bytes(K1), bytes(V1));
                      throw failure;
                    }))
        .isSameAs(failure);
    assertThat(get(K1)).isNull();
  }

  @Test
  void writeAllowsWorkToCommitOrAbortItself() {
    env.write(
        txn -> {
          dbi.put(txn, bytes(K1), bytes(V1));
          txn.commit();
        });
    env.write(
        txn -> {
          dbi.put(txn, bytes(K2), bytes(V2));
          txn.abort();
        });
    assertThat(get(K1)).isEqualTo(V1);
    assertThat(get(K2)).isNull();
  }

  @Test
  void readRunsInAReadOnlyTransactionThatIsThenClosed() {
    env.write(txn -> dbi.put(txn, bytes(K1), bytes(V1)));
    final AtomicReference<Txn> seen = new AtomicReference<>();
    final AtomicReference<byte[]> value = new AtomicReference<>();
    env.read(
        txn -> {
          seen.set(txn);
          value.set(getBytes(TestUtils.get(dbi, txn, bytes(K1))));
        });
    assertThat(value.get()).isEqualTo(V1);
    assertThat(seen.get().isReadOnly()).isTrue();
    assertThat(seen.get().getState()).isEqualTo(Txn.State.RELEASED);
  }

  @Test
  void readValueReturnsResultAndClosesTransaction() {
    env.write(txn -> dbi.put(txn, bytes(K1), bytes(V1)));
    final AtomicReference<Txn> seen = new AtomicReference<>();
    final byte[] value =
        env.readValue(
            txn -> {
              seen.set(txn);
              return getBytes(TestUtils.get(dbi, txn, bytes(K1)));
            });
    assertThat(value).isEqualTo(V1);
    assertThat(seen.get().getState()).isEqualTo(Txn.State.RELEASED);
  }

  @Test
  void readClosesTransactionWhenWorkThrows() {
    final AtomicReference<Txn> seen = new AtomicReference<>();
    assertThatThrownBy(
            () ->
                env.read(
                    txn -> {
                      seen.set(txn);
                      throw new IllegalStateException();
                    }))
        .isInstanceOf(IllegalStateException.class);
    assertThat(seen.get().getState()).isEqualTo(Txn.State.RELEASED);
  }

  @Test
  void readCannotWrite() {
    assertThatThrownBy(() -> env.read(txn -> dbi.put(txn, bytes(K1), bytes(V1))))
        .isInstanceOf(LmdbException.class);
  }

  @Test
  void nullWorkIsRejected() {
    assertThatThrownBy(() -> env.read(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> env.readValue(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> env.write(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> env.writeValue(null)).isInstanceOf(NullPointerException.class);
  }
}
