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

import static java.util.Arrays.asList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava.Env.create;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.GetOp.MDB_SET_KEY;
import static org.lmdbjava.GetOp.MDB_SET_RANGE;
import static org.lmdbjava.PutFlags.MDB_APPEND;
import static org.lmdbjava.PutFlags.MDB_NOOVERWRITE;
import static org.lmdbjava.TestUtils.DB_1;
import static org.lmdbjava.TestUtils.DB_2;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.bbNative;
import static org.lmdbjava.TestUtils.getNativeLong;
import static org.lmdbjava.TestUtils.getString;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Test the primitive {@code long} key overloads on {@link Dbi} and {@link Cursor}. */
final class DbiLongKeyTest {

  private TempDir tempDir;
  private Env<ByteBuffer> env;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    final Path file = tempDir.createTempFile();
    env =
        create()
            .setMapSize(16, ByteUnit.MEBIBYTES)
            .setMaxReaders(2)
            .setMaxDbs(2)
            .setEnvFlags(MDB_NOSUBDIR)
            .open(file);
  }

  @AfterEach
  void after() {
    env.close();
    tempDir.cleanup();
  }

  private Dbi<ByteBuffer> integerKeyDbi() {
    return env.createDbi()
        .setDbName(DB_1)
        .withDefaultComparator()
        .setDbiFlags(MDB_CREATE, MDB_INTEGERKEY)
        .open();
  }

  private Dbi<ByteBuffer> byteOrderedDbi() {
    return env.createDbi().setDbName(DB_2).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
  }

  @Test
  void putAndGetRoundTrip() {
    final Dbi<ByteBuffer> dbi = integerKeyDbi();
    dbi.put(42L, bb("forty two"));
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      assertThat(getString(dbi.get(txn, 42L))).isEqualTo("forty two");
      assertThat(dbi.get(txn, 43L)).isNull();
    }
  }

  /** A long key must land on disk exactly as a hand-encoded native order buffer would. */
  @Test
  void longKeysInteroperateWithBufferKeys() {
    final Dbi<ByteBuffer> dbi = integerKeyDbi();
    dbi.put(7L, bb("written as a long"));
    dbi.put(bbNative(8L), bb("written as a buffer"));

    try (Txn<ByteBuffer> txn = env.txnRead()) {
      assertThat(getString(dbi.get(txn, bbNative(7L)))).isEqualTo("written as a long");
      assertThat(getString(dbi.get(txn, 8L))).isEqualTo("written as a buffer");
    }
  }

  @Test
  void deleteAndReserve() {
    final Dbi<ByteBuffer> dbi = integerKeyDbi();
    dbi.put(1L, bb("one"));
    assertThat(dbi.delete(1L)).isTrue();
    assertThat(dbi.delete(1L)).isFalse();

    try (Txn<ByteBuffer> txn = env.txnWrite()) {
      final ByteBuffer reserved = dbi.reserve(txn, 2L, Long.BYTES);
      reserved.putLong(99L);
      txn.commit();
    }
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      assertThat(dbi.get(txn, 2L).getLong()).isEqualTo(99L);
    }
  }

  /** LMDB orders integer keys as unsigned, so negative longs sort after positive ones. */
  @Test
  void keysAreOrderedAsUnsigned() {
    final Dbi<ByteBuffer> dbi = integerKeyDbi();
    final List<Long> keys = asList(-1L, 0L, 1L, Long.MIN_VALUE, Long.MAX_VALUE);
    try (Txn<ByteBuffer> txn = env.txnWrite()) {
      for (final Long key : keys) {
        dbi.put(txn, key, bb("v"));
      }
      txn.commit();
    }

    final List<Long> actual = new ArrayList<>();
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      dbi.forEach(txn, (key, val) -> actual.add(getNativeLong(key)));
    }
    assertThat(actual).containsExactly(0L, 1L, Long.MAX_VALUE, Long.MIN_VALUE, -1L);
  }

  /** MDB_APPEND needs keys ascending in LMDB's unsigned order, not Java's signed order. */
  @Test
  void appendFollowsUnsignedOrder() {
    final Dbi<ByteBuffer> dbi = integerKeyDbi();
    // MDB_NOOVERWRITE makes LMDB report an out of order key as false rather than throwing
    final PutFlagSet append = PutFlagSet.of(MDB_APPEND, MDB_NOOVERWRITE);
    try (Txn<ByteBuffer> txn = env.txnWrite()) {
      assertThat(dbi.put(txn, 1L, bb("a"), append)).isTrue();
      assertThat(dbi.put(txn, 2L, bb("b"), append)).isTrue();
      // -1L is unsigned 0xFFFF... so it is greater than 2L and appends cleanly
      assertThat(dbi.put(txn, -1L, bb("c"), append)).isTrue();
      // 3L ascends in signed order but is now out of unsigned order, so nothing is stored
      assertThat(dbi.put(txn, 3L, bb("d"), append)).isFalse();
      txn.commit();
    }
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      assertThat(dbi.get(txn, 3L)).isNull();
    }
  }

  @Test
  void cursorTakesAndReturnsLongKeys() {
    final Dbi<ByteBuffer> dbi = integerKeyDbi();
    try (Txn<ByteBuffer> txn = env.txnWrite()) {
      dbi.put(txn, 10L, bb("ten"));
      dbi.put(txn, 20L, bb("twenty"));
      txn.commit();
    }

    try (Txn<ByteBuffer> txn = env.txnRead();
        Cursor<ByteBuffer> cursor = dbi.openCursor(txn)) {
      assertThat(cursor.get(20L, MDB_SET_KEY)).isTrue();
      assertThat(cursor.keyAsLong()).isEqualTo(20L);
      assertThat(getString(cursor.val())).isEqualTo("twenty");

      assertThat(cursor.get(15L, MDB_SET_RANGE)).isTrue();
      assertThat(cursor.keyAsLong()).isEqualTo(20L);

      assertThat(cursor.get(21L, MDB_SET_KEY)).isFalse();
    }

    try (Txn<ByteBuffer> txn = env.txnWrite()) {
      try (Cursor<ByteBuffer> cursor = dbi.openCursor(txn)) {
        assertThat(cursor.put(30L, bb("thirty"))).isTrue();
      }
      txn.commit();
    }
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      assertThat(getString(dbi.get(txn, 30L))).isEqualTo("thirty");
    }
  }

  /** Ranges still take buffers, which the proxy can mint from a long. */
  /** A long range and a long key read back, with no buffer built by hand on either side. */
  @Test
  void keyRangesFromLongs() {
    final Dbi<ByteBuffer> dbi = integerKeyDbi();
    try (Txn<ByteBuffer> txn = env.txnWrite()) {
      for (long key = 1; key <= 10; key++) {
        dbi.put(txn, key, bb("v"));
      }
      txn.commit();
    }

    final List<Long> found = new ArrayList<>();
    try (Txn<ByteBuffer> txn = env.txnRead();
        CursorIterable<ByteBuffer> iterable = dbi.iterate(txn, KeyRange.closedLong(3L, 6L))) {
      for (final CursorIterable.KeyVal<ByteBuffer> keyVal : iterable) {
        found.add(keyVal.keyAsLong());
      }
    }
    assertThat(found).containsExactly(3L, 4L, 5L, 6L);
  }

  @Test
  void longMethodsRejectDatabasesWithoutIntegerKey() {
    final Dbi<ByteBuffer> dbi = byteOrderedDbi();
    try (Txn<ByteBuffer> txn = env.txnWrite();
        Cursor<ByteBuffer> cursor = dbi.openCursor(txn)) {
      assertThatThrownBy(() -> dbi.get(txn, 1L))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("MDB_INTEGERKEY");
      assertThatThrownBy(() -> dbi.put(txn, 1L, bb("v"))).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> dbi.delete(txn, 1L)).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> dbi.reserve(txn, 1L, 4)).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> cursor.get(1L, MDB_SET_KEY))
          .isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> cursor.put(1L, bb("v"))).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(cursor::keyAsLong).isInstanceOf(IllegalStateException.class);
    }
  }

  /**
   * LMDB keeps the flags a database was created with, whatever the caller later asks for, so the
   * guard must follow the stored flags rather than the requested ones.
   */
  @Test
  void guardFollowsStoredFlagsNotRequestedFlags() {
    integerKeyDbi().close();
    final Dbi<ByteBuffer> reopened =
        env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    reopened.put(5L, bb("still an integer key database"));
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      assertThat(getString(reopened.get(txn, 5L))).isEqualTo("still an integer key database");
    }

    byteOrderedDbi().close();
    final Dbi<ByteBuffer> notInteger =
        env.createDbi()
            .setDbName(DB_2)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_INTEGERKEY)
            .open();
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      assertThatThrownBy(() -> notInteger.get(txn, 5L)).isInstanceOf(IllegalStateException.class);
    }
  }

  @Test
  void worksWithDupsort() {
    final Dbi<ByteBuffer> dbi =
        env.createDbi()
            .setDbName(DB_1)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_INTEGERKEY, MDB_DUPSORT)
            .open();
    try (Txn<ByteBuffer> txn = env.txnWrite()) {
      dbi.put(txn, 1L, bb("a"));
      dbi.put(txn, 1L, bb("b"));
      dbi.put(txn, 2L, bb("c"));
      txn.commit();
    }
    try (Txn<ByteBuffer> txn = env.txnRead();
        Cursor<ByteBuffer> cursor = dbi.openCursor(txn)) {
      assertThat(cursor.get(1L, MDB_SET_KEY)).isTrue();
      assertThat(cursor.count()).isEqualTo(2);
      assertThat(cursor.keyAsLong()).isEqualTo(1L);
    }
    try (Txn<ByteBuffer> txn = env.txnWrite()) {
      assertThat(dbi.delete(txn, 1L, bb("a"))).isTrue();
      assertThat(dbi.delete(txn, 1L, bb("a"))).isFalse();
      txn.commit();
    }
  }

  /** A 4 byte integer key database is legal, so reading its keys as longs must not succeed. */
  @Test
  void keyAsLongRejectsIntSizedKeys() {
    final Dbi<ByteBuffer> dbi = integerKeyDbi();
    dbi.put(bbNative(1), bb("four byte key"));
    try (Txn<ByteBuffer> txn = env.txnRead();
        Cursor<ByteBuffer> cursor = dbi.openCursor(txn)) {
      assertThat(cursor.first()).isTrue();
      assertThatThrownBy(cursor::keyAsLong)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("not a long");
    }
  }
}
