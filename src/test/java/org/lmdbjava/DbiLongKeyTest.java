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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.TestUtils.DB_1;
import static org.lmdbjava.TestUtils.DB_2;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.bbNative;
import static org.lmdbjava.TestUtils.getString;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests {@link LongDbi} and the {@code long} overloads of {@link Cursor}. */
public final class DbiLongKeyTest {

  private TempDir tempDir;
  private Env env;

  @BeforeEach
  public void before() throws IOException {
    tempDir = new TempDir();
    env =
        Env.builder()
            .mapSize(256, ByteUnit.KIBIBYTES)
            .maxReaders(1)
            .maxDbs(2)
            .flags(MDB_NOSUBDIR)
            .open(tempDir.createTempFile());
  }

  @AfterEach
  public void after() {
    env.close();
    tempDir.cleanup();
  }

  private LongDbi longDbi() {
    return env.dbiBuilder().name(DB_1).longKeys().defaultComparator().flags(MDB_CREATE).open();
  }

  /**
   * The niche, explicitly-{@code MDB_INTEGERKEY} {@link MemorySegmentDbi}, for {@link Cursor}'s own
   * {@code long} overloads, independent of {@link LongDbi}.
   */
  private MemorySegmentDbi explicitIntegerKeyDbi() {
    return env.dbiBuilder()
        .name(DB_1)
        .defaultComparator()
        .flags(DbiFlagSet.of(MDB_CREATE, MDB_INTEGERKEY))
        .open();
  }

  private MemorySegmentDbi plainKeyDbi() {
    return env.dbiBuilder().name(DB_2).defaultComparator().flags(MDB_CREATE).open();
  }

  @Test
  public void putGetDeleteWithAutoTxn() {
    final LongDbi dbi = longDbi();

    dbi.put(42L, bb("forty two"));
    try (Txn txn = env.txnRead()) {
      assertThat(getString(dbi.get(txn, 42L))).isEqualTo("forty two");
    }

    assertThat(dbi.delete(42L)).isTrue();
    try (Txn txn = env.txnRead()) {
      assertThat(dbi.get(txn, 42L)).isNull();
    }
  }

  @Test
  public void putGetDeleteWithTxn() {
    final LongDbi dbi = longDbi();

    try (Txn txn = env.txnWrite()) {
      assertThat(dbi.put(txn, 1L, bb("one"))).isTrue();
      assertThat(getString(dbi.get(txn, 1L))).isEqualTo("one");
      txn.commit();
    }

    try (Txn txn = env.txnWrite()) {
      assertThat(dbi.delete(txn, 1L)).isTrue();
      assertThat(dbi.delete(txn, 1L)).isFalse();
      txn.commit();
    }
  }

  @Test
  public void putWithFlags() {
    final LongDbi dbi = longDbi();

    try (Txn txn = env.txnWrite()) {
      assertThat(dbi.put(txn, 1L, bb("a"), PutFlagSet.empty())).isTrue();
      assertThat(dbi.put(txn, 1L, bb("b"), PutFlagSet.of(PutFlags.MDB_NOOVERWRITE))).isFalse();
      assertThat(getString(dbi.get(txn, 1L))).isEqualTo("a");
      txn.commit();
    }
  }

  @Test
  public void getIntoCallerBuffer() {
    final LongDbi dbi = longDbi();
    dbi.put(1L, bb("hello"));

    try (Txn txn = env.txnRead()) {
      final MemorySegment into = Arena.ofAuto().allocate(16);
      final long size = dbi.get(txn, 1L, into);
      assertThat(size).isEqualTo(5);
      assertThat(getString(into.asSlice(0, size))).isEqualTo("hello");
      assertThat(dbi.get(txn, 2L, into)).isEqualTo(-1);
    }
  }

  @Test
  public void deleteWithVal() {
    final LongDbi dbi =
        env.dbiBuilder()
            .name(DB_1)
            .longKeys()
            .defaultComparator()
            .flags(DbiFlags.MDB_CREATE, DbiFlags.MDB_DUPSORT)
            .open();

    try (Txn txn = env.txnWrite()) {
      dbi.put(txn, 1L, bb("a"));
      dbi.put(txn, 1L, bb("b"));
      assertThat(dbi.delete(txn, 1L, bb("a"))).isTrue();
      assertThat(dbi.delete(txn, 1L, bb("a"))).isFalse();
      assertThat(getString(dbi.get(txn, 1L))).isEqualTo("b");
      txn.commit();
    }
  }

  @Test
  public void reserve() {
    final LongDbi dbi = longDbi();

    try (Txn txn = env.txnWrite()) {
      final MemorySegment space = dbi.reserve(txn, 7L, 5);
      space.set(JAVA_BYTE, 0, (byte) 'h');
      space.set(JAVA_BYTE, 1, (byte) 'e');
      space.set(JAVA_BYTE, 2, (byte) 'l');
      space.set(JAVA_BYTE, 3, (byte) 'l');
      space.set(JAVA_BYTE, 4, (byte) 'o');
      txn.commit();
    }
    try (Txn txn = env.txnRead()) {
      assertThat(getString(dbi.get(txn, 7L))).isEqualTo("hello");
    }
  }

  @Test
  public void iterateYieldsLongKeys() {
    final LongDbi dbi = longDbi();
    dbi.put(3L, bb("three"));
    dbi.put(1L, bb("one"));
    dbi.put(2L, bb("two"));

    try (Txn txn = env.txnRead();
        LongCursorIterable iterable = dbi.iterate(txn)) {
      final List<Long> keys = new ArrayList<>();
      for (final LongKeyVal kv : iterable) {
        keys.add(kv.key());
      }
      assertThat(keys).containsExactly(1L, 2L, 3L);
    }
  }

  @Test
  public void negativeKeysRejected() {
    final LongDbi dbi = longDbi();

    assertThatThrownBy(() -> dbi.put(-1L, bb("x"))).isInstanceOf(IllegalArgumentException.class);
    try (Txn txn = env.txnRead()) {
      assertThatThrownBy(() -> dbi.get(txn, -1L)).isInstanceOf(IllegalArgumentException.class);
    }
    assertThatThrownBy(() -> dbi.delete(-1L)).isInstanceOf(IllegalArgumentException.class);
    try (Txn txn = env.txnWrite()) {
      assertThatThrownBy(() -> dbi.reserve(txn, -1L, 4))
          .isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> dbi.delete(txn, -1L, bb("x")))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  public void rejectsExistingDatabaseWithFourByteKeys() {
    final MemorySegmentDbi seeded = explicitIntegerKeyDbi();
    try (Txn txn = env.txnWrite()) {
      final Cursor c = seeded.openCursor(txn);
      // A 4 byte int key, written directly as a MemorySegment, in an otherwise long-keyed db.
      c.put(bbNative(7), bb("int-key"));
      txn.commit();
    }

    try (Txn txn = env.txnRead()) {
      assertThatThrownBy(
              () -> env.dbiBuilder().name(DB_1).longKeys().defaultComparator().txn(txn).open())
          .isInstanceOf(IllegalStateException.class);
    }
  }

  @Test
  public void cursorGetPutKeyAsLong() {
    final MemorySegmentDbi dbi = explicitIntegerKeyDbi();

    try (Txn txn = env.txnWrite()) {
      final Cursor c = dbi.openCursor(txn);
      assertThat(c.put(5L, bb("five"))).isTrue();
      assertThat(c.get(5L, GetOp.MDB_SET)).isTrue();
      assertThat(c.keyAsLong()).isEqualTo(5L);
      assertThat(getString(c.val())).isEqualTo("five");
      txn.commit();
    }
  }

  @Test
  public void nonIntegerKeyDbRejectsCursorLongOverloads() {
    final MemorySegmentDbi dbi = plainKeyDbi();
    try (Txn txn = env.txnWrite()) {
      final Cursor c = dbi.openCursor(txn);
      assertThatThrownBy(() -> c.put(1L, bb("x"))).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> c.get(1L, GetOp.MDB_SET)).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(c::keyAsLong).isInstanceOf(IllegalStateException.class);
    }
  }

  @Test
  public void keyAsLongThrowsForFourByteKey() {
    final MemorySegmentDbi dbi = explicitIntegerKeyDbi();
    try (Txn txn = env.txnWrite()) {
      final Cursor c = dbi.openCursor(txn);
      // A 4 byte int key, written directly as a MemorySegment, in an otherwise long-keyed db.
      c.put(bbNative(7), bb("int-key"));
      assertThat(c.get(bbNative(7), GetOp.MDB_SET)).isTrue();
      assertThatThrownBy(c::keyAsLong).isInstanceOf(IllegalStateException.class);
    }
  }
}
