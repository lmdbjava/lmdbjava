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
import static org.lmdbjava.TestUtils.getString;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests {@link IntDbi} and the {@code int} overloads of {@link Cursor}. */
public final class DbiIntKeyTest {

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

  private IntDbi intDbi() {
    return env.dbiBuilder().name(DB_1).intKeys().defaultComparator().flags(MDB_CREATE).open();
  }

  /**
   * The niche, explicitly-{@code MDB_INTEGERKEY} {@link MemorySegmentDbi}, for {@link Cursor}'s own
   * {@code int}/{@code long} overloads, independent of {@link IntDbi}.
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
    final IntDbi dbi = intDbi();

    dbi.put(42, bb("forty two"));
    try (Txn txn = env.txnRead()) {
      assertThat(getString(dbi.get(txn, 42))).isEqualTo("forty two");
    }

    assertThat(dbi.delete(42)).isTrue();
    try (Txn txn = env.txnRead()) {
      assertThat(dbi.get(txn, 42)).isNull();
    }
  }

  @Test
  public void putGetDeleteWithTxn() {
    final IntDbi dbi = intDbi();

    try (Txn txn = env.txnWrite()) {
      assertThat(dbi.put(txn, 1, bb("one"))).isTrue();
      assertThat(getString(dbi.get(txn, 1))).isEqualTo("one");
      txn.commit();
    }

    try (Txn txn = env.txnWrite()) {
      assertThat(dbi.delete(txn, 1)).isTrue();
      assertThat(dbi.delete(txn, 1)).isFalse();
      txn.commit();
    }
  }

  @Test
  public void putWithFlags() {
    final IntDbi dbi = intDbi();

    try (Txn txn = env.txnWrite()) {
      assertThat(dbi.put(txn, 1, bb("a"), PutFlagSet.empty())).isTrue();
      assertThat(dbi.put(txn, 1, bb("b"), PutFlagSet.of(PutFlags.MDB_NOOVERWRITE))).isFalse();
      assertThat(getString(dbi.get(txn, 1))).isEqualTo("a");
      txn.commit();
    }
  }

  @Test
  public void getIntoCallerBuffer() {
    final IntDbi dbi = intDbi();
    dbi.put(1, bb("hello"));

    try (Txn txn = env.txnRead()) {
      final MemorySegment into = Arena.ofAuto().allocate(16);
      final long size = dbi.get(txn, 1, into);
      assertThat(size).isEqualTo(5);
      assertThat(getString(into.asSlice(0, size))).isEqualTo("hello");
      assertThat(dbi.get(txn, 2, into)).isEqualTo(-1);
    }
  }

  @Test
  public void deleteWithVal() {
    final IntDbi dbi =
        env.dbiBuilder()
            .name(DB_1)
            .intKeys()
            .defaultComparator()
            .flags(DbiFlags.MDB_CREATE, DbiFlags.MDB_DUPSORT)
            .open();

    try (Txn txn = env.txnWrite()) {
      dbi.put(txn, 1, bb("a"));
      dbi.put(txn, 1, bb("b"));
      assertThat(dbi.delete(txn, 1, bb("a"))).isTrue();
      assertThat(dbi.delete(txn, 1, bb("a"))).isFalse();
      assertThat(getString(dbi.get(txn, 1))).isEqualTo("b");
      txn.commit();
    }
  }

  @Test
  public void reserve() {
    final IntDbi dbi = intDbi();

    try (Txn txn = env.txnWrite()) {
      final MemorySegment space = dbi.reserve(txn, 7, 5);
      space.set(JAVA_BYTE, 0, (byte) 'h');
      space.set(JAVA_BYTE, 1, (byte) 'e');
      space.set(JAVA_BYTE, 2, (byte) 'l');
      space.set(JAVA_BYTE, 3, (byte) 'l');
      space.set(JAVA_BYTE, 4, (byte) 'o');
      txn.commit();
    }
    try (Txn txn = env.txnRead()) {
      assertThat(getString(dbi.get(txn, 7))).isEqualTo("hello");
    }
  }

  @Test
  public void iterateYieldsIntKeys() {
    final IntDbi dbi = intDbi();
    dbi.put(3, bb("three"));
    dbi.put(1, bb("one"));
    dbi.put(2, bb("two"));

    try (Txn txn = env.txnRead();
        IntCursorIterable iterable = dbi.iterate(txn)) {
      final List<Integer> keys = new ArrayList<>();
      for (final IntKeyVal kv : iterable) {
        keys.add(kv.key());
      }
      assertThat(keys).containsExactly(1, 2, 3);
    }
  }

  @Test
  public void negativeKeysRejected() {
    final IntDbi dbi = intDbi();

    assertThatThrownBy(() -> dbi.put(-1, bb("x"))).isInstanceOf(IllegalArgumentException.class);
    try (Txn txn = env.txnRead()) {
      assertThatThrownBy(() -> dbi.get(txn, -1)).isInstanceOf(IllegalArgumentException.class);
    }
    assertThatThrownBy(() -> dbi.delete(-1)).isInstanceOf(IllegalArgumentException.class);
    try (Txn txn = env.txnWrite()) {
      assertThatThrownBy(() -> dbi.reserve(txn, -1, 4))
          .isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> dbi.delete(txn, -1, bb("x")))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  public void rejectsExistingDatabaseWithEightByteKeys() {
    final MemorySegmentDbi seeded = explicitIntegerKeyDbi();
    try (Txn txn = env.txnWrite()) {
      final Cursor c = seeded.openCursor(txn);
      // An 8 byte long key, written directly via Cursor, in an otherwise int-keyed db.
      c.put(7L, bb("long-key"));
      txn.commit();
    }

    try (Txn txn = env.txnRead()) {
      assertThatThrownBy(
              () -> env.dbiBuilder().name(DB_1).intKeys().defaultComparator().txn(txn).open())
          .isInstanceOf(IllegalStateException.class);
    }
  }

  @Test
  public void cursorGetPutKeyAsInt() {
    final MemorySegmentDbi dbi = explicitIntegerKeyDbi();

    try (Txn txn = env.txnWrite()) {
      final Cursor c = dbi.openCursor(txn);
      assertThat(c.put(5, bb("five"))).isTrue();
      assertThat(c.get(5, GetOp.MDB_SET)).isTrue();
      assertThat(c.keyAsInt()).isEqualTo(5);
      assertThat(getString(c.val())).isEqualTo("five");
      txn.commit();
    }
  }

  @Test
  public void nonIntegerKeyDbRejectsCursorIntOverloads() {
    final MemorySegmentDbi dbi = plainKeyDbi();
    try (Txn txn = env.txnWrite()) {
      final Cursor c = dbi.openCursor(txn);
      assertThatThrownBy(() -> c.put(1, bb("x"))).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> c.get(1, GetOp.MDB_SET)).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(c::keyAsInt).isInstanceOf(IllegalStateException.class);
    }
  }

  @Test
  public void keyAsIntThrowsForEightByteKey() {
    final MemorySegmentDbi dbi = explicitIntegerKeyDbi();
    try (Txn txn = env.txnWrite()) {
      final Cursor c = dbi.openCursor(txn);
      // An 8 byte long key, written directly via Cursor, in an otherwise int-keyed db.
      c.put(7L, bb("long-key"));
      assertThat(c.get(7L, GetOp.MDB_SET)).isTrue();
      assertThatThrownBy(c::keyAsInt).isInstanceOf(IllegalStateException.class);
    }
  }
}
