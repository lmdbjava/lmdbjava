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

/**
 * Tests the primitive {@code long} key overloads of {@link MemorySegmentDbi} and {@link Cursor}.
 */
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

  private MemorySegmentDbi integerKeyDbi() {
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
    final MemorySegmentDbi dbi = integerKeyDbi();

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
    final MemorySegmentDbi dbi = integerKeyDbi();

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
    final MemorySegmentDbi dbi = integerKeyDbi();

    try (Txn txn = env.txnWrite()) {
      assertThat(dbi.put(txn, 1L, bb("a"), PutFlagSet.empty())).isTrue();
      assertThat(dbi.put(txn, 1L, bb("b"), PutFlagSet.of(PutFlags.MDB_NOOVERWRITE))).isFalse();
      assertThat(getString(dbi.get(txn, 1L))).isEqualTo("a");
      txn.commit();
    }
  }

  @Test
  public void getIntoCallerBuffer() {
    final MemorySegmentDbi dbi = integerKeyDbi();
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
    final MemorySegmentDbi dbi =
        env.dbiBuilder()
            .name(DB_1)
            .defaultComparator()
            .flags(DbiFlagSet.of(MDB_CREATE, MDB_INTEGERKEY, DbiFlags.MDB_DUPSORT))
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
    final MemorySegmentDbi dbi = integerKeyDbi();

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
  public void cursorGetPutKeyAsLong() {
    final MemorySegmentDbi dbi = integerKeyDbi();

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
  public void unsignedOrderAcrossSignBoundary() {
    final MemorySegmentDbi dbi = integerKeyDbi();
    dbi.put(0L, bb("zero"));
    dbi.put(-1L, bb("minus-one"));
    dbi.put(Long.MIN_VALUE, bb("min"));
    dbi.put(Long.MAX_VALUE, bb("max"));

    try (Txn txn = env.txnRead();
        MemorySegmentCursorIterable iterable = dbi.iterate(txn)) {
      final List<Long> keys = new ArrayList<>();
      for (final MemorySegmentKeyVal kv : iterable) {
        keys.add(kv.keyAsLong());
      }
      // Unsigned order: 0, Long.MAX_VALUE, Long.MIN_VALUE, -1
      assertThat(keys).containsExactly(0L, Long.MAX_VALUE, Long.MIN_VALUE, -1L);
    }
  }

  @Test
  public void nonIntegerKeyDbRejectsLongOverloads() {
    final MemorySegmentDbi dbi = plainKeyDbi();

    assertThatThrownBy(() -> dbi.put(1L, bb("x"))).isInstanceOf(IllegalStateException.class);
    try (Txn txn = env.txnRead()) {
      assertThatThrownBy(() -> dbi.get(txn, 1L)).isInstanceOf(IllegalStateException.class);
    }
    assertThatThrownBy(() -> dbi.delete(1L)).isInstanceOf(IllegalStateException.class);
    try (Txn txn = env.txnWrite()) {
      assertThatThrownBy(() -> dbi.reserve(txn, 1L, 4)).isInstanceOf(IllegalStateException.class);
    }
    try (Txn txn = env.txnRead()) {
      assertThatThrownBy(
              () -> dbi.iterate(txn, MemorySegmentKeyRange.builder().startInclusive(1L).build()))
          .isInstanceOf(IllegalStateException.class);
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
    final MemorySegmentDbi dbi = integerKeyDbi();
    try (Txn txn = env.txnWrite()) {
      final Cursor c = dbi.openCursor(txn);
      // A 4 byte int key, written directly as a MemorySegment, in an otherwise long-keyed db.
      c.put(bbNative(7), bb("int-key"));
      assertThat(c.get(bbNative(7), GetOp.MDB_SET)).isTrue();
      assertThatThrownBy(c::keyAsLong).isInstanceOf(IllegalStateException.class);
    }
  }
}
