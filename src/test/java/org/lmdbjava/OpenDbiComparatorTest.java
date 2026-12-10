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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava.ByteArrayProxy.PROXY_BA;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava.DbiFlags.MDB_REVERSEKEY;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import jnr.ffi.Pointer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests which comparator the deprecated {@link Env#openDbi} overloads give {@link CursorIterable}
 * for range bounds.
 */
@SuppressWarnings("deprecation")
final class OpenDbiComparatorTest {

  private TempDir tempDir;
  private CountingProxy proxy;
  private Env<byte[]> env;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    proxy = new CountingProxy();
    env =
        Env.create(proxy)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .open(tempDir.createTempDir().toFile());
  }

  @AfterEach
  void after() {
    env.close();
    tempDir.cleanup();
  }

  /** {@link ByteArrayProxy}, counting calls to the Java comparators it supplies. */
  private static final class CountingProxy extends BufferProxy<byte[]> {
    final AtomicInteger compares = new AtomicInteger();

    @Override
    protected byte[] allocate() {
      return PROXY_BA.allocate();
    }

    @Override
    protected void deallocate(final byte[] buff) {
      PROXY_BA.deallocate(buff);
    }

    @Override
    protected byte[] getBytes(final byte[] buffer) {
      return PROXY_BA.getBytes(buffer);
    }

    @Override
    public Comparator<byte[]> getComparator(final DbiFlagSet dbiFlagSet) {
      final Comparator<byte[]> comparator = PROXY_BA.getComparator(dbiFlagSet);
      return (a, b) -> {
        compares.incrementAndGet();
        return comparator.compare(a, b);
      };
    }

    @Override
    protected Pointer in(final byte[] buffer, final Pointer ptr) {
      return PROXY_BA.in(buffer, ptr);
    }

    @Override
    protected Pointer in(final byte[] buffer, final int size, final Pointer ptr) {
      return PROXY_BA.in(buffer, size, ptr);
    }

    @Override
    protected byte[] out(final byte[] buffer, final Pointer ptr) {
      return PROXY_BA.out(buffer, ptr);
    }
  }

  private static byte[] text(final String s) {
    return s.getBytes(UTF_8);
  }

  private List<String> closed(final Dbi<byte[]> dbi, final String start, final String stop) {
    final List<String> keys = new ArrayList<>();
    try (Txn<byte[]> txn = env.txnRead();
        CursorIterable<byte[]> it = dbi.iterate(txn, KeyRange.closed(text(start), text(stop)))) {
      for (final CursorIterable.KeyVal<byte[]> kv : it) {
        keys.add(new String(kv.key(), UTF_8));
      }
    }
    return keys;
  }

  private void put(final Dbi<byte[]> dbi, final String... keys) {
    for (final String key : keys) {
      dbi.put(text(key), text(key));
    }
  }

  @Test
  void nameOnlyUsesTheDefaultJavaComparator() {
    final Dbi<byte[]> dbi = env.openDbi("db", MDB_CREATE);
    put(dbi, "a", "b", "c", "d", "e");
    assertThat(closed(dbi, "b", "d")).containsExactly("b", "c", "d");
    assertThat(proxy.compares.get()).isPositive();
  }

  @Test
  void byteNameOnlyUsesTheDefaultJavaComparator() {
    final Dbi<byte[]> dbi = env.openDbi(text("db"), MDB_CREATE);
    put(dbi, "a", "b", "c", "d", "e");
    assertThat(closed(dbi, "b", "d")).containsExactly("b", "c", "d");
    assertThat(proxy.compares.get()).isPositive();
  }

  @Test
  void explicitNullComparatorUsesLmdb() {
    final Dbi<byte[]> dbi = env.openDbi("db", (Comparator<byte[]>) null, MDB_CREATE);
    put(dbi, "a", "b", "c", "d", "e");
    assertThat(closed(dbi, "b", "d")).containsExactly("b", "c", "d");
    assertThat(proxy.compares.get()).isZero();
  }

  // There is no Java comparator for MDB_REVERSEKEY order, so LMDB must still compare the bounds.
  @Test
  void reverseKeyUsesLmdb() {
    final Dbi<byte[]> dbi = env.openDbi("db", MDB_CREATE, MDB_REVERSEKEY);
    // Compared from the last byte: "ba" < "ca" < "ab" < "bb".
    put(dbi, "ab", "ba", "bb", "ca");
    assertThat(closed(dbi, "ba", "ab")).containsExactly("ba", "ca", "ab");
    assertThat(proxy.compares.get()).isZero();
  }

  // LMDB keeps one comparator per database, so a Dbi opened without one still sees keys in the
  // order of a callback comparator another Dbi set, and its range bounds must follow that order.
  @Test
  void callbackComparatorSetByAnotherDbiIsRespected() {
    final Dbi<byte[]> owner =
        env.createDbi()
            .setDbName("db")
            .withCallbackComparator(flags -> PROXY_BA.getComparator(flags).reversed())
            .setDbiFlags(MDB_CREATE)
            .open();
    put(owner, "a", "b", "c", "d", "e");
    final Dbi<byte[]> plain = env.openDbi("db");
    // Keys are ordered e, d, c, b, a.
    assertThat(closed(owner, "d", "b")).containsExactly("d", "c", "b");
    assertThat(closed(plain, "d", "b")).containsExactly("d", "c", "b");
  }

  // An explicit comparator is bypassed too: LMDB orders keys with the other Dbi's callback.
  @Test
  void explicitComparatorBypassedForCallbackSetByAnotherDbi() {
    final Dbi<byte[]> owner =
        env.createDbi()
            .setDbName("db")
            .withCallbackComparator(flags -> PROXY_BA.getComparator(flags).reversed())
            .setDbiFlags(MDB_CREATE)
            .open();
    put(owner, "a", "b", "c", "d", "e");
    final AtomicInteger explicitCompares = new AtomicInteger();
    final Comparator<byte[]> explicit =
        (a, b) -> {
          explicitCompares.incrementAndGet();
          return ByteArrayProxy.compareLexicographically(a, b);
        };
    final Dbi<byte[]> other = env.openDbi("db", explicit, MDB_CREATE);
    assertThat(closed(other, "d", "b")).containsExactly("d", "c", "b");
    assertThat(explicitCompares.get()).isZero();
  }

  private static byte[] nativeInt(final int value) {
    return ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.nativeOrder()).putInt(value).array();
  }

  // The comparator follows the flags LMDB stored, so a database created with MDB_INTEGERKEY and
  // reopened without it still compares its range bounds as integers.
  @Test
  void comparatorFollowsStoredFlags() {
    final Dbi<byte[]> created = env.openDbi("db", MDB_CREATE, MDB_INTEGERKEY);
    for (final int key : new int[] {1, 2, 256}) {
      created.put(nativeInt(key), nativeInt(key));
    }
    final Dbi<byte[]> reopened = env.openDbi("db");
    final List<Integer> keys = new ArrayList<>();
    try (Txn<byte[]> txn = env.txnRead();
        CursorIterable<byte[]> it =
            reopened.iterate(txn, KeyRange.closed(nativeInt(1), nativeInt(2)))) {
      for (final CursorIterable.KeyVal<byte[]> kv : it) {
        keys.add(ByteBuffer.wrap(kv.key()).order(ByteOrder.nativeOrder()).getInt());
      }
    }
    // A byte-wise comparison would let 256 through on a little-endian machine.
    assertThat(keys).containsExactly(1, 2);
    assertThat(proxy.compares.get()).isPositive();
  }
}
