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
import static org.lmdbjava.ByteArrayProxy.PROXY_BA;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_DUPFIXED;
import static org.lmdbjava.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava.GetOp.MDB_SET;
import static org.lmdbjava.PutFlags.MDB_MULTIPLE;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Test {@link ByteArrayProxy} copies keys and values of every size to and from LMDB, as it reuses
 * the native copy of each key and value slot.
 */
public final class ByteArrayProxyTest {

  /** Sizes around the copy capacities and the old 256 byte transient memory limit. */
  private static final int[] SIZES = {
    0, 1, 7, 63, 64, 65, 127, 128, 129, 255, 256, 257, 511, 1000, 4096, 8191, 8192, 8193, 100_000
  };

  /** LMDB's default largest key. */
  private static final int MAX_KEY_SIZE = 511;

  private TempDir tempDir;
  private Env<byte[]> env;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    env =
        Env.create(PROXY_BA)
            .setMapSize(64, ByteUnit.MEBIBYTES)
            .setMaxDbs(2)
            .open(tempDir.createTempDir().toFile());
  }

  @AfterEach
  void after() {
    env.close();
    tempDir.cleanup();
  }

  /** Bytes that differ with the seed and the position, so a stale or shifted copy is detected. */
  private static byte[] bytes(final int size, final int seed) {
    final byte[] b = new byte[size];
    for (int i = 0; i < size; i++) {
      b[i] = (byte) (seed * 31 + i * 7 + 1);
    }
    return b;
  }

  /** A key that is unique for {@code n} and {@code size} bytes long, at least 4 bytes. */
  private static byte[] key(final int n, final int size) {
    final byte[] b = bytes(Math.max(size, Integer.BYTES), n);
    b[0] = (byte) (n >>> 24);
    b[1] = (byte) (n >>> 16);
    b[2] = (byte) (n >>> 8);
    b[3] = (byte) n;
    return b;
  }

  private Dbi<byte[]> openDbi(final boolean nativeComparator, final DbiFlags... flags) {
    final DbiBuilder.Stage2<byte[]> named = env.createDbi().setDbName("db");
    final DbiBuilder.Stage3<byte[]> compared =
        nativeComparator ? named.withNativeComparator() : named.withDefaultComparator();
    return compared.setDbiFlags(flags).open();
  }

  @Test
  void keysAndValuesOfEverySizeRoundTrip() {
    final Dbi<byte[]> dbi = openDbi(false, MDB_CREATE);
    final List<byte[]> keys = new ArrayList<>();
    final List<byte[]> vals = new ArrayList<>();
    int n = 0;
    for (final int keySize : SIZES) {
      if (keySize > MAX_KEY_SIZE) {
        continue;
      }
      for (final int valSize : SIZES) {
        keys.add(key(n, keySize));
        vals.add(bytes(valSize, n));
        n++;
      }
    }
    try (Txn<byte[]> txn = env.txnWrite()) {
      for (int i = 0; i < keys.size(); i++) {
        assertThat(dbi.put(txn, keys.get(i), vals.get(i))).isTrue();
      }
      // Read back in the same transaction, in reverse so every read changes size
      for (int i = keys.size() - 1; i >= 0; i--) {
        assertThat(dbi.get(txn, keys.get(i))).isEqualTo(vals.get(i));
      }
      txn.commit();
    }
    try (Txn<byte[]> txn = env.txnRead()) {
      for (int i = 0; i < keys.size(); i++) {
        assertThat(dbi.get(txn, keys.get(i))).isEqualTo(vals.get(i));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 255, 256, 257, 8192, 8193, 100_000})
  void valueRoundTripsInItsOwnTransactions(final int size) {
    final Dbi<byte[]> dbi = openDbi(false, MDB_CREATE);
    final byte[] key = key(size, 16);
    final byte[] val = bytes(size, 3);
    dbi.put(key, val);
    try (Txn<byte[]> txn = env.txnRead()) {
      assertThat(dbi.get(txn, key)).isEqualTo(val);
    }
    // Pooled copies from the transactions above are reused here
    dbi.put(key, bytes(size, 4));
    try (Txn<byte[]> txn = env.txnRead()) {
      assertThat(dbi.get(txn, key)).isEqualTo(bytes(size, 4));
    }
  }

  @Test
  void emptyValuesAreStored() {
    final Dbi<byte[]> dbi = openDbi(false, MDB_CREATE);
    try (Txn<byte[]> txn = env.txnWrite()) {
      dbi.put(txn, key(1, 4), bytes(1000, 1));
      dbi.put(txn, key(2, 4), new byte[0]);
      dbi.put(txn, key(3, 4), bytes(1, 3));
      txn.commit();
    }
    try (Txn<byte[]> txn = env.txnRead()) {
      assertThat(dbi.get(txn, key(1, 4))).isEqualTo(bytes(1000, 1));
      assertThat(dbi.get(txn, key(2, 4))).isEmpty();
      assertThat(dbi.get(txn, key(3, 4))).isEqualTo(bytes(1, 3));
    }
  }

  @Test
  void keyAndValueOfOnePutAreCopiedSeparately() {
    final Dbi<byte[]> dbi = openDbi(false, MDB_CREATE);
    for (final int size : new int[] {4, 64, 300}) {
      final byte[] key = key(size, size);
      final byte[] val = bytes(size, size + 1);
      dbi.put(key, val);
      try (Txn<byte[]> txn = env.txnRead()) {
        assertThat(dbi.get(txn, key)).isEqualTo(val);
      }
    }
  }

  @Test
  void manyKeysInOneTransaction() {
    final Dbi<byte[]> dbi = openDbi(false, MDB_CREATE);
    final int count = 10_000;
    try (Txn<byte[]> txn = env.txnWrite()) {
      for (int i = 0; i < count; i++) {
        dbi.put(txn, key(i, 4 + i % 64), bytes(i % 600, i));
      }
      txn.commit();
    }
    try (Txn<byte[]> txn = env.txnRead()) {
      assertThat(dbi.stat(txn).entries).isEqualTo(count);
      for (int i = 0; i < count; i++) {
        assertThat(dbi.get(txn, key(i, 4 + i % 64))).isEqualTo(bytes(i % 600, i));
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void cursorIterationComparesKeys(final boolean nativeComparator) {
    final Dbi<byte[]> dbi = openDbi(nativeComparator, MDB_CREATE);
    final int count = 1000;
    try (Txn<byte[]> txn = env.txnWrite()) {
      for (int i = 0; i < count; i++) {
        // Keys of 300 bytes, above the old 256 byte limit, all sharing their tail
        dbi.put(txn, key(i, 300), bytes(i % 300, i));
      }
      txn.commit();
    }
    try (Txn<byte[]> txn = env.txnRead()) {
      final List<byte[]> found = new ArrayList<>();
      try (CursorIterable<byte[]> it =
          dbi.iterate(txn, KeyRange.closedOpen(key(100, 300), key(900, 300)))) {
        for (final CursorIterable.KeyVal<byte[]> kv : it) {
          final int n = found.size() + 100;
          assertThat(kv.key()).isEqualTo(key(n, 300));
          assertThat(kv.val()).isEqualTo(bytes(n % 300, n));
          // Lookups through the transaction between steps must not disturb the iteration
          assertThat(dbi.get(txn, key(count - 1 - n, 300)))
              .isEqualTo(bytes((count - 1 - n) % 300, count - 1 - n));
          found.add(kv.key());
        }
      }
      assertThat(found).hasSize(800);
      try (Cursor<byte[]> c = dbi.openCursor(txn)) {
        assertThat(c.get(key(500, 300), MDB_SET)).isTrue();
        assertThat(c.key()).isEqualTo(key(500, 300));
        assertThat(c.val()).isEqualTo(bytes(500 % 300, 500));
        assertThat(c.get(key(count, 300), MDB_SET)).isFalse();
      }
    }
  }

  @Test
  void putMultipleCopiesKeyAndValues() {
    final Dbi<byte[]> dbi = openDbi(false, MDB_CREATE, MDB_DUPSORT, MDB_DUPFIXED);
    final int elements = 100;
    try (Txn<byte[]> txn = env.txnWrite()) {
      try (Cursor<byte[]> c = dbi.openCursor(txn)) {
        for (int k = 0; k < 3; k++) {
          final byte[] vals = new byte[elements * Integer.BYTES];
          for (int e = 0; e < elements; e++) {
            // Big-endian so the elements are stored in this order
            final int v = k * 1000 + e;
            vals[e * 4] = (byte) (v >>> 24);
            vals[e * 4 + 1] = (byte) (v >>> 16);
            vals[e * 4 + 2] = (byte) (v >>> 8);
            vals[e * 4 + 3] = (byte) v;
          }
          c.putMultiple(key(k, 300), vals, elements, MDB_MULTIPLE);
        }
      }
      txn.commit();
    }
    try (Txn<byte[]> txn = env.txnRead();
        Cursor<byte[]> c = dbi.openCursor(txn)) {
      assertThat(dbi.stat(txn).entries).isEqualTo(3L * elements);
      for (int k = 0; k < 3; k++) {
        assertThat(c.get(key(k, 300), MDB_SET)).isTrue();
        assertThat(c.count()).isEqualTo(elements);
        final int first = k * 1000;
        assertThat(c.val()).isEqualTo(new byte[] {0, 0, (byte) (first >>> 8), (byte) first});
      }
    }
  }
}
