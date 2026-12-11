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
import static org.lmdbjava.ByteArrayProxy.PROXY_BA;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_DUPSORT;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Tests ranges long enough for {@link CursorIterable} to stop comparing keys with the stop key, in
 * read-only and read-write transactions, with and without duplicates and with either comparator.
 */
final class CursorIterableLongRangeTest {

  /** Keys are the even numbers from 2 to 400. */
  private static final int MAX_KEY = 400;

  private static final int DUPLICATES = 3;

  /** Bounds before, on, between and after the keys, with ranges from empty to every key. */
  private static final int[] BOUNDS = {
    0, 1, 2, 3, 40, 41, 62, 63, 64, 65, 66, 67, 68, 69, 100, 101, 398, 399, 400, 401, 402
  };

  private TempDir tempDir;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
  }

  @AfterEach
  void after() {
    tempDir.cleanup();
  }

  private static byte[] key(final int n) {
    return new byte[] {(byte) (n >>> 8), (byte) n};
  }

  private static int number(final byte[] key) {
    return (key[0] & 0xFF) << 8 | key[1] & 0xFF;
  }

  private static boolean within(
      final KeyRangeType type, final int key, final int start, final int stop) {
    final boolean forward = type.isDirectionForward();
    if (type.isStartKeyRequired()) {
      final int c = forward ? Integer.compare(key, start) : Integer.compare(start, key);
      if (c < 0 || c == 0 && !type.isStartKeyInclusive()) {
        return false;
      }
    }
    if (type.isStopKeyRequired()) {
      final int c = forward ? Integer.compare(key, stop) : Integer.compare(stop, key);
      if (c > 0 || c == 0 && !type.isStopKeyInclusive()) {
        return false;
      }
    }
    return true;
  }

  private static List<String> expected(
      final KeyRangeType type, final int start, final int stop, final boolean dupsort) {
    final List<String> result = new ArrayList<>();
    for (int k = 2; k <= MAX_KEY; k += 2) {
      if (within(type, k, start, stop)) {
        for (int d = 0; d < (dupsort ? DUPLICATES : 1); d++) {
          result.add(k + ":" + d);
        }
      }
    }
    if (!type.isDirectionForward()) {
      Collections.reverse(result);
    }
    return result;
  }

  private static List<String> actual(
      final Dbi<byte[]> dbi, final Txn<byte[]> txn, final KeyRange<byte[]> range) {
    final List<String> result = new ArrayList<>();
    try (CursorIterable<byte[]> iterable = dbi.iterate(txn, range)) {
      for (final CursorIterable.KeyVal<byte[]> kv : iterable) {
        result.add(number(kv.key()) + ":" + kv.val()[0]);
      }
    }
    return result;
  }

  @ParameterizedTest(name = "dupsort={0}, native={1}")
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  void matchesEveryEntryInTheRange(final boolean dupsort, final boolean nativeComparator) {
    try (Env<byte[]> env =
        Env.create(PROXY_BA)
            .setMapSize(4, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .open(tempDir.createTempDir().toFile())) {
      final DbiBuilder.Stage2<byte[]> named = env.createDbi().setDbName("db");
      final DbiBuilder.Stage3<byte[]> compared =
          nativeComparator ? named.withNativeComparator() : named.withDefaultComparator();
      final Dbi<byte[]> dbi =
          (dupsort
                  ? compared.setDbiFlags(MDB_CREATE, MDB_DUPSORT)
                  : compared.setDbiFlags(MDB_CREATE))
              .open();
      try (Txn<byte[]> txn = env.txnWrite()) {
        for (int k = 2; k <= MAX_KEY; k += 2) {
          for (int d = 0; d < (dupsort ? DUPLICATES : 1); d++) {
            dbi.put(txn, key(k), new byte[] {(byte) d});
          }
        }
        txn.commit();
      }
      for (final boolean readOnly : new boolean[] {true, false}) {
        try (Txn<byte[]> txn = readOnly ? env.txnRead() : env.txnWrite()) {
          for (final KeyRangeType type : KeyRangeType.values()) {
            if (!type.isStopKeyRequired()) {
              continue;
            }
            for (final int start : BOUNDS) {
              for (final int stop : BOUNDS) {
                // -1 uses the default threshold; 1 finds the end after the first entry; 0 never
                for (final int threshold : new int[] {-1, 1, 0}) {
                  final KeyRange<byte[]> range =
                      new KeyRange<>(
                          type,
                          type.isStartKeyRequired() ? key(start) : null,
                          key(stop),
                          threshold);
                  assertThat(actual(dbi, txn, range))
                      .as(
                          "%s %s (%d, %d) threshold %d",
                          readOnly ? "read" : "write", type, start, stop, threshold)
                      .containsExactlyElementsOf(expected(type, start, stop, dupsort));
                }
              }
            }
          }
        }
      }
    }
  }

  @Test
  void addressThresholdDefaultsTo32WithLmdb09() {
    final Meta.Version v = Meta.version();
    assertThat(v.major == 0 && v.minor == 9).as("native library is LMDB 0.9.x").isTrue();
    assertThat(System.getProperty(Env.RANGE_ADDRESS_THRESHOLD_PROP)).isNull();
    assertThat(CursorIterable.ADDRESS_THRESHOLD).isEqualTo(32);
  }

  @Test
  void holdsTheStopCursorUntilTheIterableIsClosed() throws ReflectiveOperationException {
    try (Env<byte[]> env =
        Env.create(PROXY_BA)
            .setMapSize(4, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .open(tempDir.createTempDir().toFile())) {
      final Dbi<byte[]> dbi =
          env.createDbi().setDbName("db").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
      try (Txn<byte[]> txn = env.txnWrite()) {
        for (int k = 2; k <= MAX_KEY; k += 2) {
          dbi.put(txn, key(k), new byte[] {0});
        }
        txn.commit();
      }
      try (Txn<byte[]> txn = env.txnRead()) {
        final CursorIterable<byte[]> iterable = dbi.iterate(txn, KeyRange.closed(key(2), key(200)));
        final Iterator<CursorIterable.KeyVal<byte[]>> it = iterable.iterator();
        for (int i = 0; i < CursorIterable.ADDRESS_THRESHOLD - 1; i++) {
          it.next();
        }
        assertThat(field(iterable, "stopCursor")).as("before the threshold").isNull();
        it.next();
        final Object stopCursor = field(iterable, "stopCursor");
        assertThat(stopCursor).as("at the threshold").isNotNull();
        while (it.hasNext()) {
          it.next();
        }
        assertThat(field(stopCursor, "closed")).as("after the last entry").isEqualTo(false);
        iterable.close();
        assertThat(field(stopCursor, "closed")).as("after close").isEqualTo(true);
      }
    }
  }

  private static Object field(final Object target, final String name)
      throws ReflectiveOperationException {
    final Field f = target.getClass().getDeclaredField(name);
    f.setAccessible(true);
    return f.get(target);
  }

  @Test
  void rangeThresholdOverridesTheDefault() throws ReflectiveOperationException {
    try (Env<byte[]> env =
        Env.create(PROXY_BA)
            .setMapSize(4, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .open(tempDir.createTempDir().toFile())) {
      final Dbi<byte[]> dbi =
          env.createDbi().setDbName("db").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
      try (Txn<byte[]> txn = env.txnWrite()) {
        for (int k = 2; k <= MAX_KEY; k += 2) {
          dbi.put(txn, key(k), new byte[] {0});
        }
        txn.commit();
      }
      try (Txn<byte[]> txn = env.txnRead()) {
        final KeyRange<byte[]> immediate =
            KeyRange.builder()
                .startInclusive(key(2))
                .stopInclusive(key(200))
                .addressThreshold(1)
                .build();
        try (CursorIterable<byte[]> iterable = dbi.iterate(txn, immediate)) {
          final Iterator<CursorIterable.KeyVal<byte[]>> it = iterable.iterator();
          it.next();
          assertThat(field(iterable, "stopCursor")).as("threshold 1, first entry").isNotNull();
        }
        final KeyRange<byte[]> never =
            KeyRange.builder()
                .startInclusive(key(2))
                .stopInclusive(key(400))
                .addressThreshold(0)
                .build();
        try (CursorIterable<byte[]> iterable = dbi.iterate(txn, never)) {
          int count = 0;
          for (final CursorIterable.KeyVal<byte[]> ignored : iterable) {
            count++;
          }
          assertThat(count).isEqualTo(MAX_KEY / 2);
          assertThat(field(iterable, "stopCursor")).as("threshold 0").isNull();
        }
      }
    }
  }

  @Test
  void parsesTheThresholdProperty() {
    assertThat(CursorIterable.parseAddressThreshold(null)).isEqualTo(32);
    assertThat(CursorIterable.parseAddressThreshold("0")).isEqualTo(0);
    assertThat(CursorIterable.parseAddressThreshold(" 5 ")).isEqualTo(5);
    assertThatThrownBy(() -> CursorIterable.parseAddressThreshold("-1"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> CursorIterable.parseAddressThreshold("many"))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
