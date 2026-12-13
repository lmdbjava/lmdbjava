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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;
import static org.lmdbjava2.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava2.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava2.DbiFlags.MDB_REVERSEKEY;
import static org.lmdbjava2.TestUtils.ARENA;
import static org.lmdbjava2.TestUtils.bytes;

import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link KeyRange#prefix(MemorySegment)} and {@link KeyRange#prefixBackward(MemorySegment)}
 * iteration.
 */
final class CursorIterablePrefixTest {

  /** Bytes chosen to exercise signedness and the 0xFF carry in the prefix successor. */
  private static final int[] ALPHABET = {0x00, 0x01, 0x7F, 0x80, 0xFF};

  private static final Comparator<byte[]> UNSIGNED = CursorIterablePrefixTest::compareUnsigned;

  private TempDir tempDir;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
  }

  @AfterEach
  void after() {
    tempDir.cleanup();
  }

  private static int compareUnsigned(final byte[] a, final byte[] b) {
    for (int i = 0; i < Math.min(a.length, b.length); i++) {
      final int c = Integer.compare(Byte.toUnsignedInt(a[i]), Byte.toUnsignedInt(b[i]));
      if (c != 0) {
        return c;
      }
    }
    return Integer.compare(a.length, b.length);
  }

  private static boolean startsWith(final byte[] key, final byte[] prefix) {
    return key.length >= prefix.length && Arrays.equals(Arrays.copyOf(key, prefix.length), prefix);
  }

  /** Every sequence of {@link #ALPHABET} bytes with a length from {@code min} to {@code max}. */
  private static List<byte[]> sequences(final int min, final int max) {
    final List<byte[]> result = new ArrayList<>();
    List<byte[]> level = Collections.singletonList(new byte[0]);
    for (int length = 0; length <= max; length++) {
      if (length >= min) {
        result.addAll(level);
      }
      final List<byte[]> next = new ArrayList<>();
      for (final byte[] s : level) {
        for (final int b : ALPHABET) {
          final byte[] longer = Arrays.copyOf(s, s.length + 1);
          longer[s.length] = (byte) b;
          next.add(longer);
        }
      }
      level = next;
    }
    return result;
  }

  private static MemorySegment seg(final int... values) {
    final byte[] b = new byte[values.length];
    for (int i = 0; i < values.length; i++) {
      b[i] = (byte) values[i];
    }
    return bytes(b);
  }

  private static Dbi open(final Env env, final String name, final DbiFlags... flags) {
    return env.createDbi().setDbName(name).withDefaultComparator().setDbiFlags(flags).open();
  }

  private static List<byte[]> keys(final Dbi dbi, final Txn txn, final KeyRange range) {
    final List<byte[]> keys = new ArrayList<>();
    try (CursorIterable iterable = dbi.iterate(txn, range)) {
      for (final CursorIterable.KeyVal kv : iterable) {
        keys.add(kv.key().toArray(JAVA_BYTE));
      }
    }
    return keys;
  }

  // Every prefix of up to 4 bytes (including empty, ones ending in 0xFF and ones longer than any
  // matching key) against every key of 1 to 3 bytes, in both directions.
  @Test
  void matchesEveryKeyWithThePrefixInOrder() {
    final List<byte[]> stored = sequences(1, 3);
    stored.sort(UNSIGNED);
    try (Env env =
        Env.create(ARENA)
            .setMapSize(4, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .open(tempDir.createTempDir())) {
      final Dbi dbi = open(env, "db", MDB_CREATE);
      try (Txn txn = env.txnWrite()) {
        for (final byte[] key : stored) {
          dbi.put(txn, bytes(key), seg(1));
        }
        txn.commit();
      }
      try (Txn txn = env.txnRead()) {
        for (final byte[] prefix : sequences(0, 4)) {
          final List<byte[]> expected =
              stored.stream().filter(k -> startsWith(k, prefix)).collect(Collectors.toList());
          final List<byte[]> reversed = new ArrayList<>(expected);
          Collections.reverse(reversed);
          final String label = Arrays.toString(prefix);
          assertThat(keys(dbi, txn, KeyRange.prefix(bytes(prefix))))
              .as("forward %s", label)
              .containsExactlyElementsOf(expected);
          assertThat(keys(dbi, txn, KeyRange.prefixBackward(bytes(prefix))))
              .as("backward %s", label)
              .containsExactlyElementsOf(reversed);
        }
      }
    }
  }

  @Test
  void returnsEveryDuplicateInOrder() {
    try (Env env =
        Env.create(ARENA)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .open(tempDir.createTempDir())) {
      final Dbi dbi = open(env, "dups", MDB_CREATE, MDB_DUPSORT);
      try (Txn txn = env.txnWrite()) {
        for (final int first : new int[] {1, 2, 3}) {
          for (final int second : new int[] {1, 2}) {
            for (final int val : new int[] {7, 8, 9}) {
              dbi.put(txn, seg(first, second), seg(val));
            }
          }
        }
        txn.commit();
      }
      try (Txn txn = env.txnRead()) {
        final List<String> forward = new ArrayList<>();
        try (CursorIterable it = dbi.iterate(txn, KeyRange.prefix(seg(2)))) {
          for (final CursorIterable.KeyVal kv : it) {
            forward.add(Arrays.toString(kv.key().toArray(JAVA_BYTE)) + kv.val().get(JAVA_BYTE, 0));
          }
        }
        assertThat(forward)
            .containsExactly("[2, 1]7", "[2, 1]8", "[2, 1]9", "[2, 2]7", "[2, 2]8", "[2, 2]9");
        final List<String> backward = new ArrayList<>();
        try (CursorIterable it = dbi.iterate(txn, KeyRange.prefixBackward(seg(2)))) {
          for (final CursorIterable.KeyVal kv : it) {
            backward.add(Arrays.toString(kv.key().toArray(JAVA_BYTE)) + kv.val().get(JAVA_BYTE, 0));
          }
        }
        assertThat(backward)
            .containsExactly("[2, 2]9", "[2, 2]8", "[2, 2]7", "[2, 1]9", "[2, 1]8", "[2, 1]7");
        assertThat(keys(dbi, txn, KeyRange.prefix(seg(4)))).isEmpty();
      }
    }
  }

  private void assertPrefixRejected(final Path dir, final Function<Env, Dbi> open) {
    try (Env env = Env.create(ARENA).setMapSize(1, ByteUnit.MEBIBYTES).setMaxDbs(1).open(dir)) {
      final Dbi dbi = open.apply(env);
      try (Txn txn = env.txnRead()) {
        assertThatThrownBy(() -> dbi.iterate(txn, KeyRange.prefix(seg(1))))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("default key order");
        assertThatThrownBy(() -> dbi.iterate(txn, KeyRange.prefixBackward(seg(1))))
            .isInstanceOf(IllegalArgumentException.class);
      }
    }
  }

  @Test
  void rejectedForReverseKeyDatabase() {
    assertPrefixRejected(
        tempDir.createTempDir(), env -> open(env, "db", MDB_CREATE, MDB_REVERSEKEY));
  }

  @Test
  void rejectedForIntegerKeyDatabase() {
    assertPrefixRejected(
        tempDir.createTempDir(), env -> open(env, "db", MDB_CREATE, MDB_INTEGERKEY));
  }

  @Test
  void rejectedForCallbackComparator() {
    assertPrefixRejected(
        tempDir.createTempDir(),
        env ->
            env.createDbi()
                .setDbName("db")
                .withCallbackComparator(KeyComparators::getComparator)
                .setDbiFlags(MDB_CREATE)
                .open());
  }

  // A database keeps the flags it was created with, so it can be reopened without them.
  @Test
  void rejectedForReverseKeyDatabaseReopenedWithoutFlags() {
    final Path dir = tempDir.createTempDir();
    try (Env env = Env.create(ARENA).setMapSize(1, ByteUnit.MEBIBYTES).setMaxDbs(1).open(dir)) {
      open(env, "db", MDB_CREATE, MDB_REVERSEKEY);
    }
    assertPrefixRejected(dir, env -> open(env, "db"));
  }

  // An iterator comparator only affects range checks in Java; LMDB still orders keys bytewise.
  @Test
  void allowedWithIteratorComparator() {
    try (Env env =
        Env.create(ARENA)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .open(tempDir.createTempDir())) {
      final Dbi dbi =
          env.createDbi()
              .setDbName("db")
              .withIteratorComparator(KeyComparators::getComparator)
              .setDbiFlags(MDB_CREATE)
              .open();
      try (Txn txn = env.txnWrite()) {
        dbi.put(txn, seg(1, 1), seg(0));
        dbi.put(txn, seg(1, 2), seg(0));
        dbi.put(txn, seg(2, 1), seg(0));
        txn.commit();
      }
      try (Txn txn = env.txnRead()) {
        assertThat(keys(dbi, txn, KeyRange.prefixBackward(seg(1))))
            .containsExactly(new byte[] {1, 2}, new byte[] {1, 1});
      }
    }
  }

  // Prefixes of 8 or more bytes, which are compared a word at a time, still match by bytes.
  @Test
  void longPrefixMatchesByBytes() {
    try (Env env =
        Env.create(ARENA)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .open(tempDir.createTempDir())) {
      final Dbi dbi = open(env, "db", MDB_CREATE);
      try (Txn txn = env.txnWrite()) {
        for (int i = 0; i < 3; i++) {
          dbi.put(txn, seg(1, 2, 3, 4, 5, 6, 7, 8, i), seg(0));
        }
        dbi.put(txn, seg(1, 2, 3, 4, 5, 6, 7, 9), seg(0));
        txn.commit();
      }
      try (Txn txn = env.txnRead()) {
        for (final KeyRange range :
            Arrays.asList(
                KeyRange.prefix(seg(1, 2, 3, 4, 5, 6, 7, 8)),
                KeyRange.prefixBackward(seg(1, 2, 3, 4, 5, 6, 7, 8)))) {
          assertThat(keys(dbi, txn, range)).as("%s", range.getType()).hasSize(3);
        }
      }
    }
  }
}
