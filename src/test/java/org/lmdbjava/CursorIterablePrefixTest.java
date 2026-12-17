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
import static org.lmdbjava.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava.DbiFlags.MDB_REVERSEKEY;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.getBytes;

import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Tests {@link MemorySegmentKeyRange#prefix(Object)} and {@link
 * MemorySegmentKeyRange#prefixBackward(Object)} iteration.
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

  /** Creates one kind of segment from byte arrays. */
  private record Buffers(String name, Function<byte[], MemorySegment> wrap) {

    @Override
    public String toString() {
      return name;
    }
  }

  static Stream<Arguments> proxies() {
    return Stream.of(
        Arguments.of(new Buffers("native", TestUtils::bb)),
        Arguments.of(new Buffers("heap", MemorySegment::ofArray)));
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

  private List<byte[]> keys(
      final Buffers buffers,
      final MemorySegmentDbi dbi,
      final Txn txn,
      final MemorySegmentKeyRange range) {
    final List<byte[]> keys = new ArrayList<>();
    try (MemorySegmentCursorIterable iterable = dbi.iterate(txn, range)) {
      for (final MemorySegmentKeyVal kv : iterable) {
        keys.add(getBytes(kv.key()));
      }
    }
    return keys;
  }

  // Every prefix of up to 4 bytes (including empty, ones ending in 0xFF and ones longer than any
  // matching key) against every key of 1 to 3 bytes, in both directions.
  @ParameterizedTest(name = "{0}")
  @MethodSource("proxies")
  void matchesEveryKeyWithThePrefixInOrder(final Buffers buffers) {
    final List<byte[]> stored = sequences(1, 3);
    stored.sort(UNSIGNED);
    try (Env env =
        Env.builder().mapSize(4, ByteUnit.MEBIBYTES).maxDbs(1).open(tempDir.createTempDir())) {
      final MemorySegmentDbi dbi =
          env.dbiBuilder().name("db").defaultComparator().flags(MDB_CREATE).open();
      try (Txn txn = env.txnWrite()) {
        for (final byte[] key : stored) {
          dbi.put(txn, buffers.wrap().apply(key), buffers.wrap().apply(new byte[] {1}));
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
          assertThat(
                  keys(
                      buffers,
                      dbi,
                      txn,
                      MemorySegmentKeyRange.prefix(buffers.wrap().apply(prefix))))
              .as("forward %s", label)
              .containsExactlyElementsOf(expected);
          assertThat(
                  keys(
                      buffers,
                      dbi,
                      txn,
                      MemorySegmentKeyRange.prefixBackward(buffers.wrap().apply(prefix))))
              .as("backward %s", label)
              .containsExactlyElementsOf(reversed);
        }
      }
    }
  }

  @Test
  void returnsEveryDuplicateInOrder() {
    final Buffers buffers = new Buffers("heap", MemorySegment::ofArray);
    try (Env env =
        Env.builder().mapSize(1, ByteUnit.MEBIBYTES).maxDbs(1).open(tempDir.createTempDir())) {
      final MemorySegmentDbi dbi =
          env.dbiBuilder().name("dups").defaultComparator().flags(MDB_CREATE, MDB_DUPSORT).open();
      try (Txn txn = env.txnWrite()) {
        for (final int first : new int[] {1, 2, 3}) {
          for (final int second : new int[] {1, 2}) {
            for (final int val : new int[] {7, 8, 9}) {
              dbi.put(
                  txn, bb(new byte[] {(byte) first, (byte) second}), bb(new byte[] {(byte) val}));
            }
          }
        }
        txn.commit();
      }
      try (Txn txn = env.txnRead()) {
        final List<String> forward = new ArrayList<>();
        try (MemorySegmentCursorIterable it =
            dbi.iterate(txn, MemorySegmentKeyRange.prefix(bb(new byte[] {2})))) {
          for (final MemorySegmentKeyVal kv : it) {
            forward.add(Arrays.toString(getBytes(kv.key())) + getBytes(kv.val())[0]);
          }
        }
        assertThat(forward)
            .containsExactly("[2, 1]7", "[2, 1]8", "[2, 1]9", "[2, 2]7", "[2, 2]8", "[2, 2]9");
        final List<String> backward = new ArrayList<>();
        try (MemorySegmentCursorIterable it =
            dbi.iterate(txn, MemorySegmentKeyRange.prefixBackward(bb(new byte[] {2})))) {
          for (final MemorySegmentKeyVal kv : it) {
            backward.add(Arrays.toString(getBytes(kv.key())) + getBytes(kv.val())[0]);
          }
        }
        assertThat(backward)
            .containsExactly("[2, 2]9", "[2, 2]8", "[2, 2]7", "[2, 1]9", "[2, 1]8", "[2, 1]7");
        assertThat(keys(buffers, dbi, txn, MemorySegmentKeyRange.prefix(bb(new byte[] {4}))))
            .isEmpty();
      }
    }
  }

  private void assertPrefixRejected(final Path dir, final Function<Env, MemorySegmentDbi> open) {
    try (Env env = Env.builder().mapSize(1, ByteUnit.MEBIBYTES).maxDbs(1).open(dir)) {
      final MemorySegmentDbi dbi = open.apply(env);
      try (Txn txn = env.txnRead()) {
        assertThatThrownBy(() -> dbi.iterate(txn, MemorySegmentKeyRange.prefix(bb(new byte[] {1}))))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("default key order");
        assertThatThrownBy(
                () -> dbi.iterate(txn, MemorySegmentKeyRange.prefixBackward(bb(new byte[] {1}))))
            .isInstanceOf(IllegalArgumentException.class);
      }
    }
  }

  @Test
  void rejectedForReverseKeyDatabase() {
    assertPrefixRejected(
        tempDir.createTempDir(),
        env ->
            env.dbiBuilder()
                .name("db")
                .defaultComparator()
                .flags(MDB_CREATE, MDB_REVERSEKEY)
                .open());
  }

  @Test
  void rejectedForIntegerKeyDatabase() {
    assertPrefixRejected(
        tempDir.createTempDir(),
        env ->
            env.dbiBuilder()
                .name("db")
                .defaultComparator()
                .flags(MDB_CREATE, MDB_INTEGERKEY)
                .open());
  }

  @Test
  void rejectedForCallbackComparator() {
    assertPrefixRejected(
        tempDir.createTempDir(),
        env ->
            env.dbiBuilder()
                .name("db")
                .callbackComparator(KeyComparators::forFlags)
                .flags(MDB_CREATE)
                .open());
  }

  // A database keeps the flags it was created with, so it can be reopened without them.
  @Test
  void rejectedForReverseKeyDatabaseReopenedWithoutFlags() {
    final Path dir = tempDir.createTempDir();
    try (Env env = Env.builder().mapSize(1, ByteUnit.MEBIBYTES).maxDbs(1).open(dir)) {
      env.dbiBuilder().name("db").defaultComparator().flags(MDB_CREATE, MDB_REVERSEKEY).open();
    }
    assertPrefixRejected(
        dir, env -> env.dbiBuilder().name("db").defaultComparator().flags().open());
  }

  // An iterator comparator only affects range checks in Java; LMDB still orders keys bytewise.
  @Test
  void allowedWithIteratorComparator() {
    try (Env env =
        Env.builder().mapSize(1, ByteUnit.MEBIBYTES).maxDbs(1).open(tempDir.createTempDir())) {
      final MemorySegmentDbi dbi =
          env.dbiBuilder()
              .name("db")
              .iteratorComparator(KeyComparators::forFlags)
              .flags(MDB_CREATE)
              .open();
      try (Txn txn = env.txnWrite()) {
        dbi.put(txn, bb(new byte[] {1, 1}), bb(new byte[] {0}));
        dbi.put(txn, bb(new byte[] {1, 2}), bb(new byte[] {0}));
        dbi.put(txn, bb(new byte[] {2, 1}), bb(new byte[] {0}));
        txn.commit();
      }
      final Buffers buffers = new Buffers("heap", MemorySegment::ofArray);
      try (Txn txn = env.txnRead()) {
        assertThat(
                keys(buffers, dbi, txn, MemorySegmentKeyRange.prefixBackward(bb(new byte[] {1}))))
            .containsExactly(new byte[] {1, 2}, new byte[] {1, 1});
      }
    }
  }
}
