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

import static java.nio.ByteOrder.BIG_ENDIAN;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava.ByteArrayProxy.PROXY_BA;
import static org.lmdbjava.ByteBufProxy.PROXY_NETTY;
import static org.lmdbjava.ByteBufferProxy.PROXY_OPTIMAL;
import static org.lmdbjava.ByteBufferProxy.PROXY_SAFE;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava.DbiFlags.MDB_REVERSEKEY;
import static org.lmdbjava.DirectBufferProxy.PROXY_DB;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** Tests {@link KeyRange#prefix(Object)} and {@link KeyRange#prefixBackward(Object)} iteration. */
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

  /** Converts between byte arrays and one proxy's buffer type. */
  private static final class Buffers<T> {
    final String name;
    final BufferProxy<T> proxy;
    final Function<byte[], T> wrap;
    final Function<T, byte[]> bytes;

    Buffers(
        final String name,
        final BufferProxy<T> proxy,
        final Function<byte[], T> wrap,
        final Function<T, byte[]> bytes) {
      this.name = name;
      this.proxy = proxy;
      this.wrap = wrap;
      this.bytes = bytes;
    }

    @Override
    public String toString() {
      return name;
    }
  }

  static Stream<Arguments> proxies() {
    return Stream.of(
        Arguments.of(new Buffers<>("byte[]", PROXY_BA, b -> b, b -> b.clone())),
        Arguments.of(
            new Buffers<ByteBuffer>(
                "ByteBuffer",
                PROXY_OPTIMAL,
                b -> {
                  final ByteBuffer buffer = ByteBuffer.allocateDirect(b.length);
                  buffer.put(b).flip();
                  return buffer;
                },
                b -> {
                  final byte[] array = new byte[b.remaining()];
                  b.duplicate().get(array);
                  return array;
                })),
        Arguments.of(
            new Buffers<DirectBuffer>(
                "DirectBuffer",
                PROXY_DB,
                b -> {
                  final UnsafeBuffer buffer = new UnsafeBuffer(ByteBuffer.allocateDirect(b.length));
                  buffer.putBytes(0, b);
                  return buffer;
                },
                b -> {
                  final byte[] array = new byte[b.capacity()];
                  b.getBytes(0, array);
                  return array;
                })),
        Arguments.of(
            new Buffers<ByteBuf>(
                "ByteBuf",
                PROXY_NETTY,
                b -> Unpooled.directBuffer(b.length).writeBytes(b),
                b -> {
                  final byte[] array = new byte[b.readableBytes()];
                  b.getBytes(b.readerIndex(), array);
                  return array;
                })));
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

  private <T> List<byte[]> keys(
      final Buffers<T> buffers, final Dbi<T> dbi, final Txn<T> txn, final KeyRange<T> range) {
    final List<byte[]> keys = new ArrayList<>();
    try (CursorIterable<T> iterable = dbi.iterate(txn, range)) {
      for (final CursorIterable.KeyVal<T> kv : iterable) {
        keys.add(buffers.bytes.apply(kv.key()));
      }
    }
    return keys;
  }

  // Every prefix of up to 4 bytes (including empty, ones ending in 0xFF and ones longer than any
  // matching key) against every key of 1 to 3 bytes, in both directions.
  @ParameterizedTest(name = "{0}")
  @MethodSource("proxies")
  <T> void matchesEveryKeyWithThePrefixInOrder(final Buffers<T> buffers) {
    final List<byte[]> stored = sequences(1, 3);
    stored.sort(UNSIGNED);
    try (Env<T> env =
        Env.create(buffers.proxy)
            .setMapSize(4, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .open(tempDir.createTempDir().toFile())) {
      final Dbi<T> dbi = env.openDbi("db", MDB_CREATE);
      try (Txn<T> txn = env.txnWrite()) {
        for (final byte[] key : stored) {
          dbi.put(txn, buffers.wrap.apply(key), buffers.wrap.apply(new byte[] {1}));
        }
        txn.commit();
      }
      try (Txn<T> txn = env.txnRead()) {
        for (final byte[] prefix : sequences(0, 4)) {
          final List<byte[]> expected =
              stored.stream().filter(k -> startsWith(k, prefix)).collect(Collectors.toList());
          final List<byte[]> reversed = new ArrayList<>(expected);
          Collections.reverse(reversed);
          final String label = Arrays.toString(prefix);
          assertThat(keys(buffers, dbi, txn, KeyRange.prefix(buffers.wrap.apply(prefix))))
              .as("forward %s", label)
              .containsExactlyElementsOf(expected);
          assertThat(keys(buffers, dbi, txn, KeyRange.prefixBackward(buffers.wrap.apply(prefix))))
              .as("backward %s", label)
              .containsExactlyElementsOf(reversed);
        }
      }
    }
  }

  @Test
  void returnsEveryDuplicateInOrder() {
    final Buffers<byte[]> buffers = new Buffers<>("byte[]", PROXY_BA, b -> b, b -> b.clone());
    try (Env<byte[]> env =
        Env.create(PROXY_BA)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .open(tempDir.createTempDir().toFile())) {
      final Dbi<byte[]> dbi = env.openDbi("dups", MDB_CREATE, MDB_DUPSORT);
      try (Txn<byte[]> txn = env.txnWrite()) {
        for (final int first : new int[] {1, 2, 3}) {
          for (final int second : new int[] {1, 2}) {
            for (final int val : new int[] {7, 8, 9}) {
              dbi.put(txn, new byte[] {(byte) first, (byte) second}, new byte[] {(byte) val});
            }
          }
        }
        txn.commit();
      }
      try (Txn<byte[]> txn = env.txnRead()) {
        final List<String> forward = new ArrayList<>();
        try (CursorIterable<byte[]> it = dbi.iterate(txn, KeyRange.prefix(new byte[] {2}))) {
          for (final CursorIterable.KeyVal<byte[]> kv : it) {
            forward.add(Arrays.toString(kv.key()) + kv.val()[0]);
          }
        }
        assertThat(forward)
            .containsExactly("[2, 1]7", "[2, 1]8", "[2, 1]9", "[2, 2]7", "[2, 2]8", "[2, 2]9");
        final List<String> backward = new ArrayList<>();
        try (CursorIterable<byte[]> it =
            dbi.iterate(txn, KeyRange.prefixBackward(new byte[] {2}))) {
          for (final CursorIterable.KeyVal<byte[]> kv : it) {
            backward.add(Arrays.toString(kv.key()) + kv.val()[0]);
          }
        }
        assertThat(backward)
            .containsExactly("[2, 2]9", "[2, 2]8", "[2, 2]7", "[2, 1]9", "[2, 1]8", "[2, 1]7");
        assertThat(keys(buffers, dbi, txn, KeyRange.prefix(new byte[] {4}))).isEmpty();
      }
    }
  }

  private void assertPrefixRejected(final Path dir, final Function<Env<byte[]>, Dbi<byte[]>> open) {
    try (Env<byte[]> env =
        Env.create(PROXY_BA).setMapSize(1, ByteUnit.MEBIBYTES).setMaxDbs(1).open(dir.toFile())) {
      final Dbi<byte[]> dbi = open.apply(env);
      try (Txn<byte[]> txn = env.txnRead()) {
        assertThatThrownBy(() -> dbi.iterate(txn, KeyRange.prefix(new byte[] {1})))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("default key order");
        assertThatThrownBy(() -> dbi.iterate(txn, KeyRange.prefixBackward(new byte[] {1})))
            .isInstanceOf(IllegalArgumentException.class);
      }
    }
  }

  @Test
  void rejectedForReverseKeyDatabase() {
    assertPrefixRejected(
        tempDir.createTempDir(), env -> env.openDbi("db", MDB_CREATE, MDB_REVERSEKEY));
  }

  @Test
  void rejectedForIntegerKeyDatabase() {
    assertPrefixRejected(
        tempDir.createTempDir(), env -> env.openDbi("db", MDB_CREATE, MDB_INTEGERKEY));
  }

  @Test
  void rejectedForCallbackComparator() {
    assertPrefixRejected(
        tempDir.createTempDir(),
        env ->
            env.createDbi()
                .setDbName("db")
                .withCallbackComparator(flags -> PROXY_BA.getComparator(flags))
                .setDbiFlags(MDB_CREATE)
                .open());
  }

  // LMDB keeps one comparator per database, so a second Dbi opened without one still uses it.
  @Test
  void rejectedForSecondDbiOnDatabaseWithCallbackComparator() {
    assertPrefixRejected(
        tempDir.createTempDir(),
        env -> {
          env.createDbi()
              .setDbName("db")
              .withCallbackComparator(flags -> PROXY_BA.getComparator(flags))
              .setDbiFlags(MDB_CREATE)
              .open();
          return env.openDbi("db");
        });
  }

  // A database keeps the flags it was created with, so it can be reopened without them.
  @Test
  void rejectedForReverseKeyDatabaseReopenedWithoutFlags() {
    final Path dir = tempDir.createTempDir();
    try (Env<byte[]> env =
        Env.create(PROXY_BA).setMapSize(1, ByteUnit.MEBIBYTES).setMaxDbs(1).open(dir.toFile())) {
      env.openDbi("db", MDB_CREATE, MDB_REVERSEKEY);
    }
    assertPrefixRejected(dir, env -> env.openDbi("db"));
  }

  // An iterator comparator only affects range checks in Java; LMDB still orders keys bytewise.
  @Test
  void allowedWithIteratorComparator() {
    try (Env<byte[]> env =
        Env.create(PROXY_BA)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .open(tempDir.createTempDir().toFile())) {
      final Dbi<byte[]> dbi =
          env.createDbi()
              .setDbName("db")
              .withIteratorComparator(flags -> PROXY_BA.getComparator(flags))
              .setDbiFlags(MDB_CREATE)
              .open();
      try (Txn<byte[]> txn = env.txnWrite()) {
        dbi.put(txn, new byte[] {1, 1}, new byte[] {0});
        dbi.put(txn, new byte[] {1, 2}, new byte[] {0});
        dbi.put(txn, new byte[] {2, 1}, new byte[] {0});
        txn.commit();
      }
      final Buffers<byte[]> buffers = new Buffers<>("byte[]", PROXY_BA, b -> b, b -> b.clone());
      try (Txn<byte[]> txn = env.txnRead()) {
        assertThat(keys(buffers, dbi, txn, KeyRange.prefixBackward(new byte[] {1})))
            .containsExactly(new byte[] {1, 2}, new byte[] {1, 1});
      }
    }
  }

  static Stream<Arguments> byteBufferProxies() {
    return Stream.of(
        Arguments.of("PROXY_OPTIMAL", PROXY_OPTIMAL), Arguments.of("PROXY_SAFE", PROXY_SAFE));
  }

  private static ByteBuffer direct(final ByteOrder order, final int... bytes) {
    final ByteBuffer buffer = ByteBuffer.allocateDirect(bytes.length).order(order);
    for (final int b : bytes) {
      buffer.put((byte) b);
    }
    buffer.flip();
    return buffer;
  }

  // Matching compares bytes, so a buffer's byte order must not matter, even for prefixes of 8 or
  // more bytes that are compared a word at a time.
  @ParameterizedTest(name = "{0}")
  @MethodSource("byteBufferProxies")
  void byteOrderOfPrefixAndKeysIsIgnored(final String name, final BufferProxy<ByteBuffer> proxy) {
    try (Env<ByteBuffer> env =
        Env.create(proxy)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .open(tempDir.createTempDir().toFile())) {
      final Dbi<ByteBuffer> dbi = env.openDbi("db", MDB_CREATE);
      try (Txn<ByteBuffer> txn = env.txnWrite()) {
        for (int i = 0; i < 3; i++) {
          dbi.put(txn, direct(BIG_ENDIAN, 1, 2, 3, 4, 5, 6, 7, 8, i), direct(BIG_ENDIAN, 0));
        }
        dbi.put(txn, direct(BIG_ENDIAN, 1, 2, 3, 4, 5, 6, 7, 9), direct(BIG_ENDIAN, 0));
        txn.commit();
      }
      try (Txn<ByteBuffer> txn = env.txnRead()) {
        for (final KeyRange<ByteBuffer> range :
            Arrays.asList(
                KeyRange.prefix(direct(LITTLE_ENDIAN, 1, 2, 3, 4, 5, 6, 7, 8)),
                KeyRange.prefixBackward(direct(LITTLE_ENDIAN, 1, 2, 3, 4, 5, 6, 7, 8)))) {
          int count = 0;
          try (CursorIterable<ByteBuffer> it = dbi.iterate(txn, range)) {
            for (final CursorIterable.KeyVal<ByteBuffer> kv : it) {
              count++;
            }
          }
          assertThat(count).as("little-endian prefix, %s", range.getType()).isEqualTo(3);
        }
        int count = 0;
        try (CursorIterable<ByteBuffer> it =
            dbi.iterate(txn, KeyRange.prefix(direct(BIG_ENDIAN, 1, 2, 3, 4, 5, 6, 7, 8)))) {
          for (final CursorIterable.KeyVal<ByteBuffer> kv : it) {
            // A caller may change the order of the reused key buffer while reading it.
            kv.key().order(LITTLE_ENDIAN);
            count++;
          }
        }
        assertThat(count).as("key changed to little-endian").isEqualTo(3);
      }
    }
  }
}
