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
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.lmdbjava.ByteArrayProxy.PROXY_BA;
import static org.lmdbjava.ByteBufProxy.PROXY_NETTY;
import static org.lmdbjava.ByteBufferProxy.PROXY_OPTIMAL;
import static org.lmdbjava.ByteBufferProxy.PROXY_SAFE;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava.DirectBufferProxy.PROXY_DB;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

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
        Env.builder(PROXY_BA)
            .mapSize(4, ByteUnit.MEBIBYTES)
            .maxDbs(1)
            .open(tempDir.createTempDir().toFile())) {
      final DbiBuilder.Stage2<byte[]> named = env.dbiBuilder().name("db");
      final DbiBuilder.Stage3<byte[]> compared =
          nativeComparator ? named.nativeComparator() : named.defaultComparator();
      final Dbi<byte[]> dbi =
          (dupsort ? compared.flags(MDB_CREATE, MDB_DUPSORT) : compared.flags(MDB_CREATE)).open();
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

  /**
   * Three-byte keys whose first two bytes include 0x00, 0x7F, 0xFE and 0xFF, so that prefixes end
   * in 0xFF (whose successor drops bytes) or are all 0xFF (with no successor), and each one-byte
   * prefix covers 390 keys, each two-byte prefix 130: past the default prefix threshold of 128.
   */
  private static List<byte[]> prefixKeys() {
    final List<byte[]> keys = new ArrayList<>();
    for (final int a : new int[] {0x00, 0x01, 0xFE, 0xFF}) {
      for (final int b : new int[] {0x00, 0x7F, 0xFF}) {
        for (int c = 0; c <= 129; c++) {
          keys.add(new byte[] {(byte) a, (byte) b, (byte) c});
        }
      }
    }
    return keys;
  }

  private static final byte[][] PREFIXES = {
    {},
    {0x00},
    {0x01},
    {0x02},
    {(byte) 0x80},
    {(byte) 0xFE},
    {(byte) 0xFF},
    {0x00, 0x7F},
    {0x01, (byte) 0xFF},
    {(byte) 0xFE, (byte) 0xFF},
    {(byte) 0xFF, 0x00},
    {(byte) 0xFF, (byte) 0xFF},
    {(byte) 0xFF, (byte) 0xFF, 40},
    {0x01, 0x7F, 5},
    {0x01, 0x7F, 5, 0}
  };

  private static boolean startsWith(final byte[] key, final byte[] prefix) {
    if (key.length < prefix.length) {
      return false;
    }
    for (int i = 0; i < prefix.length; i++) {
      if (key[i] != prefix[i]) {
        return false;
      }
    }
    return true;
  }

  private static String hex(final byte[] bytes) {
    final StringBuilder sb = new StringBuilder();
    for (final byte b : bytes) {
      sb.append(String.format("%02x", b & 0xFF));
    }
    return sb.toString();
  }

  private static List<String> expectedWithPrefix(
      final List<byte[]> keys, final byte[] prefix, final boolean forward, final boolean dupsort) {
    final List<String> result = new ArrayList<>();
    for (final byte[] k : keys) {
      if (startsWith(k, prefix)) {
        for (int d = 0; d < (dupsort ? DUPLICATES : 1); d++) {
          result.add(hex(k) + ":" + d);
        }
      }
    }
    if (!forward) {
      Collections.reverse(result);
    }
    return result;
  }

  /** Converts between byte arrays and one proxy's buffer type. */
  private static final class Buffers<T> {
    final String name;
    final BufferProxy<T> proxy;
    final Function<byte[], T> wrap;
    final Function<T, byte[]> bytes;
    // Frees a buffer from wrap, for buffers that are reference counted
    final Consumer<T> release;

    Buffers(
        final String name,
        final BufferProxy<T> proxy,
        final Function<byte[], T> wrap,
        final Function<T, byte[]> bytes) {
      this(name, proxy, wrap, bytes, b -> {});
    }

    Buffers(
        final String name,
        final BufferProxy<T> proxy,
        final Function<byte[], T> wrap,
        final Function<T, byte[]> bytes,
        final Consumer<T> release) {
      this.name = name;
      this.proxy = proxy;
      this.wrap = wrap;
      this.bytes = bytes;
      this.release = release;
    }

    @Override
    public String toString() {
      return name;
    }
  }

  private static final Buffers<byte[]> BYTE_ARRAYS =
      new Buffers<>("byte[]", PROXY_BA, b -> b, byte[]::clone);

  private static ByteBuffer directByteBuffer(final byte[] b) {
    final ByteBuffer buffer = ByteBuffer.allocateDirect(b.length);
    buffer.put(b).flip();
    return buffer;
  }

  private static byte[] bytesOf(final ByteBuffer b) {
    final byte[] array = new byte[b.remaining()];
    b.duplicate().get(array);
    return array;
  }

  static Stream<Buffers<?>> proxies() {
    return Stream.of(
        BYTE_ARRAYS,
        new Buffers<>(
            "ByteBuffer optimal",
            PROXY_OPTIMAL,
            CursorIterableLongRangeTest::directByteBuffer,
            CursorIterableLongRangeTest::bytesOf),
        new Buffers<>(
            "ByteBuffer safe",
            PROXY_SAFE,
            CursorIterableLongRangeTest::directByteBuffer,
            CursorIterableLongRangeTest::bytesOf),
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
            }),
        new Buffers<ByteBuf>(
            "ByteBuf",
            PROXY_NETTY,
            b -> Unpooled.directBuffer(b.length).writeBytes(b),
            b -> {
              final byte[] array = new byte[b.readableBytes()];
              b.getBytes(b.readerIndex(), array);
              return array;
            },
            ByteBuf::release));
  }

  /**
   * Every proxy with and without duplicates and with either comparator, on the three-byte keys and
   * on the same keys after nine padding bytes, whose prefixes of 9 to 13 bytes are long enough for
   * a proxy to compare a word at a time.
   */
  static Stream<Arguments> prefixCases() {
    return proxies()
        .flatMap(
            buffers ->
                Stream.of(0, PADDING)
                    .flatMap(
                        padding ->
                            Stream.of(false, true)
                                .flatMap(
                                    dupsort ->
                                        Stream.of(false, true)
                                            .map(
                                                nativeComparator ->
                                                    Arguments.of(
                                                        buffers,
                                                        padding,
                                                        dupsort,
                                                        nativeComparator)))));
  }

  private static final int PADDING = 9;

  /** {@code bytes} after {@code padding} bytes of 0x5A. */
  private static byte[] padded(final byte[] bytes, final int padding) {
    final byte[] result = new byte[padding + bytes.length];
    Arrays.fill(result, 0, padding, (byte) 0x5A);
    System.arraycopy(bytes, 0, result, padding, bytes.length);
    return result;
  }

  /**
   * The entries of {@code range}, then "stop cursor" if the range was ended by key address, checked
   * before the iterable is closed, as closing it closes that cursor.
   */
  private static <T> List<String> actualWithPrefix(
      final Buffers<T> buffers, final Dbi<T> dbi, final Txn<T> txn, final KeyRange<T> range)
      throws ReflectiveOperationException {
    final List<String> result = new ArrayList<>();
    try (CursorIterable<T> iterable = dbi.iterate(txn, range)) {
      for (final CursorIterable.KeyVal<T> kv : iterable) {
        result.add(hex(buffers.bytes.apply(kv.key())) + ":" + buffers.bytes.apply(kv.val())[0]);
      }
      if (field(iterable, "stopCursor") != null) {
        result.add("stop cursor");
      }
    }
    return result;
  }

  private static <T> Dbi<T> prefixDbi(
      final Env<T> env,
      final Buffers<T> buffers,
      final List<byte[]> keys,
      final boolean dupsort,
      final boolean nativeComparator) {
    final DbiBuilder.Stage2<T> named = env.dbiBuilder().name("db");
    final DbiBuilder.Stage3<T> compared =
        nativeComparator ? named.nativeComparator() : named.defaultComparator();
    final Dbi<T> dbi =
        (dupsort ? compared.flags(MDB_CREATE, MDB_DUPSORT) : compared.flags(MDB_CREATE)).open();
    try (Txn<T> txn = env.txnWrite()) {
      for (final byte[] k : keys) {
        for (int d = 0; d < (dupsort ? DUPLICATES : 1); d++) {
          final T key = buffers.wrap.apply(k);
          final T val = buffers.wrap.apply(new byte[] {(byte) d});
          dbi.put(txn, key, val);
          buffers.release.accept(key);
          buffers.release.accept(val);
        }
      }
      txn.commit();
    }
    return dbi;
  }

  @ParameterizedTest(name = "{0}, padding={1}, dupsort={2}, native={3}")
  @MethodSource("prefixCases")
  <T> void matchesEveryEntryWithThePrefix(
      final Buffers<T> buffers,
      final int padding,
      final boolean dupsort,
      final boolean nativeComparator)
      throws ReflectiveOperationException {
    final List<byte[]> keys = new ArrayList<>();
    for (final byte[] k : prefixKeys()) {
      keys.add(padded(k, padding));
    }
    try (Env<T> env =
        Env.builder(buffers.proxy)
            .mapSize(4, ByteUnit.MEBIBYTES)
            .maxDbs(1)
            .open(tempDir.createTempDir().toFile())) {
      final Dbi<T> dbi = prefixDbi(env, buffers, keys, dupsort, nativeComparator);
      for (final boolean readOnly : new boolean[] {true, false}) {
        try (Txn<T> txn = readOnly ? env.txnRead() : env.txnWrite()) {
          for (final boolean forward : new boolean[] {true, false}) {
            final KeyRangeType type =
                forward ? KeyRangeType.FORWARD_PREFIX : KeyRangeType.BACKWARD_PREFIX;
            for (final byte[] unpadded : PREFIXES) {
              final byte[] prefix = padded(unpadded, padding);
              // -1 uses the default threshold; 1 finds the end after the first entry; 0 never
              for (final int threshold : new int[] {-1, 1, 0}) {
                final List<String> expected = expectedWithPrefix(keys, prefix, forward, dupsort);
                // Ended by address once as many entries as the threshold have the prefix, unless
                // the transaction can write, the prefix is empty or ending by address is off
                final int entries = threshold < 0 ? CursorIterable.PREFIX_THRESHOLD : threshold;
                if (readOnly
                    && CursorIterable.PREFIX_THRESHOLD > 0
                    && entries > 0
                    && prefix.length > 0
                    && expected.size() >= entries) {
                  expected.add("stop cursor");
                }
                final T wrapped = buffers.wrap.apply(prefix);
                final KeyRange<T> range = new KeyRange<>(type, wrapped, null, threshold);
                assertThat(actualWithPrefix(buffers, dbi, txn, range))
                    .as(
                        "%s %s %s threshold %d",
                        readOnly ? "read" : "write", type, hex(prefix), threshold)
                    .containsExactlyElementsOf(expected);
                buffers.release.accept(wrapped);
              }
            }
          }
        }
      }
    }
  }

  @Test
  void endsPrefixRangesByAddress() throws ReflectiveOperationException {
    assumeAddressEnding();
    try (Env<byte[]> env =
        Env.builder(PROXY_BA)
            .mapSize(4, ByteUnit.MEBIBYTES)
            .maxDbs(1)
            .open(tempDir.createTempDir().toFile())) {
      final Dbi<byte[]> dbi = prefixDbi(env, BYTE_ARRAYS, prefixKeys(), false, false);
      try (Txn<byte[]> txn = env.txnRead()) {
        for (final KeyRangeType type :
            new KeyRangeType[] {KeyRangeType.FORWARD_PREFIX, KeyRangeType.BACKWARD_PREFIX}) {
          try (CursorIterable<byte[]> iterable =
              dbi.iterate(txn, new KeyRange<>(type, new byte[] {0x01}, null, 1))) {
            final Iterator<CursorIterable.KeyVal<byte[]>> it = iterable.iterator();
            it.next();
            assertThat(field(iterable, "stopCursor")).as("%s, threshold 1", type).isNotNull();
          }
          // Every key has the empty prefix, so there is no end to find
          try (CursorIterable<byte[]> iterable =
              dbi.iterate(txn, new KeyRange<>(type, new byte[0], null, 1))) {
            final Iterator<CursorIterable.KeyVal<byte[]>> it = iterable.iterator();
            it.next();
            assertThat(field(iterable, "stopCursor")).as("%s, empty prefix", type).isNull();
          }
        }
      }
      try (Txn<byte[]> txn = env.txnWrite()) {
        try (CursorIterable<byte[]> iterable =
            dbi.iterate(
                txn, new KeyRange<>(KeyRangeType.FORWARD_PREFIX, new byte[] {1}, null, 1))) {
          iterable.iterator().next();
          assertThat(field(iterable, "stopCursor")).as("write transaction").isNull();
        }
      }
    }
  }

  @Test
  void endsRangesByAddressByDefault() {
    // Fails, rather than skipping the tests below, if ending by address is quietly turned off for
    // the native library under test, whether the bundled LMDB 0.9.x or a selected LMDB 1.x
    assumeTrue(System.getProperty(Env.RANGE_THRESHOLD_PROP) == null, "property unset");
    assumeTrue(System.getProperty(Env.PREFIX_THRESHOLD_PROP) == null, "property unset");
    final Meta.Version v = Meta.version();
    assertThat(CursorIterable.ADDRESS_THRESHOLD)
        .as("LMDB %d.%d.%d", v.major, v.minor, v.patch)
        .isEqualTo(32);
    assertThat(CursorIterable.PREFIX_THRESHOLD)
        .as("LMDB %d.%d.%d", v.major, v.minor, v.patch)
        .isEqualTo(128);
  }

  /**
   * Ranges over entries spread across dozens of pages, even with 16 KiB pages, so ending by address
   * must recognise the stop entry on whichever page it lies, while the iterator's cursor moves
   * between pages.
   */
  @ParameterizedTest(name = "dupsort={0}")
  @CsvSource({"false", "true"})
  void matchesAcrossManyPages(final boolean dupsort) throws ReflectiveOperationException {
    assumeAddressEnding();
    final int keys = 4_000;
    final int duplicates = dupsort ? 2 : 1;
    final byte[] padding = new byte[200];
    try (Env<byte[]> env =
        Env.builder(PROXY_BA)
            .mapSize(64, ByteUnit.MEBIBYTES)
            .maxDbs(1)
            .open(tempDir.createTempDir().toFile())) {
      final DbiBuilder.Stage3<byte[]> compared = env.dbiBuilder().name("db").defaultComparator();
      final Dbi<byte[]> dbi =
          (dupsort ? compared.flags(MDB_CREATE, MDB_DUPSORT) : compared.flags(MDB_CREATE)).open();
      try (Txn<byte[]> txn = env.txnWrite()) {
        for (int k = 0; k < keys; k++) {
          for (int d = 0; d < duplicates; d++) {
            final byte[] val = padding.clone();
            val[0] = (byte) d;
            dbi.put(txn, key(k), val);
          }
        }
        txn.commit();
      }
      try (Txn<byte[]> txn = env.txnRead()) {
        assertThat(dbi.stat(txn).leafPages).as("leaf pages").isGreaterThan(40);
        final int[] bounds = {0, 1, 99, 1_000, 1_999, 2_000, 3_998, 3_999};
        for (final KeyRangeType type : KeyRangeType.values()) {
          if (!type.isStopKeyRequired()) {
            continue;
          }
          for (final int start : bounds) {
            for (final int stop : bounds) {
              final byte[] from = type.isStartKeyRequired() ? key(start) : null;
              final List<String> expected = new ArrayList<>();
              collect(dbi, txn, new KeyRange<>(type, from, key(stop), 0), expected);
              final List<String> addressed = new ArrayList<>();
              final KeyRange<byte[]> range = new KeyRange<>(type, from, key(stop), 1);
              try (CursorIterable<byte[]> iterable = dbi.iterate(txn, range)) {
                for (final CursorIterable.KeyVal<byte[]> kv : iterable) {
                  addressed.add(number(kv.key()) + ":" + kv.val()[0]);
                  if (addressed.size() == 1) {
                    assertThat(field(iterable, "stopCursor"))
                        .as("%s (%d, %d) ends by address", type, start, stop)
                        .isNotNull();
                  }
                }
              }
              assertThat(addressed)
                  .as("%s (%d, %d)", type, start, stop)
                  .containsExactlyElementsOf(expected);
            }
          }
        }
      }
    }
  }

  private static void collect(
      final Dbi<byte[]> dbi,
      final Txn<byte[]> txn,
      final KeyRange<byte[]> range,
      final List<String> into) {
    try (CursorIterable<byte[]> iterable = dbi.iterate(txn, range)) {
      for (final CursorIterable.KeyVal<byte[]> kv : iterable) {
        into.add(number(kv.key()) + ":" + kv.val()[0]);
      }
    }
  }

  @Test
  void holdsTheStopCursorUntilTheIterableIsClosed() throws ReflectiveOperationException {
    assumeAddressEnding();
    try (Env<byte[]> env =
        Env.builder(PROXY_BA)
            .mapSize(4, ByteUnit.MEBIBYTES)
            .maxDbs(1)
            .open(tempDir.createTempDir().toFile())) {
      final Dbi<byte[]> dbi =
          env.dbiBuilder().name("db").defaultComparator().flags(MDB_CREATE).open();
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
    assumeAddressEnding();
    try (Env<byte[]> env =
        Env.builder(PROXY_BA)
            .mapSize(4, ByteUnit.MEBIBYTES)
            .maxDbs(1)
            .open(tempDir.createTempDir().toFile())) {
      final Dbi<byte[]> dbi =
          env.dbiBuilder().name("db").defaultComparator().flags(MDB_CREATE).open();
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
    final String p = Env.RANGE_THRESHOLD_PROP;
    assertThat(CursorIterable.parseThreshold(p, null, 32)).isEqualTo(32);
    assertThat(CursorIterable.parseThreshold(p, "0", 32)).isEqualTo(0);
    assertThat(CursorIterable.parseThreshold(p, " 5 ", 32)).isEqualTo(5);
    assertThatThrownBy(() -> CursorIterable.parseThreshold(p, "-1", 32))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(p);
    assertThatThrownBy(() -> CursorIterable.parseThreshold(p, "many", 32))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(p);
  }

  /** These tests need the default threshold, so the property unset. */
  private static void assumeAddressEnding() {
    assumeTrue(System.getProperty(Env.RANGE_THRESHOLD_PROP) == null, "property unset");
    assumeTrue(System.getProperty(Env.PREFIX_THRESHOLD_PROP) == null, "property unset");
  }

  /** A database of the even keys 2 to 400 using {@code comparator} for range bounds. */
  private static Dbi<byte[]> open(final Env<byte[]> env, final Comparator<byte[]> comparator) {
    final Dbi<byte[]> dbi =
        env.dbiBuilder()
            .name("db")
            .iteratorComparator(flags -> comparator)
            .flags(MDB_CREATE)
            .open();
    try (Txn<byte[]> txn = env.txnWrite()) {
      for (int k = 2; k <= MAX_KEY; k += 2) {
        dbi.put(txn, key(k), new byte[] {0});
      }
      txn.commit();
    }
    return dbi;
  }

  private Env<byte[]> env() {
    return Env.builder(PROXY_BA)
        .mapSize(4, ByteUnit.MEBIBYTES)
        .maxDbs(1)
        .open(tempDir.createTempDir().toFile());
  }

  @Test
  void comparesTheRestIfFindingTheStopFails() {
    assumeAddressEnding();
    final Comparator<byte[]> natural = PROXY_BA.getComparator(DbiFlagSet.empty());
    final AtomicBoolean failAtStop = new AtomicBoolean();
    // Fails when asked about key 298, the stop key, which only the search for the stop entry
    // compares in this range: the iterator's own cursor never reaches it before the search.
    final Comparator<byte[]> comparator =
        (a, b) -> {
          if (failAtStop.get() && number(a) == 298) {
            throw new IllegalStateException("comparator failure");
          }
          return natural.compare(a, b);
        };
    try (Env<byte[]> env = env()) {
      final Dbi<byte[]> dbi = open(env, comparator);
      try (Txn<byte[]> txn = env.txnRead();
          CursorIterable<byte[]> iterable =
              dbi.iterate(
                  txn,
                  KeyRange.builder()
                      .startInclusive(key(2))
                      .stopInclusive(key(298))
                      .addressThreshold(1)
                      .build())) {
        final Iterator<CursorIterable.KeyVal<byte[]>> it = iterable.iterator();
        failAtStop.set(true);
        assertThatThrownBy(it::hasNext).hasMessage("comparator failure");
        failAtStop.set(false);
        final List<Integer> keys = new ArrayList<>();
        while (it.hasNext()) {
          keys.add(number(it.next().key()));
        }
        // Key 2, being checked when the search failed, is still returned, and the range still
        // stops at 298 rather than running on
        assertThat(keys).hasSize(149).startsWith(2).endsWith(298);
      }
    }
  }

  @Test
  void stopEntryMatchesComparisonWhenTheComparatorGroupsKeys() {
    assumeAddressEnding();
    // Compares only the high byte, so keys 256 to 400 all compare equal to a stop key of 256
    final Comparator<byte[]> highByte = (a, b) -> Integer.compare(a[0] & 0xFF, b[0] & 0xFF);
    try (Env<byte[]> env = env()) {
      final Dbi<byte[]> dbi = open(env, highByte);
      try (Txn<byte[]> txn = env.txnRead()) {
        for (final int threshold : new int[] {0, 1}) {
          final List<Integer> keys = new ArrayList<>();
          try (CursorIterable<byte[]> iterable =
              dbi.iterate(
                  txn,
                  KeyRange.builder()
                      .startInclusive(key(2))
                      .stopInclusive(key(256))
                      .addressThreshold(threshold)
                      .build())) {
            for (final CursorIterable.KeyVal<byte[]> kv : iterable) {
              keys.add(number(kv.key()));
            }
          }
          assertThat(keys).as("threshold %d", threshold).hasSize(MAX_KEY / 2).endsWith(MAX_KEY);
        }
      }
    }
  }

  @ParameterizedTest(name = "forward={0}, inclusive={1}")
  @CsvSource({"true,true", "true,false", "false,true", "false,false"})
  void everyStopMatchesComparisonWhenTheComparatorGroupsKeys(
      final boolean forward, final boolean inclusive) {
    assumeAddressEnding();
    // Compares only the high byte, so keys 2 to 254 and 256 to 400 form two groups
    final Comparator<byte[]> highByte = (a, b) -> Integer.compare(a[0] & 0xFF, b[0] & 0xFF);
    try (Env<byte[]> env = env()) {
      final Dbi<byte[]> dbi = open(env, highByte);
      try (Txn<byte[]> txn = env.txnRead()) {
        for (final int stop : new int[] {1, 2, 100, 254, 255, 256, 257, 300, 400, 401, 512}) {
          final KeyRange.RangeBuilder<byte[]> range =
              KeyRange.builder().reverse(!forward).stop(key(stop), inclusive);
          assertThat(numbers(dbi, txn, range.addressThreshold(1).build()))
              .as("stop %d", stop)
              .containsExactlyElementsOf(numbers(dbi, txn, range.addressThreshold(0).build()));
        }
      }
    }
  }

  @ParameterizedTest(name = "forward={0}, inclusive={1}")
  @CsvSource({"true,true", "true,false", "false,true", "false,false"})
  void emptyStopKeyMatchesComparison(final boolean forward, final boolean inclusive) {
    assumeAddressEnding();
    try (Env<byte[]> env = env()) {
      final Dbi<byte[]> dbi = open(env, PROXY_BA.getComparator(DbiFlagSet.empty()));
      try (Txn<byte[]> txn = env.txnRead()) {
        final KeyRange.RangeBuilder<byte[]> range =
            KeyRange.builder().reverse(!forward).stop(new byte[0], inclusive);
        assertThat(numbers(dbi, txn, range.addressThreshold(1).build()))
            .hasSize(forward ? 0 : MAX_KEY / 2)
            .containsExactlyElementsOf(numbers(dbi, txn, range.addressThreshold(0).build()));
      }
    }
  }

  private static List<Integer> numbers(
      final Dbi<byte[]> dbi, final Txn<byte[]> txn, final KeyRange<byte[]> range) {
    final List<Integer> keys = new ArrayList<>();
    try (CursorIterable<byte[]> iterable = dbi.iterate(txn, range)) {
      for (final CursorIterable.KeyVal<byte[]> kv : iterable) {
        keys.add(number(kv.key()));
      }
    }
    return keys;
  }

  @ParameterizedTest(name = "dupsort={0}")
  @ValueSource(booleans = {false, true})
  void startKeyMatchesComparisonWhenTheComparatorGroupsKeys(final boolean dupsort) {
    // Compares only the high byte, so keys 2 to 254 all compare equal to a start key of 2
    final Comparator<byte[]> highByte = (a, b) -> Integer.compare(a[0] & 0xFF, b[0] & 0xFF);
    try (Env<byte[]> env = env()) {
      final DbiBuilder.Stage3<byte[]> compared =
          env.dbiBuilder().name("db").iteratorComparator(flags -> highByte);
      final Dbi<byte[]> dbi =
          (dupsort ? compared.flags(MDB_CREATE, MDB_DUPSORT) : compared.flags(MDB_CREATE)).open();
      try (Txn<byte[]> txn = env.txnWrite()) {
        for (int k = 2; k <= MAX_KEY; k += 2) {
          for (int d = 0; d < (dupsort ? DUPLICATES : 1); d++) {
            dbi.put(txn, key(k), new byte[] {(byte) d});
          }
        }
        txn.commit();
      }
      final List<String> low = new ArrayList<>();
      final List<String> high = new ArrayList<>();
      for (int k = 2; k <= MAX_KEY; k += 2) {
        for (int d = 0; d < (dupsort ? DUPLICATES : 1); d++) {
          (k < 256 ? low : high).add(k + ":" + d);
        }
      }
      Collections.reverse(low);
      try (Txn<byte[]> txn = env.txnRead()) {
        assertThat(actual(dbi, txn, KeyRange.greaterThan(key(2)))).isEqualTo(high);
        assertThat(actual(dbi, txn, KeyRange.atLeastBackward(key(2)))).isEqualTo(low);
      }
    }
  }
}
