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
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_DUPSORT;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/// Tests ranges long enough for [CursorIterable] to stop comparing keys with the stop key, in
/// read-only and read-write transactions, with and without duplicates and with either comparator.
final class CursorIterableLongRangeTest {

  /// Keys are the even numbers from 2 to 400.
  private static final int MAX_KEY = 400;

  private static final int DUPLICATES = 3;

  /// Bounds before, on, between and after the keys, with ranges from empty to every key.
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

  private static MemorySegment key(final int n) {
    return MemorySegment.ofArray(new byte[] {(byte) (n >>> 8), (byte) n});
  }

  private static MemorySegment val(final int d) {
    return MemorySegment.ofArray(new byte[] {(byte) d});
  }

  private static int number(final MemorySegment key) {
    return (key.get(JAVA_BYTE, 0) & 0xFF) << 8 | key.get(JAVA_BYTE, 1) & 0xFF;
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

  private static List<String> actual(final Dbi dbi, final Txn txn, final KeyRange range) {
    final List<String> result = new ArrayList<>();
    try (CursorIterable iterable = dbi.iterate(txn, range)) {
      for (final CursorIterable.KeyVal kv : iterable) {
        result.add(number(kv.key()) + ":" + kv.val().get(JAVA_BYTE, 0));
      }
    }
    return result;
  }

  @ParameterizedTest(name = "dupsort={0}, native={1}")
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  void matchesEveryEntryInTheRange(final boolean dupsort, final boolean nativeComparator) {
    try (Env env =
        Env.builder().mapSize(4, ByteUnit.MEBIBYTES).maxDbs(1).open(tempDir.createTempDir())) {
      final DbiBuilder.Stage2 named = env.dbiBuilder().name("db");
      final DbiBuilder.Stage3 compared =
          nativeComparator ? named.nativeComparator() : named.defaultComparator();
      final Dbi dbi =
          (dupsort ? compared.flags(MDB_CREATE, MDB_DUPSORT) : compared.flags(MDB_CREATE)).open();
      try (Txn txn = env.txnWrite()) {
        for (int k = 2; k <= MAX_KEY; k += 2) {
          for (int d = 0; d < (dupsort ? DUPLICATES : 1); d++) {
            dbi.put(txn, key(k), val(d));
          }
        }
        txn.commit();
      }
      for (final boolean readOnly : new boolean[] {true, false}) {
        try (Txn txn = readOnly ? env.txnRead() : env.txnWrite()) {
          for (final KeyRangeType type : KeyRangeType.values()) {
            if (!type.isStopKeyRequired()) {
              continue;
            }
            for (final int start : BOUNDS) {
              for (final int stop : BOUNDS) {
                // -1 uses the default threshold; 1 finds the end after the first entry; 0 never
                for (final int threshold : new int[] {-1, 1, 0}) {
                  final KeyRange range =
                      new KeyRange(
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

  /// Three-byte keys whose first two bytes include 0x00, 0x7F, 0xFE and 0xFF, so that prefixes end
  /// in 0xFF (whose successor drops bytes) or are all 0xFF (with no successor), and each one-byte
  /// prefix covers 390 keys, each two-byte prefix 130: past the default prefix threshold of 128.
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

  private static final int PADDING = 9;

  private static boolean startsWith(final byte[] key, final byte[] prefix) {
    return key.length >= prefix.length
        && Arrays.equals(key, 0, prefix.length, prefix, 0, prefix.length);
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

  /// `bytes` after `padding` bytes of 0x5A.
  private static byte[] padded(final byte[] bytes, final int padding) {
    final byte[] result = new byte[padding + bytes.length];
    Arrays.fill(result, 0, padding, (byte) 0x5A);
    System.arraycopy(bytes, 0, result, padding, bytes.length);
    return result;
  }

  /// The prefix as a heap segment, or copied into native memory.
  private static MemorySegment prefixSegment(final byte[] prefix, final boolean heap) {
    return heap
        ? MemorySegment.ofArray(prefix)
        : Arena.ofAuto().allocate(prefix.length).copyFrom(MemorySegment.ofArray(prefix));
  }

  /// Heap and native prefixes, with and without duplicates and with either comparator, on the
  /// three-byte keys and on the same keys after nine padding bytes, whose prefixes of 9 to 13 bytes
  /// are long enough to be compared a word at a time.
  static Stream<Arguments> prefixCases() {
    final List<Arguments> cases = new ArrayList<>();
    for (final boolean heap : new boolean[] {false, true}) {
      for (final int padding : new int[] {0, PADDING}) {
        for (final boolean dupsort : new boolean[] {false, true}) {
          for (final boolean nativeComparator : new boolean[] {false, true}) {
            cases.add(Arguments.of(heap, padding, dupsort, nativeComparator));
          }
        }
      }
    }
    return cases.stream();
  }

  /// The entries of `range`, then "stop cursor" if the range was ended by key address, checked
  /// before the iterable is closed, as closing it closes that cursor.
  private static List<String> actualWithPrefix(final Dbi dbi, final Txn txn, final KeyRange range)
      throws ReflectiveOperationException {
    final List<String> result = new ArrayList<>();
    try (CursorIterable iterable = dbi.iterate(txn, range)) {
      for (final CursorIterable.KeyVal kv : iterable) {
        result.add(hex(kv.key().toArray(JAVA_BYTE)) + ":" + kv.val().get(JAVA_BYTE, 0));
      }
      if (field(iterable, "stopCursor") != null) {
        result.add("stop cursor");
      }
    }
    return result;
  }

  private static Dbi prefixDbi(
      final Env env,
      final List<byte[]> keys,
      final boolean dupsort,
      final boolean nativeComparator) {
    final DbiBuilder.Stage2 named = env.dbiBuilder().name("db");
    final DbiBuilder.Stage3 compared =
        nativeComparator ? named.nativeComparator() : named.defaultComparator();
    final Dbi dbi =
        (dupsort ? compared.flags(MDB_CREATE, MDB_DUPSORT) : compared.flags(MDB_CREATE)).open();
    try (Txn txn = env.txnWrite()) {
      for (final byte[] k : keys) {
        for (int d = 0; d < (dupsort ? DUPLICATES : 1); d++) {
          dbi.put(txn, MemorySegment.ofArray(k), val(d));
        }
      }
      txn.commit();
    }
    return dbi;
  }

  @ParameterizedTest(name = "heap={0}, padding={1}, dupsort={2}, native={3}")
  @MethodSource("prefixCases")
  void matchesEveryEntryWithThePrefix(
      final boolean heap, final int padding, final boolean dupsort, final boolean nativeComparator)
      throws ReflectiveOperationException {
    final List<byte[]> keys = new ArrayList<>();
    for (final byte[] k : prefixKeys()) {
      keys.add(padded(k, padding));
    }
    try (Env env =
        Env.builder().mapSize(4, ByteUnit.MEBIBYTES).maxDbs(1).open(tempDir.createTempDir())) {
      final Dbi dbi = prefixDbi(env, keys, dupsort, nativeComparator);
      for (final boolean readOnly : new boolean[] {true, false}) {
        try (Txn txn = readOnly ? env.txnRead() : env.txnWrite()) {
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
                final KeyRange range =
                    new KeyRange(type, prefixSegment(prefix, heap), null, threshold);
                assertThat(actualWithPrefix(dbi, txn, range))
                    .as(
                        "%s %s %s threshold %d",
                        readOnly ? "read" : "write", type, hex(prefix), threshold)
                    .containsExactlyElementsOf(expected);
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
    try (Env env =
        Env.builder().mapSize(4, ByteUnit.MEBIBYTES).maxDbs(1).open(tempDir.createTempDir())) {
      final Dbi dbi = prefixDbi(env, prefixKeys(), false, false);
      final MemorySegment one = MemorySegment.ofArray(new byte[] {0x01});
      try (Txn txn = env.txnRead()) {
        for (final KeyRangeType type :
            new KeyRangeType[] {KeyRangeType.FORWARD_PREFIX, KeyRangeType.BACKWARD_PREFIX}) {
          try (CursorIterable iterable = dbi.iterate(txn, new KeyRange(type, one, null, 1))) {
            final Iterator<CursorIterable.KeyVal> it = iterable.iterator();
            it.next();
            assertThat(field(iterable, "stopCursor")).as("%s, threshold 1", type).isNotNull();
          }
          // Every key has the empty prefix, so there is no end to find
          try (CursorIterable iterable =
              dbi.iterate(txn, new KeyRange(type, MemorySegment.ofArray(new byte[0]), null, 1))) {
            final Iterator<CursorIterable.KeyVal> it = iterable.iterator();
            it.next();
            assertThat(field(iterable, "stopCursor")).as("%s, empty prefix", type).isNull();
          }
        }
      }
      try (Txn txn = env.txnWrite()) {
        try (CursorIterable iterable =
            dbi.iterate(txn, new KeyRange(KeyRangeType.FORWARD_PREFIX, one, null, 1))) {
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
    assumeTrue(System.getProperty(SystemProperties.RANGE_THRESHOLD) == null, "property unset");
    assumeTrue(System.getProperty(SystemProperties.PREFIX_THRESHOLD) == null, "property unset");
    final Meta.Version v = Meta.version();
    assertThat(CursorIterable.ADDRESS_THRESHOLD)
        .as("LMDB %d.%d.%d", v.major(), v.minor(), v.patch())
        .isEqualTo(32);
    assertThat(CursorIterable.PREFIX_THRESHOLD)
        .as("LMDB %d.%d.%d", v.major(), v.minor(), v.patch())
        .isEqualTo(128);
  }

  /// Ranges over entries spread across dozens of pages, even with 16 KiB pages, so ending by
  /// address must recognise the stop entry on whichever page it lies, while the iterator's cursor
  /// moves between pages.
  @ParameterizedTest(name = "dupsort={0}")
  @CsvSource({"false", "true"})
  void matchesAcrossManyPages(final boolean dupsort) throws ReflectiveOperationException {
    assumeAddressEnding();
    final int keys = 4_000;
    final int duplicates = dupsort ? 2 : 1;
    try (Env env =
        Env.builder().mapSize(64, ByteUnit.MEBIBYTES).maxDbs(1).open(tempDir.createTempDir())) {
      final DbiBuilder.Stage3 compared = env.dbiBuilder().name("db").defaultComparator();
      final Dbi dbi =
          (dupsort ? compared.flags(MDB_CREATE, MDB_DUPSORT) : compared.flags(MDB_CREATE)).open();
      try (Txn txn = env.txnWrite()) {
        for (int k = 0; k < keys; k++) {
          for (int d = 0; d < duplicates; d++) {
            final byte[] val = new byte[200];
            val[0] = (byte) d;
            dbi.put(txn, key(k), MemorySegment.ofArray(val));
          }
        }
        txn.commit();
      }
      try (Txn txn = env.txnRead()) {
        assertThat(dbi.stat(txn).leafPages()).as("leaf pages").isGreaterThan(40);
        final int[] bounds = {0, 1, 99, 1_000, 1_999, 2_000, 3_998, 3_999};
        for (final KeyRangeType type : KeyRangeType.values()) {
          if (!type.isStopKeyRequired()) {
            continue;
          }
          for (final int start : bounds) {
            for (final int stop : bounds) {
              final MemorySegment from = type.isStartKeyRequired() ? key(start) : null;
              final List<String> expected =
                  actual(dbi, txn, new KeyRange(type, from, key(stop), 0));
              final List<String> addressed = new ArrayList<>();
              final KeyRange range = new KeyRange(type, from, key(stop), 1);
              try (CursorIterable iterable = dbi.iterate(txn, range)) {
                for (final CursorIterable.KeyVal kv : iterable) {
                  addressed.add(number(kv.key()) + ":" + kv.val().get(JAVA_BYTE, 0));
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

  @Test
  void holdsTheStopCursorUntilTheIterableIsClosed() throws ReflectiveOperationException {
    assumeAddressEnding();
    try (Env env =
        Env.builder().mapSize(4, ByteUnit.MEBIBYTES).maxDbs(1).open(tempDir.createTempDir())) {
      final Dbi dbi = env.dbiBuilder().name("db").defaultComparator().flags(MDB_CREATE).open();
      try (Txn txn = env.txnWrite()) {
        for (int k = 2; k <= MAX_KEY; k += 2) {
          dbi.put(txn, key(k), val(0));
        }
        txn.commit();
      }
      try (Txn txn = env.txnRead()) {
        final CursorIterable iterable = dbi.iterate(txn, KeyRange.closed(key(2), key(200)));
        final Iterator<CursorIterable.KeyVal> it = iterable.iterator();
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
    try (Env env =
        Env.builder().mapSize(4, ByteUnit.MEBIBYTES).maxDbs(1).open(tempDir.createTempDir())) {
      final Dbi dbi = env.dbiBuilder().name("db").defaultComparator().flags(MDB_CREATE).open();
      try (Txn txn = env.txnWrite()) {
        for (int k = 2; k <= MAX_KEY; k += 2) {
          dbi.put(txn, key(k), val(0));
        }
        txn.commit();
      }
      try (Txn txn = env.txnRead()) {
        final KeyRange immediate =
            KeyRange.builder()
                .startInclusive(key(2))
                .stopInclusive(key(200))
                .addressThreshold(1)
                .build();
        try (CursorIterable iterable = dbi.iterate(txn, immediate)) {
          final Iterator<CursorIterable.KeyVal> it = iterable.iterator();
          it.next();
          assertThat(field(iterable, "stopCursor")).as("threshold 1, first entry").isNotNull();
        }
        final KeyRange never =
            KeyRange.builder()
                .startInclusive(key(2))
                .stopInclusive(key(400))
                .addressThreshold(0)
                .build();
        try (CursorIterable iterable = dbi.iterate(txn, never)) {
          int count = 0;
          for (final CursorIterable.KeyVal ignored : iterable) {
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
    final String p = SystemProperties.RANGE_THRESHOLD;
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

  /// These tests need the default threshold, so the property unset.
  private static void assumeAddressEnding() {
    assumeTrue(System.getProperty(SystemProperties.RANGE_THRESHOLD) == null, "property unset");
    assumeTrue(System.getProperty(SystemProperties.PREFIX_THRESHOLD) == null, "property unset");
  }

  /// A database of the even keys 2 to 400 using `comparator` for range bounds.
  private static Dbi open(final Env env, final KeyComparator comparator) {
    final Dbi dbi =
        env.dbiBuilder()
            .name("db")
            .iteratorComparator(flags -> comparator)
            .flags(MDB_CREATE)
            .open();
    try (Txn txn = env.txnWrite()) {
      for (int k = 2; k <= MAX_KEY; k += 2) {
        dbi.put(txn, key(k), val(0));
      }
      txn.commit();
    }
    return dbi;
  }

  private Env env() {
    return Env.builder().mapSize(4, ByteUnit.MEBIBYTES).maxDbs(1).open(tempDir.createTempDir());
  }

  @Test
  void comparesTheRestIfFindingTheStopFails() {
    assumeAddressEnding();
    final KeyComparator natural = LexicographicKeyComparator.INSTANCE;
    final AtomicBoolean failAtStop = new AtomicBoolean();
    // Fails when asked about key 298, the stop key, which only the search for the stop entry
    // compares in this range: the iterator's own cursor never reaches it before the search.
    final KeyComparator comparator =
        KeyComparator.fromComparator(
            (a, b) -> {
              if (failAtStop.get() && number(a) == 298) {
                throw new IllegalStateException("comparator failure");
              }
              return natural.compare(a, b);
            });
    try (Env env = env()) {
      final Dbi dbi = open(env, comparator);
      try (Txn txn = env.txnRead();
          CursorIterable iterable =
              dbi.iterate(
                  txn,
                  KeyRange.builder()
                      .startInclusive(key(2))
                      .stopInclusive(key(298))
                      .addressThreshold(1)
                      .build())) {
        final Iterator<CursorIterable.KeyVal> it = iterable.iterator();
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
    final KeyComparator highByte =
        KeyComparator.fromComparator(
            (a, b) -> Integer.compare(a.get(JAVA_BYTE, 0) & 0xFF, b.get(JAVA_BYTE, 0) & 0xFF));
    try (Env env = env()) {
      final Dbi dbi = open(env, highByte);
      try (Txn txn = env.txnRead()) {
        for (final int threshold : new int[] {0, 1}) {
          final List<Integer> keys = new ArrayList<>();
          try (CursorIterable iterable =
              dbi.iterate(
                  txn,
                  KeyRange.builder()
                      .startInclusive(key(2))
                      .stopInclusive(key(256))
                      .addressThreshold(threshold)
                      .build())) {
            for (final CursorIterable.KeyVal kv : iterable) {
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
    final KeyComparator highByte =
        KeyComparator.fromComparator(
            (a, b) -> Integer.compare(a.get(JAVA_BYTE, 0) & 0xFF, b.get(JAVA_BYTE, 0) & 0xFF));
    try (Env env = env()) {
      final Dbi dbi = open(env, highByte);
      try (Txn txn = env.txnRead()) {
        for (final int stop : new int[] {1, 2, 100, 254, 255, 256, 257, 300, 400, 401, 512}) {
          final KeyRange.RangeBuilder range =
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
    try (Env env = env()) {
      final Dbi dbi = open(env, KeyComparators.lexicographic());
      try (Txn txn = env.txnRead()) {
        final KeyRange.RangeBuilder range =
            KeyRange.builder()
                .reverse(!forward)
                .stop(MemorySegment.ofArray(new byte[0]), inclusive);
        assertThat(numbers(dbi, txn, range.addressThreshold(1).build()))
            .hasSize(forward ? 0 : MAX_KEY / 2)
            .containsExactlyElementsOf(numbers(dbi, txn, range.addressThreshold(0).build()));
      }
    }
  }

  private static List<Integer> numbers(final Dbi dbi, final Txn txn, final KeyRange range) {
    final List<Integer> keys = new ArrayList<>();
    try (CursorIterable iterable = dbi.iterate(txn, range)) {
      for (final CursorIterable.KeyVal kv : iterable) {
        keys.add(number(kv.key()));
      }
    }
    return keys;
  }

  @ParameterizedTest(name = "dupsort={0}")
  @ValueSource(booleans = {false, true})
  void startKeyMatchesComparisonWhenTheComparatorGroupsKeys(final boolean dupsort) {
    // Compares only the high byte, so keys 2 to 254 all compare equal to a start key of 2
    final KeyComparator highByte =
        KeyComparator.fromComparator(
            (a, b) -> Integer.compare(a.get(JAVA_BYTE, 0) & 0xFF, b.get(JAVA_BYTE, 0) & 0xFF));
    try (Env env = env()) {
      final DbiBuilder.Stage3 compared =
          env.dbiBuilder().name("db").iteratorComparator(flags -> highByte);
      final Dbi dbi =
          (dupsort ? compared.flags(MDB_CREATE, MDB_DUPSORT) : compared.flags(MDB_CREATE)).open();
      try (Txn txn = env.txnWrite()) {
        for (int k = 2; k <= MAX_KEY; k += 2) {
          for (int d = 0; d < (dupsort ? DUPLICATES : 1); d++) {
            dbi.put(txn, key(k), val(d));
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
      try (Txn txn = env.txnRead()) {
        assertThat(actual(dbi, txn, KeyRange.greaterThan(key(2)))).isEqualTo(high);
        assertThat(actual(dbi, txn, KeyRange.atLeastBackward(key(2)))).isEqualTo(low);
      }
    }
  }
}
