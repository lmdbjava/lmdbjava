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
import static org.lmdbjava.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava.Env.create;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.TestUtils.DB_1;
import static org.lmdbjava.TestUtils.DB_2;
import static org.lmdbjava.TestUtils.bb;

import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * A {@code long} {@link KeyRange} must select exactly the keys its buffer equivalent does, for
 * every bound combination, direction and comparator setup.
 */
final class CursorIterableLongKeyRangeTest {

  private static final BufferUtils<ByteBuffer> UTILS = BufferUtils.forBufferType(ByteBuffer.class);

  /**
   * Keys either side of the sign boundary, where unsigned key order diverges from Java's signed
   * long order. In {@link DbiFlags#MDB_INTEGERKEY} order these are already ascending.
   */
  private static final long[] KEYS = {0L, 1L, 2L, 3L, Long.MAX_VALUE, Long.MIN_VALUE, -1L};

  /** Bounds on and between the keys, including ones outside the key set entirely. */
  private static final long[] BOUNDS = {0L, 1L, 2L, 3L, 4L, Long.MAX_VALUE, Long.MIN_VALUE, -1L};

  /** How the {@link Dbi} under test compares keys. */
  enum Setup {
    DEFAULT,
    NATIVE,
    ITERATOR,
    CALLBACK
  }

  private TempDir tempDir;
  private Env<ByteBuffer> env;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    env =
        create()
            .setMapSize(16, ByteUnit.MEBIBYTES)
            .setMaxReaders(2)
            .setMaxDbs(2)
            .setEnvFlags(MDB_NOSUBDIR)
            .open(tempDir.createTempFile());
  }

  @AfterEach
  void after() {
    env.close();
    tempDir.cleanup();
  }

  /** Orders keys exactly as {@link DbiFlags#MDB_INTEGERKEY} does. */
  private static int compareIntegerKeys(final ByteBuffer o1, final ByteBuffer o2) {
    return Long.compareUnsigned(UTILS.toLong(o1), UTILS.toLong(o2));
  }

  private Dbi<ByteBuffer> openDbi(final Setup setup) {
    final DbiBuilder.Stage2<ByteBuffer> stage2 = env.createDbi().setDbName(DB_1);
    final DbiBuilder.Stage3<ByteBuffer> stage3;
    switch (setup) {
      case DEFAULT:
        stage3 = stage2.withDefaultComparator();
        break;
      case NATIVE:
        stage3 = stage2.withNativeComparator();
        break;
      case ITERATOR:
        stage3 = stage2.withIteratorComparator(flags -> this::compareKeys);
        break;
      case CALLBACK:
        stage3 = stage2.withCallbackComparator(flags -> this::compareKeys);
        break;
      default:
        throw new IllegalStateException(setup.name());
    }
    final Dbi<ByteBuffer> dbi = stage3.setDbiFlags(MDB_CREATE, MDB_INTEGERKEY).open();
    try (Txn<ByteBuffer> txn = env.txnWrite()) {
      for (final long key : KEYS) {
        dbi.put(txn, UTILS.fromLong(key), bb((int) key));
      }
      txn.commit();
    }
    return dbi;
  }

  private int compareKeys(final ByteBuffer o1, final ByteBuffer o2) {
    return compareIntegerKeys(o1, o2);
  }

  /** The same range expressed with long bounds and with buffer bounds. */
  private static KeyRange<ByteBuffer> longRange(
      final KeyRangeType type, final long start, final long stop) {
    final KeyRange.Builder builder = KeyRange.builder().reverse(!type.isDirectionForward());
    KeyRange.LongRangeBuilder range = null;
    if (type.isStartKeyRequired()) {
      range = builder.start(start, type.isStartKeyInclusive());
    }
    if (type.isStopKeyRequired()) {
      range =
          range == null
              ? builder.stop(stop, type.isStopKeyInclusive())
              : range.stop(stop, type.isStopKeyInclusive());
    }
    return range.build();
  }

  private static KeyRange<ByteBuffer> bufferRange(
      final KeyRangeType type, final long start, final long stop) {
    final KeyRange.Builder builder = KeyRange.builder().reverse(!type.isDirectionForward());
    KeyRange.RangeBuilder<ByteBuffer> range = null;
    if (type.isStartKeyRequired()) {
      range = builder.start(UTILS.fromLong(start), type.isStartKeyInclusive());
    }
    if (type.isStopKeyRequired()) {
      range =
          range == null
              ? builder.stop(UTILS.fromLong(stop), type.isStopKeyInclusive())
              : range.stop(UTILS.fromLong(stop), type.isStopKeyInclusive());
    }
    return range.build();
  }

  private List<Long> keys(final Dbi<ByteBuffer> dbi, final KeyRange<ByteBuffer> range) {
    final List<Long> keys = new ArrayList<>();
    try (Txn<ByteBuffer> txn = env.txnRead();
        CursorIterable<ByteBuffer> iterable = dbi.iterate(txn, range)) {
      for (final CursorIterable.KeyVal<ByteBuffer> kv : iterable) {
        keys.add(UTILS.toLong(kv.key()));
      }
    }
    return keys;
  }

  /** Every bounded range type, which is every type a long range can express. */
  static Stream<Arguments> boundedTypes() {
    return Stream.of(KeyRangeType.values())
        .filter(t -> !t.name().endsWith("_ALL") && !t.name().endsWith("_PREFIX"))
        .map(Arguments::of);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("boundedTypes")
  void matchesBufferRangeWithDefaultComparator(final KeyRangeType type) {
    assertMatchesBufferRange(Setup.DEFAULT, type);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("boundedTypes")
  void matchesBufferRangeWithNativeComparator(final KeyRangeType type) {
    assertMatchesBufferRange(Setup.NATIVE, type);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("boundedTypes")
  void matchesBufferRangeWithIteratorComparator(final KeyRangeType type) {
    assertMatchesBufferRange(Setup.ITERATOR, type);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("boundedTypes")
  void matchesBufferRangeWithCallbackComparator(final KeyRangeType type) {
    assertMatchesBufferRange(Setup.CALLBACK, type);
  }

  private void assertMatchesBufferRange(final Setup setup, final KeyRangeType type) {
    final Dbi<ByteBuffer> dbi = openDbi(setup);
    for (final long start : BOUNDS) {
      for (final long stop : BOUNDS) {
        assertThat(keys(dbi, longRange(type, start, stop)))
            .describedAs("%s %s start=%d stop=%d", setup, type, start, stop)
            .isEqualTo(keys(dbi, bufferRange(type, start, stop)));
      }
    }
  }

  /** A long range is only meaningful where LMDB reads the key as an integer. */
  @Test
  void rejectedWithoutIntegerKey() {
    final Dbi<ByteBuffer> dbi =
        env.createDbi().setDbName(DB_2).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      assertThatThrownBy(() -> dbi.iterate(txn, KeyRange.closedLong(1L, 2L)))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("MDB_INTEGERKEY");
    }
  }

  /** A 4 byte integer key is not a long, so reading it back must fail loudly. */
  @Test
  void fourByteIntegerKeyRangeFailsLoudly() {
    final Dbi<ByteBuffer> dbi =
        env.createDbi()
            .setDbName(DB_2)
            .withDefaultComparator()
            .setDbiFlags(MDB_CREATE, MDB_INTEGERKEY)
            .open();
    try (Txn<ByteBuffer> txn = env.txnWrite()) {
      dbi.put(txn, bb(1), bb(1));
      txn.commit();
    }
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      assertThatThrownBy(
              () -> {
                try (CursorIterable<ByteBuffer> iterable =
                    dbi.iterate(txn, KeyRange.<ByteBuffer>atLeastLong(0L))) {
                  iterable.iterator().hasNext();
                }
              })
          .isInstanceOf(IllegalStateException.class);
    }
  }

  private static String comparatorOf(final CursorIterable<ByteBuffer> iterable)
      throws ReflectiveOperationException {
    final Field field = CursorIterable.class.getDeclaredField("rangeComparator");
    field.setAccessible(true);
    return field.get(iterable).getClass().getSimpleName();
  }

  /**
   * The comparator is resolved once, when the iterable is built, so the choice must not depend on
   * anything that varies per comparison.
   */
  @ParameterizedTest
  @EnumSource(Setup.class)
  void longRangeSelectsTheCheapestCorrectComparator(final Setup setup)
      throws ReflectiveOperationException {
    final Dbi<ByteBuffer> dbi = openDbi(setup);
    final String expected;
    switch (setup) {
      case DEFAULT:
        // Unsigned long order is exactly what the default MDB_INTEGERKEY comparator gives
        expected = "LongRangeComparator";
        break;
      case NATIVE:
        expected = "LmdbRangeComparator";
        break;
      default:
        // A user's comparator cannot be substituted, so the bounds become buffers
        expected = "JavaRangeComparator";
        break;
    }
    try (Txn<ByteBuffer> txn = env.txnRead();
        CursorIterable<ByteBuffer> iterable = dbi.iterate(txn, KeyRange.closedLong(0L, 3L))) {
      assertThat(comparatorOf(iterable)).isEqualTo(expected);
    }
  }

  /** A buffer range must keep the comparator it had before long ranges existed. */
  @ParameterizedTest
  @EnumSource(Setup.class)
  void bufferRangeComparatorIsUnchanged(final Setup setup) throws ReflectiveOperationException {
    final Dbi<ByteBuffer> dbi = openDbi(setup);
    final String expected = setup == Setup.NATIVE ? "LmdbRangeComparator" : "JavaRangeComparator";
    final KeyRange<ByteBuffer> range = KeyRange.closed(UTILS.fromLong(0L), UTILS.fromLong(3L));
    try (Txn<ByteBuffer> txn = env.txnRead();
        CursorIterable<ByteBuffer> iterable = dbi.iterate(txn, range)) {
      assertThat(comparatorOf(iterable)).isEqualTo(expected);
    }
  }

  /** Reading keys back as longs must agree with reading them through a buffer. */
  @ParameterizedTest
  @EnumSource(Setup.class)
  void keyAsLongMatchesTheBufferKey(final Setup setup) {
    final Dbi<ByteBuffer> dbi = openDbi(setup);
    final List<Long> viaLong = new ArrayList<>();
    final List<Long> viaBuffer = new ArrayList<>();
    try (Txn<ByteBuffer> txn = env.txnRead();
        CursorIterable<ByteBuffer> iterable = dbi.iterate(txn, KeyRange.all())) {
      for (final CursorIterable.KeyVal<ByteBuffer> keyVal : iterable) {
        viaLong.add(keyVal.keyAsLong());
        viaBuffer.add(UTILS.toLong(keyVal.key()));
      }
    }
    assertThat(viaLong).isEqualTo(viaBuffer).hasSize(KEYS.length);
  }

  /** {@code forEachLongKey} must visit exactly what the buffer {@code forEach} does. */
  @ParameterizedTest
  @EnumSource(Setup.class)
  void forEachLongKeyMatchesForEach(final Setup setup) {
    final Dbi<ByteBuffer> dbi = openDbi(setup);
    final KeyRange<ByteBuffer> range = KeyRange.closedLong(1L, Long.MIN_VALUE);
    final List<Long> viaLong = new ArrayList<>();
    final List<Long> viaBuffer = new ArrayList<>();
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      dbi.forEachLongKey(txn, range, (key, val) -> viaLong.add(key));
      dbi.forEach(txn, range, (key, val) -> viaBuffer.add(UTILS.toLong(key)));
    }
    assertThat(viaLong)
        .isEqualTo(viaBuffer)
        .containsExactly(1L, 2L, 3L, Long.MAX_VALUE, Long.MIN_VALUE);
  }

  @ParameterizedTest
  @EnumSource(Setup.class)
  void forEachLongKeyVisitsEveryEntry(final Setup setup) {
    final Dbi<ByteBuffer> dbi = openDbi(setup);
    final List<Long> found = new ArrayList<>();
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      dbi.forEachLongKey(txn, (key, val) -> found.add(key));
    }
    assertThat(found).hasSize(KEYS.length);
  }

  @Test
  void forEachLongKeyRejectsDatabaseWithoutIntegerKey() {
    final Dbi<ByteBuffer> dbi =
        env.createDbi().setDbName(DB_2).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    try (Txn<ByteBuffer> txn = env.txnRead()) {
      assertThatThrownBy(() -> dbi.forEachLongKey(txn, (key, val) -> {}))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("MDB_INTEGERKEY");
    }
  }

  /** A holder built by hand has no cursor behind it, so it cannot produce a key. */
  @Test
  @SuppressWarnings("deprecation")
  void keyAsLongRejectsAHandBuiltHolder() {
    assertThatThrownBy(() -> new CursorIterable.KeyVal<ByteBuffer>().keyAsLong())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("not supplied by an iteration");
  }

  /** {@code keyAsLong} is only meaningful where LMDB reads the key as an integer. */
  @Test
  void keyAsLongRejectsDatabaseWithoutIntegerKey() {
    final Dbi<ByteBuffer> dbi =
        env.createDbi().setDbName(DB_2).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    try (Txn<ByteBuffer> txn = env.txnWrite()) {
      dbi.put(txn, bb(1), bb(1));
      txn.commit();
    }
    try (Txn<ByteBuffer> txn = env.txnRead();
        CursorIterable<ByteBuffer> iterable = dbi.iterate(txn, KeyRange.all())) {
      final CursorIterable.KeyVal<ByteBuffer> keyVal = iterable.iterator().next();
      assertThatThrownBy(keyVal::keyAsLong)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("MDB_INTEGERKEY");
    }
  }

  @ParameterizedTest
  @EnumSource(Setup.class)
  void unboundedRangesAreUnaffected(final Setup setup) {
    final Dbi<ByteBuffer> dbi = openDbi(setup);
    assertThat(keys(dbi, KeyRange.all())).hasSize(KEYS.length);
    assertThat(keys(dbi, KeyRange.allBackward())).hasSize(KEYS.length);
  }
}
