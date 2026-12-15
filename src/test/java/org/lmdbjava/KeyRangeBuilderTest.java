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
import static org.lmdbjava.Env.create;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.TestUtils.DB_1;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.getInt;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** Tests for {@link KeyRange#builder()}. */
final class KeyRangeBuilderTest {

  private static final MemorySegment LOW = bb(2);
  private static final MemorySegment HIGH = bb(8);

  /** Each builder range and the static factory range it must equal. */
  static Stream<Arguments> equivalents() {
    return Stream.of(
        Arguments.of("all", KeyRange.builder().build(), KeyRange.all()),
        Arguments.of("allBackward", KeyRange.builder().reverse().build(), KeyRange.allBackward()),
        Arguments.of(
            "atLeast", KeyRange.builder().startInclusive(LOW).build(), KeyRange.atLeast(LOW)),
        Arguments.of(
            "greaterThan",
            KeyRange.builder().startExclusive(LOW).build(),
            KeyRange.greaterThan(LOW)),
        Arguments.of(
            "atMost", KeyRange.builder().stopInclusive(HIGH).build(), KeyRange.atMost(HIGH)),
        Arguments.of(
            "lessThan", KeyRange.builder().stopExclusive(HIGH).build(), KeyRange.lessThan(HIGH)),
        Arguments.of(
            "closed",
            KeyRange.builder().startInclusive(LOW).stopInclusive(HIGH).build(),
            KeyRange.closed(LOW, HIGH)),
        Arguments.of(
            "closedOpen",
            KeyRange.builder().startInclusive(LOW).stopExclusive(HIGH).build(),
            KeyRange.closedOpen(LOW, HIGH)),
        Arguments.of(
            "openClosed",
            KeyRange.builder().startExclusive(LOW).stopInclusive(HIGH).build(),
            KeyRange.openClosed(LOW, HIGH)),
        Arguments.of(
            "open",
            KeyRange.builder().startExclusive(LOW).stopExclusive(HIGH).build(),
            KeyRange.open(LOW, HIGH)),
        Arguments.of(
            "atLeastBackward",
            KeyRange.builder().startInclusive(HIGH).reverse().build(),
            KeyRange.atLeastBackward(HIGH)),
        Arguments.of(
            "greaterThanBackward",
            KeyRange.builder().startExclusive(HIGH).reverse().build(),
            KeyRange.greaterThanBackward(HIGH)),
        Arguments.of(
            "atMostBackward",
            KeyRange.builder().stopInclusive(LOW).reverse().build(),
            KeyRange.atMostBackward(LOW)),
        Arguments.of(
            "lessThanBackward",
            KeyRange.builder().stopExclusive(LOW).reverse().build(),
            KeyRange.lessThanBackward(LOW)),
        Arguments.of(
            "closedBackward",
            KeyRange.builder().startInclusive(HIGH).stopInclusive(LOW).reverse().build(),
            KeyRange.closedBackward(HIGH, LOW)),
        Arguments.of(
            "closedOpenBackward",
            KeyRange.builder().startInclusive(HIGH).stopExclusive(LOW).reverse().build(),
            KeyRange.closedOpenBackward(HIGH, LOW)),
        Arguments.of(
            "openClosedBackward",
            KeyRange.builder().startExclusive(HIGH).stopInclusive(LOW).reverse().build(),
            KeyRange.openClosedBackward(HIGH, LOW)),
        Arguments.of(
            "openBackward",
            KeyRange.builder().startExclusive(HIGH).stopExclusive(LOW).reverse().build(),
            KeyRange.openBackward(HIGH, LOW)),
        Arguments.of("prefix", KeyRange.builder().prefix(LOW).build(), KeyRange.prefix(LOW)),
        Arguments.of(
            "prefixBackward",
            KeyRange.builder().prefix(LOW).reverse().build(),
            KeyRange.prefixBackward(LOW)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("equivalents")
  void matchesStaticFactory(final String name, final KeyRange built, final KeyRange expected) {
    assertThat(built.getType()).isEqualTo(expected.getType());
    assertThat(built.getStart()).isEqualTo(expected.getStart());
    assertThat(built.getStop()).isEqualTo(expected.getStop());
  }

  @Test
  void coversEveryKeyRangeType() {
    assertThat(equivalents().map(a -> ((KeyRange) a.get()[1]).getType()))
        .containsExactlyInAnyOrder(KeyRangeType.values());
  }

  @Test
  void reverseCanBeSetAtAnyPoint() {
    final KeyRangeType expected = KeyRangeType.BACKWARD_CLOSED;
    assertThat(
            KeyRange.builder().reverse().startInclusive(HIGH).stopInclusive(LOW).build().getType())
        .isEqualTo(expected);
    assertThat(
            KeyRange.builder().startInclusive(HIGH).reverse().stopInclusive(LOW).build().getType())
        .isEqualTo(expected);
    assertThat(
            KeyRange.builder().startInclusive(HIGH).stopInclusive(LOW).reverse().build().getType())
        .isEqualTo(expected);
    assertThat(
            KeyRange.builder()
                .reverse()
                .startInclusive(LOW)
                .stopInclusive(HIGH)
                .reverse(false)
                .build()
                .getType())
        .isEqualTo(KeyRangeType.FORWARD_CLOSED);
  }

  @Test
  void laterBoundReplacesEarlierOne() {
    final KeyRange range =
        KeyRange.builder().startInclusive(bb(1)).startExclusive(LOW).stopInclusive(HIGH).build();
    assertThat(range.getType()).isEqualTo(KeyRangeType.FORWARD_OPEN_CLOSED);
    assertThat(range.getStart()).isEqualTo(LOW);
  }

  @Test
  void nullBoundsAreRejected() {
    assertThatThrownBy(() -> KeyRange.builder().startInclusive(null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> KeyRange.builder().stop(null, true))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> KeyRange.builder().startInclusive(LOW).stopExclusive(null))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  void builtRangeIteratesLikeTheFactoryRange() {
    final TempDir tempDir = new TempDir();
    try (Env env =
        create()
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .setEnvFlags(MDB_NOSUBDIR)
            .open(tempDir.createTempFile())) {
      final Dbi dbi =
          env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
      try (Txn txn = env.txnWrite()) {
        for (int i = 1; i <= 9; i++) {
          dbi.put(txn, bb(i), bb(i));
        }
        txn.commit();
      }
      try (Txn txn = env.txnRead()) {
        assertThat(
                keys(
                    dbi,
                    txn,
                    KeyRange.builder().startExclusive(bb(2)).stopInclusive(bb(5)).build()))
            .containsExactly(3, 4, 5);
        assertThat(
                keys(
                    dbi,
                    txn,
                    KeyRange.builder()
                        .startInclusive(bb(7))
                        .stopExclusive(bb(4))
                        .reverse()
                        .build()))
            .containsExactly(7, 6, 5);
      }
    } finally {
      tempDir.cleanup();
    }
  }

  private static List<Integer> keys(final Dbi dbi, final Txn txn, final KeyRange range) {
    final List<Integer> keys = new ArrayList<>();
    try (CursorIterable iterable = dbi.iterate(txn, range)) {
      for (final CursorIterable.KeyVal kv : iterable) {
        keys.add(getInt(kv.key()));
      }
    }
    return keys;
  }

  @Test
  void addressThresholdDefaultsToMinusOne() {
    assertThat(KeyRange.closed(LOW, HIGH).getAddressThreshold()).isEqualTo(-1);
    assertThat(
            KeyRange.builder()
                .startInclusive(LOW)
                .stopInclusive(HIGH)
                .build()
                .getAddressThreshold())
        .isEqualTo(-1);
  }

  @Test
  void addressThresholdIsKept() {
    final KeyRange range =
        KeyRange.builder().startInclusive(LOW).stopInclusive(HIGH).addressThreshold(1).build();
    assertThat(range.getAddressThreshold()).isEqualTo(1);
    assertThat(range.getType()).isEqualTo(KeyRangeType.FORWARD_CLOSED);
  }

  @Test
  void addressThresholdRejectsNegative() {
    assertThatThrownBy(() -> KeyRange.builder().stopInclusive(HIGH).addressThreshold(-1))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void prefixAddressThresholdDefaultsToMinusOne() {
    assertThat(KeyRange.prefix(LOW).getAddressThreshold()).isEqualTo(-1);
    assertThat(KeyRange.builder().prefix(LOW).build().getAddressThreshold()).isEqualTo(-1);
  }

  @Test
  void prefixAddressThresholdIsKept() {
    final KeyRange range = KeyRange.builder().prefix(LOW).reverse().addressThreshold(5).build();
    assertThat(range.getAddressThreshold()).isEqualTo(5);
    assertThat(range.getType()).isEqualTo(KeyRangeType.BACKWARD_PREFIX);
    assertThat(range.getStart()).isEqualTo(LOW);
  }

  @Test
  void prefixAddressThresholdRejectsNegative() {
    assertThatThrownBy(() -> KeyRange.builder().prefix(LOW).addressThreshold(-1))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
