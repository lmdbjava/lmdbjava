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
import static org.lmdbjava.Env.builder;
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

/** Tests for {@link MemorySegmentKeyRange#builder()}. */
final class KeyRangeBuilderTest {

  private static final MemorySegment LOW = bb(2);
  private static final MemorySegment HIGH = bb(8);

  /** Each builder range and the static factory range it must equal. */
  static Stream<Arguments> equivalents() {
    return Stream.of(
        Arguments.of("all", MemorySegmentKeyRange.builder().build(), MemorySegmentKeyRange.all()),
        Arguments.of(
            "allBackward",
            MemorySegmentKeyRange.builder().reverse().build(),
            MemorySegmentKeyRange.allBackward()),
        Arguments.of(
            "atLeast",
            MemorySegmentKeyRange.builder().startInclusive(LOW).build(),
            MemorySegmentKeyRange.atLeast(LOW)),
        Arguments.of(
            "greaterThan",
            MemorySegmentKeyRange.builder().startExclusive(LOW).build(),
            MemorySegmentKeyRange.greaterThan(LOW)),
        Arguments.of(
            "atMost",
            MemorySegmentKeyRange.builder().stopInclusive(HIGH).build(),
            MemorySegmentKeyRange.atMost(HIGH)),
        Arguments.of(
            "lessThan",
            MemorySegmentKeyRange.builder().stopExclusive(HIGH).build(),
            MemorySegmentKeyRange.lessThan(HIGH)),
        Arguments.of(
            "closed",
            MemorySegmentKeyRange.builder().startInclusive(LOW).stopInclusive(HIGH).build(),
            MemorySegmentKeyRange.closed(LOW, HIGH)),
        Arguments.of(
            "closedOpen",
            MemorySegmentKeyRange.builder().startInclusive(LOW).stopExclusive(HIGH).build(),
            MemorySegmentKeyRange.closedOpen(LOW, HIGH)),
        Arguments.of(
            "openClosed",
            MemorySegmentKeyRange.builder().startExclusive(LOW).stopInclusive(HIGH).build(),
            MemorySegmentKeyRange.openClosed(LOW, HIGH)),
        Arguments.of(
            "open",
            MemorySegmentKeyRange.builder().startExclusive(LOW).stopExclusive(HIGH).build(),
            MemorySegmentKeyRange.open(LOW, HIGH)),
        Arguments.of(
            "atLeastBackward",
            MemorySegmentKeyRange.builder().startInclusive(HIGH).reverse().build(),
            MemorySegmentKeyRange.atLeastBackward(HIGH)),
        Arguments.of(
            "greaterThanBackward",
            MemorySegmentKeyRange.builder().startExclusive(HIGH).reverse().build(),
            MemorySegmentKeyRange.greaterThanBackward(HIGH)),
        Arguments.of(
            "atMostBackward",
            MemorySegmentKeyRange.builder().stopInclusive(LOW).reverse().build(),
            MemorySegmentKeyRange.atMostBackward(LOW)),
        Arguments.of(
            "lessThanBackward",
            MemorySegmentKeyRange.builder().stopExclusive(LOW).reverse().build(),
            MemorySegmentKeyRange.lessThanBackward(LOW)),
        Arguments.of(
            "closedBackward",
            MemorySegmentKeyRange.builder()
                .startInclusive(HIGH)
                .stopInclusive(LOW)
                .reverse()
                .build(),
            MemorySegmentKeyRange.closedBackward(HIGH, LOW)),
        Arguments.of(
            "closedOpenBackward",
            MemorySegmentKeyRange.builder()
                .startInclusive(HIGH)
                .stopExclusive(LOW)
                .reverse()
                .build(),
            MemorySegmentKeyRange.closedOpenBackward(HIGH, LOW)),
        Arguments.of(
            "openClosedBackward",
            MemorySegmentKeyRange.builder()
                .startExclusive(HIGH)
                .stopInclusive(LOW)
                .reverse()
                .build(),
            MemorySegmentKeyRange.openClosedBackward(HIGH, LOW)),
        Arguments.of(
            "openBackward",
            MemorySegmentKeyRange.builder()
                .startExclusive(HIGH)
                .stopExclusive(LOW)
                .reverse()
                .build(),
            MemorySegmentKeyRange.openBackward(HIGH, LOW)),
        Arguments.of(
            "prefix",
            MemorySegmentKeyRange.builder().prefix(LOW).build(),
            MemorySegmentKeyRange.prefix(LOW)),
        Arguments.of(
            "prefixBackward",
            MemorySegmentKeyRange.builder().prefix(LOW).reverse().build(),
            MemorySegmentKeyRange.prefixBackward(LOW)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("equivalents")
  void matchesStaticFactory(
      final String name, final MemorySegmentKeyRange built, final MemorySegmentKeyRange expected) {
    assertThat(built.type()).isEqualTo(expected.type());
    assertThat(built.start()).isEqualTo(expected.start());
    assertThat(built.stop()).isEqualTo(expected.stop());
  }

  @Test
  void coversEveryKeyRangeType() {
    assertThat(equivalents().map(a -> ((MemorySegmentKeyRange) a.get()[1]).type()))
        .containsExactlyInAnyOrder(KeyRangeType.values());
  }

  @Test
  void reverseCanBeSetAtAnyPoint() {
    final KeyRangeType expected = KeyRangeType.BACKWARD_CLOSED;
    assertThat(
            MemorySegmentKeyRange.builder()
                .reverse()
                .startInclusive(HIGH)
                .stopInclusive(LOW)
                .build()
                .type())
        .isEqualTo(expected);
    assertThat(
            MemorySegmentKeyRange.builder()
                .startInclusive(HIGH)
                .reverse()
                .stopInclusive(LOW)
                .build()
                .type())
        .isEqualTo(expected);
    assertThat(
            MemorySegmentKeyRange.builder()
                .startInclusive(HIGH)
                .stopInclusive(LOW)
                .reverse()
                .build()
                .type())
        .isEqualTo(expected);
    assertThat(
            MemorySegmentKeyRange.builder()
                .reverse()
                .startInclusive(LOW)
                .stopInclusive(HIGH)
                .reverse(false)
                .build()
                .type())
        .isEqualTo(KeyRangeType.FORWARD_CLOSED);
  }

  @Test
  void laterBoundReplacesEarlierOne() {
    final MemorySegmentKeyRange range =
        MemorySegmentKeyRange.builder()
            .startInclusive(bb(1))
            .startExclusive(LOW)
            .stopInclusive(HIGH)
            .build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_OPEN_CLOSED);
    assertThat(range.start()).isEqualTo(LOW);
  }

  @Test
  void nullBoundsAreRejected() {
    assertThatThrownBy(() -> MemorySegmentKeyRange.builder().startInclusive(null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> MemorySegmentKeyRange.builder().stop(null, true))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(
            () -> MemorySegmentKeyRange.builder().startInclusive(LOW).stopExclusive(null))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  void builtRangeIteratesLikeTheFactoryRange() {
    final TempDir tempDir = new TempDir();
    try (Env env =
        builder()
            .mapSize(1, ByteUnit.MEBIBYTES)
            .maxDbs(1)
            .flags(MDB_NOSUBDIR)
            .open(tempDir.createTempFile())) {
      final MemorySegmentDbi dbi =
          env.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();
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
                    MemorySegmentKeyRange.builder()
                        .startExclusive(bb(2))
                        .stopInclusive(bb(5))
                        .build()))
            .containsExactly(3, 4, 5);
        assertThat(
                keys(
                    dbi,
                    txn,
                    MemorySegmentKeyRange.builder()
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

  private static List<Integer> keys(
      final MemorySegmentDbi dbi, final Txn txn, final MemorySegmentKeyRange range) {
    final List<Integer> keys = new ArrayList<>();
    try (MemorySegmentCursorIterable iterable = dbi.iterate(txn, range)) {
      for (final MemorySegmentKeyVal kv : iterable) {
        keys.add(getInt(kv.key()));
      }
    }
    return keys;
  }

  @Test
  void addressThresholdDefaultsToMinusOne() {
    assertThat(MemorySegmentKeyRange.closed(LOW, HIGH).getAddressThreshold()).isEqualTo(-1);
    assertThat(
            MemorySegmentKeyRange.builder()
                .startInclusive(LOW)
                .stopInclusive(HIGH)
                .build()
                .getAddressThreshold())
        .isEqualTo(-1);
  }

  @Test
  void addressThresholdIsKept() {
    final MemorySegmentKeyRange range =
        MemorySegmentKeyRange.builder()
            .startInclusive(LOW)
            .stopInclusive(HIGH)
            .addressThreshold(1)
            .build();
    assertThat(range.getAddressThreshold()).isEqualTo(1);
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_CLOSED);
  }

  @Test
  void addressThresholdRejectsNegative() {
    assertThatThrownBy(
            () -> MemorySegmentKeyRange.builder().stopInclusive(HIGH).addressThreshold(-1))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void prefixAddressThresholdDefaultsToMinusOne() {
    assertThat(MemorySegmentKeyRange.prefix(LOW).getAddressThreshold()).isEqualTo(-1);
    assertThat(MemorySegmentKeyRange.builder().prefix(LOW).build().getAddressThreshold())
        .isEqualTo(-1);
  }

  @Test
  void prefixAddressThresholdIsKept() {
    final MemorySegmentKeyRange range =
        MemorySegmentKeyRange.builder().prefix(LOW).reverse().addressThreshold(5).build();
    assertThat(range.getAddressThreshold()).isEqualTo(5);
    assertThat(range.type()).isEqualTo(KeyRangeType.BACKWARD_PREFIX);
    assertThat(range.start()).isEqualTo(LOW);
  }

  @Test
  void prefixAddressThresholdRejectsNegative() {
    assertThatThrownBy(() -> MemorySegmentKeyRange.builder().prefix(LOW).addressThreshold(-1))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
