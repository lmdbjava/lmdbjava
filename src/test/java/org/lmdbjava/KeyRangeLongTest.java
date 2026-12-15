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

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests the {@code long} key factories and {@link KeyRange.LongRangeBuilder}. */
final class KeyRangeLongTest {

  private static final long LOW = 2;
  private static final long HIGH = 8;

  /** Each long builder range and the long static factory range it must equal. */
  static Stream<Arguments> equivalents() {
    return Stream.of(
        Arguments.of(
            "atLeastLong",
            KeyRange.builder().startInclusive(LOW).build(),
            KeyRange.atLeastLong(LOW)),
        Arguments.of(
            "greaterThanLong",
            KeyRange.builder().startExclusive(LOW).build(),
            KeyRange.greaterThanLong(LOW)),
        Arguments.of(
            "atMostLong",
            KeyRange.builder().stopInclusive(HIGH).build(),
            KeyRange.atMostLong(HIGH)),
        Arguments.of(
            "lessThanLong",
            KeyRange.builder().stopExclusive(HIGH).build(),
            KeyRange.lessThanLong(HIGH)),
        Arguments.of(
            "closedLong",
            KeyRange.builder().startInclusive(LOW).stopInclusive(HIGH).build(),
            KeyRange.closedLong(LOW, HIGH)),
        Arguments.of(
            "closedOpenLong",
            KeyRange.builder().startInclusive(LOW).stopExclusive(HIGH).build(),
            KeyRange.closedOpenLong(LOW, HIGH)),
        Arguments.of(
            "openClosedLong",
            KeyRange.builder().startExclusive(LOW).stopInclusive(HIGH).build(),
            KeyRange.openClosedLong(LOW, HIGH)),
        Arguments.of(
            "openLong",
            KeyRange.builder().startExclusive(LOW).stopExclusive(HIGH).build(),
            KeyRange.openLong(LOW, HIGH)),
        Arguments.of(
            "atLeastBackwardLong",
            KeyRange.builder().startInclusive(HIGH).reverse().build(),
            KeyRange.atLeastBackwardLong(HIGH)),
        Arguments.of(
            "greaterThanBackwardLong",
            KeyRange.builder().startExclusive(HIGH).reverse().build(),
            KeyRange.greaterThanBackwardLong(HIGH)),
        Arguments.of(
            "atMostBackwardLong",
            KeyRange.builder().stopInclusive(LOW).reverse().build(),
            KeyRange.atMostBackwardLong(LOW)),
        Arguments.of(
            "lessThanBackwardLong",
            KeyRange.builder().stopExclusive(LOW).reverse().build(),
            KeyRange.lessThanBackwardLong(LOW)),
        Arguments.of(
            "closedBackwardLong",
            KeyRange.builder().startInclusive(HIGH).stopInclusive(LOW).reverse().build(),
            KeyRange.closedBackwardLong(HIGH, LOW)),
        Arguments.of(
            "closedOpenBackwardLong",
            KeyRange.builder().startInclusive(HIGH).stopExclusive(LOW).reverse().build(),
            KeyRange.closedOpenBackwardLong(HIGH, LOW)),
        Arguments.of(
            "openClosedBackwardLong",
            KeyRange.builder().startExclusive(HIGH).stopInclusive(LOW).reverse().build(),
            KeyRange.openClosedBackwardLong(HIGH, LOW)),
        Arguments.of(
            "openBackwardLong",
            KeyRange.builder().startExclusive(HIGH).stopExclusive(LOW).reverse().build(),
            KeyRange.openBackwardLong(HIGH, LOW)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("equivalents")
  void matchesStaticFactory(
      final String name, final KeyRange<ByteBuffer> built, final KeyRange<ByteBuffer> expected) {
    assertThat(built.getType()).isEqualTo(expected.getType());
    assertThat(built.hasLongKeys()).isTrue();
    assertThat(expected.hasLongKeys()).isTrue();
    assertThat(built.getStartLong()).isEqualTo(expected.getStartLong());
    assertThat(built.getStopLong()).isEqualTo(expected.getStopLong());
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("equivalents")
  void bufferBoundsAreNull(
      final String name, final KeyRange<ByteBuffer> built, final KeyRange<ByteBuffer> expected) {
    assertThat(built.getStart()).isNull();
    assertThat(built.getStop()).isNull();
    assertThat(expected.getStart()).isNull();
    assertThat(expected.getStop()).isNull();
  }

  /** Every bounded type has a long form; {@code all} and {@code prefix} ranges do not. */
  @Test
  void coversEveryBoundedKeyRangeType() {
    final KeyRangeType[] bounded =
        Arrays.stream(KeyRangeType.values())
            .filter(t -> !t.name().endsWith("_ALL") && !t.name().endsWith("_PREFIX"))
            .toArray(KeyRangeType[]::new);
    assertThat(equivalents().map(a -> ((KeyRange<?>) a.get()[2]).getType()))
        .containsExactlyInAnyOrder(bounded);
  }

  @Test
  void bufferRangeIsNotALongRange() {
    final KeyRange<Integer> range = KeyRange.closed(1, 2);
    assertThat(range.hasLongKeys()).isFalse();
    assertThat(range.getStartLong()).isZero();
    assertThat(range.getStopLong()).isZero();
  }

  /** The sign boundary is where unsigned key order diverges from Java's signed long order. */
  @ParameterizedTest
  @ValueSource(longs = {Long.MIN_VALUE, -1L, 0L, 1L, Long.MAX_VALUE})
  void boundsAreKeptVerbatim(final long value) {
    assertThat(KeyRange.<ByteBuffer>atLeastLong(value).getStartLong()).isEqualTo(value);
    assertThat(KeyRange.<ByteBuffer>atMostLong(value).getStopLong()).isEqualTo(value);
    final KeyRange<ByteBuffer> range = KeyRange.closedLong(value, value);
    assertThat(range.getStartLong()).isEqualTo(value);
    assertThat(range.getStopLong()).isEqualTo(value);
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
    final KeyRange<ByteBuffer> range =
        KeyRange.builder().startInclusive(1L).startExclusive(LOW).stopInclusive(HIGH).build();
    assertThat(range.getType()).isEqualTo(KeyRangeType.FORWARD_OPEN_CLOSED);
    assertThat(range.getStartLong()).isEqualTo(LOW);
  }

  @Test
  void addressThresholdDefaultsToMinusOne() {
    assertThat(KeyRange.closedLong(LOW, HIGH).getAddressThreshold()).isEqualTo(-1);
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
    final KeyRange<ByteBuffer> range =
        KeyRange.builder().startInclusive(LOW).stopInclusive(HIGH).addressThreshold(1).build();
    assertThat(range.getAddressThreshold()).isEqualTo(1);
    assertThat(range.getType()).isEqualTo(KeyRangeType.FORWARD_CLOSED);
    assertThat(range.hasLongKeys()).isTrue();
  }

  @Test
  void addressThresholdRejectsNegative() {
    assertThatThrownBy(() -> KeyRange.builder().stopInclusive(HIGH).addressThreshold(-1))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
