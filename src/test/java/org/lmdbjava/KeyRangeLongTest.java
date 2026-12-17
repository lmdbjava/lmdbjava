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
import static org.lmdbjava.TestUtils.bb;

import org.junit.jupiter.api.Test;

/**
 * Tests the long-bound overloads on {@link MemorySegmentKeyRange.Builder} and {@link
 * MemorySegmentKeyRange.RangeBuilder}.
 */
public final class KeyRangeLongTest {

  @Test
  public void startInclusiveOnly() {
    final MemorySegmentKeyRange range = MemorySegmentKeyRange.builder().startInclusive(5L).build();
    assertThat(range.longKeys()).isTrue();
    assertThat(range.startLong()).isEqualTo(5L);
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_AT_LEAST);
  }

  @Test
  public void startExclusiveOnly() {
    final MemorySegmentKeyRange range = MemorySegmentKeyRange.builder().startExclusive(5L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_GREATER_THAN);
  }

  @Test
  public void stopInclusiveOnly() {
    final MemorySegmentKeyRange range = MemorySegmentKeyRange.builder().stopInclusive(5L).build();
    assertThat(range.longKeys()).isTrue();
    assertThat(range.stopLong()).isEqualTo(5L);
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_AT_MOST);
  }

  @Test
  public void stopExclusiveOnly() {
    final MemorySegmentKeyRange range = MemorySegmentKeyRange.builder().stopExclusive(5L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_LESS_THAN);
  }

  @Test
  public void closedForward() {
    final MemorySegmentKeyRange range =
        MemorySegmentKeyRange.builder().startInclusive(1L).stopInclusive(9L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_CLOSED);
    assertThat(range.startLong()).isEqualTo(1L);
    assertThat(range.stopLong()).isEqualTo(9L);
  }

  @Test
  public void closedOpenForward() {
    final MemorySegmentKeyRange range =
        MemorySegmentKeyRange.builder().startInclusive(1L).stopExclusive(9L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_CLOSED_OPEN);
  }

  @Test
  public void openClosedForward() {
    final MemorySegmentKeyRange range =
        MemorySegmentKeyRange.builder().startExclusive(1L).stopInclusive(9L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_OPEN_CLOSED);
  }

  @Test
  public void openForward() {
    final MemorySegmentKeyRange range =
        MemorySegmentKeyRange.builder().startExclusive(1L).stopExclusive(9L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_OPEN);
  }

  @Test
  public void reversedUsesBackwardTypes() {
    final MemorySegmentKeyRange range =
        MemorySegmentKeyRange.builder().reverse().startInclusive(9L).stopInclusive(1L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.BACKWARD_CLOSED);
  }

  @Test
  public void startThenStopOnRangeBuilder() {
    final MemorySegmentKeyRange range =
        MemorySegmentKeyRange.builder().startInclusive(1L).stop(9L, false).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_CLOSED_OPEN);
    assertThat(range.startLong()).isEqualTo(1L);
    assertThat(range.stopLong()).isEqualTo(9L);
  }

  @Test
  public void start3ArgOnRangeBuilder() {
    final MemorySegmentKeyRange range =
        MemorySegmentKeyRange.builder().start(1L, false).stopInclusive(9L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_OPEN_CLOSED);
  }

  @Test
  public void addressThresholdIsCarried() {
    final MemorySegmentKeyRange range =
        MemorySegmentKeyRange.builder()
            .startInclusive(1L)
            .stopInclusive(9L)
            .addressThreshold(3)
            .build();
    assertThat(range.getAddressThreshold()).isEqualTo(3);
  }

  @Test
  public void bufferRangeIsNotLongKeys() {
    final MemorySegmentKeyRange range =
        MemorySegmentKeyRange.builder().startInclusive(bb(1L)).stopInclusive(bb(9L)).build();
    assertThat(range.longKeys()).isFalse();
  }

  @Test
  public void mixingLongStartWithBufferStopRejected() {
    assertThatThrownBy(
            () -> MemorySegmentKeyRange.builder().startInclusive(1L).stop(bb(9L), true).build())
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void mixingBufferStartWithLongStopRejected() {
    assertThatThrownBy(
            () -> MemorySegmentKeyRange.builder().start(bb(1L), true).stopInclusive(9L).build())
        .isInstanceOf(IllegalArgumentException.class);
  }
}
