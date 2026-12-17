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

import org.junit.jupiter.api.Test;

/** Tests {@link LongKeyRange.Builder} and {@link LongKeyRange.RangeBuilder}. */
public final class KeyRangeLongTest {

  @Test
  public void startInclusiveOnly() {
    final LongKeyRange range = LongKeyRange.builder().startInclusive(5L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_AT_LEAST);
  }

  @Test
  public void startExclusiveOnly() {
    final LongKeyRange range = LongKeyRange.builder().startExclusive(5L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_GREATER_THAN);
  }

  @Test
  public void stopInclusiveOnly() {
    final LongKeyRange range = LongKeyRange.builder().stopInclusive(5L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_AT_MOST);
  }

  @Test
  public void stopExclusiveOnly() {
    final LongKeyRange range = LongKeyRange.builder().stopExclusive(5L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_LESS_THAN);
  }

  @Test
  public void closedForward() {
    final LongKeyRange range = LongKeyRange.builder().startInclusive(1L).stopInclusive(9L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_CLOSED);
  }

  @Test
  public void closedOpenForward() {
    final LongKeyRange range = LongKeyRange.builder().startInclusive(1L).stopExclusive(9L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_CLOSED_OPEN);
  }

  @Test
  public void openClosedForward() {
    final LongKeyRange range = LongKeyRange.builder().startExclusive(1L).stopInclusive(9L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_OPEN_CLOSED);
  }

  @Test
  public void openForward() {
    final LongKeyRange range = LongKeyRange.builder().startExclusive(1L).stopExclusive(9L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_OPEN);
  }

  @Test
  public void reversedUsesBackwardTypes() {
    final LongKeyRange range =
        LongKeyRange.builder().reverse().startInclusive(9L).stopInclusive(1L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.BACKWARD_CLOSED);
  }

  @Test
  public void startThenStopOnRangeBuilder() {
    final LongKeyRange range = LongKeyRange.builder().startInclusive(1L).stop(9L, false).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_CLOSED_OPEN);
  }

  @Test
  public void start3ArgOnRangeBuilder() {
    final LongKeyRange range = LongKeyRange.builder().start(1L, false).stopInclusive(9L).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_OPEN_CLOSED);
  }

  @Test
  public void addressThresholdIsCarried() {
    final LongKeyRange range =
        LongKeyRange.builder().startInclusive(1L).stopInclusive(9L).addressThreshold(3).build();
    assertThat(range.getAddressThreshold()).isEqualTo(3);
  }
}
