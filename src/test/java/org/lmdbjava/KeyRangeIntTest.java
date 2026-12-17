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

/** Tests {@link IntKeyRange.Builder} and {@link IntKeyRange.RangeBuilder}. */
public final class KeyRangeIntTest {

  @Test
  public void startInclusiveOnly() {
    final IntKeyRange range = IntKeyRange.builder().startInclusive(5).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_AT_LEAST);
  }

  @Test
  public void startExclusiveOnly() {
    final IntKeyRange range = IntKeyRange.builder().startExclusive(5).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_GREATER_THAN);
  }

  @Test
  public void stopInclusiveOnly() {
    final IntKeyRange range = IntKeyRange.builder().stopInclusive(5).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_AT_MOST);
  }

  @Test
  public void stopExclusiveOnly() {
    final IntKeyRange range = IntKeyRange.builder().stopExclusive(5).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_LESS_THAN);
  }

  @Test
  public void closedForward() {
    final IntKeyRange range = IntKeyRange.builder().startInclusive(1).stopInclusive(9).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_CLOSED);
  }

  @Test
  public void closedOpenForward() {
    final IntKeyRange range = IntKeyRange.builder().startInclusive(1).stopExclusive(9).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_CLOSED_OPEN);
  }

  @Test
  public void openClosedForward() {
    final IntKeyRange range = IntKeyRange.builder().startExclusive(1).stopInclusive(9).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_OPEN_CLOSED);
  }

  @Test
  public void openForward() {
    final IntKeyRange range = IntKeyRange.builder().startExclusive(1).stopExclusive(9).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_OPEN);
  }

  @Test
  public void reversedUsesBackwardTypes() {
    final IntKeyRange range =
        IntKeyRange.builder().reverse().startInclusive(9).stopInclusive(1).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.BACKWARD_CLOSED);
  }

  @Test
  public void startThenStopOnRangeBuilder() {
    final IntKeyRange range = IntKeyRange.builder().startInclusive(1).stop(9, false).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_CLOSED_OPEN);
  }

  @Test
  public void start3ArgOnRangeBuilder() {
    final IntKeyRange range = IntKeyRange.builder().start(1, false).stopInclusive(9).build();
    assertThat(range.type()).isEqualTo(KeyRangeType.FORWARD_OPEN_CLOSED);
  }

  @Test
  public void addressThresholdIsCarried() {
    final IntKeyRange range =
        IntKeyRange.builder().startInclusive(1).stopInclusive(9).addressThreshold(3).build();
    assertThat(range.getAddressThreshold()).isEqualTo(3);
  }
}
