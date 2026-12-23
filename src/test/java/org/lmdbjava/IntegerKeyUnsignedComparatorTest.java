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

import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static org.assertj.core.api.Assertions.assertThat;

import java.lang.foreign.MemorySegment;
import org.junit.jupiter.api.Test;

public final class IntegerKeyUnsignedComparatorTest {

  private static final TrustedKeyComparator COMPARATOR = new IntegerKeyUnsignedComparator();

  @Test
  void compare() {
    assertThat(COMPARATOR.compare(TestUtils.bbNative(0), TestUtils.bbNative(1))).isLessThan(0);
    assertThat(COMPARATOR.compare(TestUtils.bbNative(-1), TestUtils.bbNative(0))).isGreaterThan(0);
    assertThat(
            COMPARATOR.compare(
                TestUtils.bbNative(Integer.MAX_VALUE), TestUtils.bbNative(Integer.MAX_VALUE)))
        .isZero();
    assertThat(
            COMPARATOR.compare(
                TestUtils.bbNative(Long.MAX_VALUE), TestUtils.bbNative(Long.MIN_VALUE)))
        .isLessThan(0);
  }

  @Test
  void compareRawUsesOffsetAndSize() {
    final MemorySegment first = TestUtils.bb(new byte[Long.BYTES * 2]);
    first.set(JAVA_LONG_UNALIGNED, Long.BYTES, -1L);
    final MemorySegment second = TestUtils.bbNative(0L);

    assertThat(COMPARATOR.compareRaw(first, Long.BYTES, Long.BYTES, second)).isGreaterThan(0);

    final MemorySegment intFirst = TestUtils.bb(new byte[Integer.BYTES * 2]);
    intFirst.set(JAVA_INT_UNALIGNED, Integer.BYTES, -1);
    assertThat(COMPARATOR.compareRaw(intFirst, Integer.BYTES, Integer.BYTES, TestUtils.bbNative(0)))
        .isGreaterThan(0);
  }
}
