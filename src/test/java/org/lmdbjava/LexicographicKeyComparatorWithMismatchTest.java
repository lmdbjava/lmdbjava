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

import java.lang.foreign.MemorySegment;
import org.junit.jupiter.api.Test;

public final class LexicographicKeyComparatorWithMismatchTest {

  private static final TrustedKeyComparator COMPARATOR =
      new LexicographicKeyComparatorWithMismatch();

  @Test
  void compare() {
    assertThat(
            COMPARATOR.compare(
                TestUtils.bb(new byte[] {1, 2, 3}), TestUtils.bb(new byte[] {1, 2, 4})))
        .isLessThan(0);
    assertThat(
            COMPARATOR.compare(
                TestUtils.bb(new byte[] {(byte) 0xff}), TestUtils.bb(new byte[] {0})))
        .isGreaterThan(0);
    assertThat(COMPARATOR.compare(TestUtils.bb(new byte[] {4, 5}), TestUtils.bb(new byte[] {4, 5})))
        .isZero();
    assertThat(
            COMPARATOR.compare(TestUtils.bb(new byte[] {4, 5}), TestUtils.bb(new byte[] {4, 5, 6})))
        .isLessThan(0);
  }

  @Test
  void compareRawUsesOffsetAndSize() {
    final MemorySegment first = TestUtils.bb(new byte[] {9, 1, 2, 8});
    final MemorySegment second = TestUtils.bb(new byte[] {1, 3});

    assertThat(COMPARATOR.compareRaw(first, 1, 2, second)).isLessThan(0);
    assertThat(COMPARATOR.compareRaw(first, 1, 2, TestUtils.bb(new byte[] {1, 2}))).isZero();
  }
}
