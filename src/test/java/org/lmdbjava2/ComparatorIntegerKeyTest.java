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
package org.lmdbjava2;

import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava2.ComparatorResult.EQUAL_TO;
import static org.lmdbjava2.ComparatorResult.GREATER_THAN;
import static org.lmdbjava2.ComparatorResult.LESS_THAN;
import static org.lmdbjava2.TestUtils.ARENA;

import java.lang.foreign.MemorySegment;
import java.util.Comparator;
import java.util.Random;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** Tests the {@link DbiFlags#MDB_INTEGERKEY} comparator of {@link KeyComparators}. */
public final class ComparatorIntegerKeyTest {

  private static final Comparator<MemorySegment> COMPARATOR =
      KeyComparators.getComparator(DbiFlagSet.of(DbiFlags.MDB_INTEGERKEY));

  static Stream<Arguments> comparatorProvider() {
    return Stream.of(
        Arguments.argumentSet("NativeSegmentRunner", new SegmentRunner(false, 1)),
        Arguments.argumentSet("HeapSegmentRunner", new SegmentRunner(true, 1)),
        Arguments.argumentSet("SlicedSegmentRunner", new SegmentRunner(false, 3)));
  }

  private ComparatorResult compare(
      final ComparatorRunner comparatorRunner, final long o1, final long o2) {
    return ComparatorResult.get(comparatorRunner.compare(o1, o2));
  }

  private ComparatorResult compare(
      final ComparatorRunner comparatorRunner, final int o1, final int o2) {
    return ComparatorResult.get(comparatorRunner.compare(o1, o2));
  }

  @ParameterizedTest
  @MethodSource("comparatorProvider")
  void testLong(final ComparatorRunner comparator) {

    assertThat(compare(comparator, 0L, 0L)).isEqualTo(EQUAL_TO);
    assertThat(compare(comparator, Long.MAX_VALUE, Long.MAX_VALUE)).isEqualTo(EQUAL_TO);

    assertThat(compare(comparator, 0L, 1L)).isEqualTo(LESS_THAN);
    assertThat(compare(comparator, 0L, Long.MAX_VALUE)).isEqualTo(LESS_THAN);
    assertThat(compare(comparator, 0L, 10L)).isEqualTo(LESS_THAN);
    assertThat(compare(comparator, 10L, 100L)).isEqualTo(LESS_THAN);
    assertThat(compare(comparator, 10L, 1000L)).isEqualTo(LESS_THAN);

    assertThat(compare(comparator, 1L, 0L)).isEqualTo(GREATER_THAN);
    assertThat(compare(comparator, Long.MAX_VALUE, 0L)).isEqualTo(GREATER_THAN);
    // Unsigned, as LMDB compares them
    assertThat(compare(comparator, -1L, 0L)).isEqualTo(GREATER_THAN);
  }

  @ParameterizedTest
  @MethodSource("comparatorProvider")
  void testInt(final ComparatorRunner comparator) {

    assertThat(compare(comparator, 0, 0)).isEqualTo(EQUAL_TO);
    assertThat(compare(comparator, Integer.MAX_VALUE, Integer.MAX_VALUE)).isEqualTo(EQUAL_TO);

    assertThat(compare(comparator, 0, 1)).isEqualTo(LESS_THAN);
    assertThat(compare(comparator, 0, Integer.MAX_VALUE)).isEqualTo(LESS_THAN);
    assertThat(compare(comparator, 0, 10)).isEqualTo(LESS_THAN);
    assertThat(compare(comparator, 10, 100)).isEqualTo(LESS_THAN);
    assertThat(compare(comparator, 10, 1000)).isEqualTo(LESS_THAN);

    assertThat(compare(comparator, 1, 0)).isEqualTo(GREATER_THAN);
    assertThat(compare(comparator, Integer.MAX_VALUE, 0)).isEqualTo(GREATER_THAN);
    // Unsigned, as LMDB compares them
    assertThat(compare(comparator, -1, 0)).isEqualTo(GREATER_THAN);
  }

  @ParameterizedTest
  @MethodSource("comparatorProvider")
  void testRandomLong(final ComparatorRunner runner) {
    final Random random = new Random(3239480);

    // 5mil random longs to compare
    final long[] values = random.longs().filter(i -> i >= 0).limit(5_000_000).toArray();

    for (int i = 1; i < values.length; i++) {
      final long long1 = values[i - 1];
      final long long2 = values[i];
      // Make sure the comparator under test gives the same outcome as just comparing two longs
      final ComparatorResult result = ComparatorResult.get(runner.compare(long1, long2));
      final ComparatorResult expectedResult = ComparatorResult.get(Long.compare(long1, long2));
      assertThat(result)
          .withFailMessage(() -> "Compare mismatch - long1: " + long1 + ", long2: " + long2)
          .isEqualTo(expectedResult);

      final ComparatorResult result2 = ComparatorResult.get(runner.compare(long2, long1));
      assertThat(result2)
          .withFailMessage(() -> "Compare mismatch - long2: " + long2 + ", long1: " + long1)
          .isEqualTo(expectedResult.opposite());
    }
  }

  @ParameterizedTest
  @MethodSource("comparatorProvider")
  void testRandomInt(final ComparatorRunner runner) {
    final Random random = new Random(3239480);

    // 5mil random ints to compare
    final int[] values = random.ints().filter(i -> i >= 0).limit(5_000_000).toArray();

    for (int i = 1; i < values.length; i++) {
      final int int1 = values[i - 1];
      final int int2 = values[i];
      // Make sure the comparator under test gives the same outcome as just comparing two ints
      final ComparatorResult result = ComparatorResult.get(runner.compare(int1, int2));
      final ComparatorResult expectedResult = ComparatorResult.get(Integer.compare(int1, int2));
      assertThat(result)
          .withFailMessage(() -> "Compare mismatch - int1: " + int1 + ", int2: " + int2)
          .isEqualTo(expectedResult);

      final ComparatorResult result2 = ComparatorResult.get(runner.compare(int2, int1));
      assertThat(result2)
          .withFailMessage(() -> "Compare mismatch - int2: " + int2 + ", int1: " + int1)
          .isEqualTo(expectedResult.opposite());
    }
  }

  @Test
  void lengthMismatchRejected() {
    final MemorySegment four = ARENA.allocate(Integer.BYTES);
    final MemorySegment eight = ARENA.allocate(Long.BYTES);
    assertThatThrownBy(() -> COMPARATOR.compare(four, eight))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Length mismatch");
  }

  /** Writes each number in native order to a segment, then compares them. */
  private static final class SegmentRunner implements ComparatorRunner {

    // Reused for every comparison, as allocating millions of native segments is slow
    private final MemorySegment long1Seg;
    private final MemorySegment long2Seg;
    private final MemorySegment int1Seg;
    private final MemorySegment int2Seg;

    /**
     * @param heap whether the segments are on the heap rather than native
     * @param times each segment is a slice of one this many times its size
     */
    SegmentRunner(final boolean heap, final int times) {
      long1Seg = allocate(heap, times, Long.BYTES);
      long2Seg = allocate(heap, times, Long.BYTES);
      int1Seg = allocate(heap, times, Integer.BYTES);
      int2Seg = allocate(heap, times, Integer.BYTES);
    }

    private static MemorySegment allocate(final boolean heap, final int times, final int size) {
      final MemorySegment whole =
          heap ? MemorySegment.ofArray(new long[times]) : ARENA.allocate((long) size * times);
      // Bytes past the key that would change the result if they were compared
      whole.fill((byte) 0x55);
      return whole.asSlice(0, size);
    }

    @Override
    public int compare(final long long1, final long long2) {
      final MemorySegment o1 = long1Seg;
      final MemorySegment o2 = long2Seg;
      o1.set(JAVA_LONG_UNALIGNED, 0, long1);
      o2.set(JAVA_LONG_UNALIGNED, 0, long2);
      return COMPARATOR.compare(o1, o2);
    }

    @Override
    public int compare(final int int1, final int int2) {
      final MemorySegment o1 = int1Seg;
      final MemorySegment o2 = int2Seg;
      o1.set(JAVA_INT_UNALIGNED, 0, int1);
      o2.set(JAVA_INT_UNALIGNED, 0, int2);
      return COMPARATOR.compare(o1, o2);
    }
  }

  /** Compares longs or ints written to the type under test. */
  private interface ComparatorRunner {

    int compare(long long1, long long2);

    int compare(int int1, int int2);
  }
}
