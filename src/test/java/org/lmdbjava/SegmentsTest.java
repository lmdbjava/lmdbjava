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
import static org.lmdbjava.TestUtils.getBytes;

import java.lang.foreign.MemorySegment;
import java.util.function.Function;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/// Tests [Segments#containsPrefix] and [Segments#prefixSuccessor].
final class SegmentsTest {

  static Stream<Arguments> proxies() {
    return Stream.of(
        Arguments.argumentSet("native", new Adapter(TestUtils::bb)),
        Arguments.argumentSet("heap", new Adapter(MemorySegment::ofArray)));
  }

  private static byte[] bytes(final int... values) {
    final byte[] array = new byte[values.length];
    for (int i = 0; i < values.length; i++) {
      array[i] = (byte) values[i];
    }
    return array;
  }

  @ParameterizedTest
  @MethodSource("proxies")
  void containsPrefixMatches(final Adapter adapter) {
    // A shorter prefix that matches the leading bytes.
    assertThat(adapter.containsPrefix(bytes(1, 2, 3, 4), bytes(1, 2))).isTrue();
    // An identical buffer contains itself as a prefix.
    assertThat(adapter.containsPrefix(bytes(1, 2, 3, 4), bytes(1, 2, 3, 4))).isTrue();
    // The empty prefix is contained by anything (including the empty buffer).
    assertThat(adapter.containsPrefix(bytes(1, 2, 3, 4), bytes())).isTrue();
    assertThat(adapter.containsPrefix(bytes(), bytes())).isTrue();
    // Unsigned byte comparison: 0x80 must be treated as greater than 0x01, not negative.
    assertThat(adapter.containsPrefix(bytes(0x80, 0x00), bytes(0x80))).isTrue();
  }

  @ParameterizedTest
  @MethodSource("proxies")
  void containsPrefixRejects(final Adapter adapter) {
    // Same length, differing byte.
    assertThat(adapter.containsPrefix(bytes(1, 2, 3, 4), bytes(1, 3))).isFalse();
    // A prefix longer than the buffer can never be contained.
    assertThat(adapter.containsPrefix(bytes(1, 2), bytes(1, 2, 3))).isFalse();
    assertThat(adapter.containsPrefix(bytes(), bytes(1))).isFalse();
    // Leading byte differs.
    assertThat(adapter.containsPrefix(bytes(2, 2, 3, 4), bytes(1))).isFalse();
  }

  @ParameterizedTest
  @MethodSource("proxies")
  void incrementSimple(final Adapter adapter) {
    assertThat(adapter.increment(bytes(5))).containsExactly(bytes(6));
    assertThat(adapter.increment(bytes(0))).containsExactly(bytes(1));
    // Only the least significant (last) byte changes when it is not 0xFF.
    assertThat(adapter.increment(bytes(0x12, 0x34))).containsExactly(bytes(0x12, 0x35));
    assertThat(adapter.increment(bytes(0x12, 0xFE))).containsExactly(bytes(0x12, 0xFF));
  }

  @ParameterizedTest
  @MethodSource("proxies")
  void incrementTruncatesTrailing0xFfToTightSuccessor(final Adapter adapter) {
    // When the least significant byte(s) are 0xFF, the next non-0xFF byte to the left is
    // incremented and the trailing 0xFF bytes are dropped, giving the tight prefix successor.
    // e.g. {0x01,0xFF} -> {0x02} (not {0x02,0xFF}); this prevents reverse prefix iteration from
    // over-shooting onto an unrelated higher key.
    assertThat(adapter.increment(bytes(0x01, 0xFF))).containsExactly(bytes(0x02));
    assertThat(adapter.increment(bytes(0x01, 0xFF, 0xFF))).containsExactly(bytes(0x02));
    assertThat(adapter.increment(bytes(0x12, 0xFF))).containsExactly(bytes(0x13));
  }

  @ParameterizedTest
  @MethodSource("proxies")
  void incrementReturnsNullWhenNoUpperBound(final Adapter adapter) {
    // All bytes already at max unsigned value: no "one bigger" buffer exists.
    assertThat(adapter.increment(bytes(0xFF))).isNull();
    assertThat(adapter.increment(bytes(0xFF, 0xFF))).isNull();
    // An empty buffer has no byte to increment.
    assertThat(adapter.increment(bytes())).isNull();
  }

  private record Adapter(Function<byte[], MemorySegment> segment) {

    boolean containsPrefix(final byte[] buffer, final byte[] prefix) {
      return Segments.containsPrefix(
          segment.apply(buffer), segment.apply(prefix), LexicographicKeyComparator.INSTANCE);
    }

    byte[] increment(final byte[] buffer) {
      return getBytes(Segments.prefixSuccessor(segment.apply(buffer)));
    }
  }
}
