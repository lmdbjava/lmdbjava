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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava2.ComparatorResult.EQUAL_TO;
import static org.lmdbjava2.ComparatorResult.GREATER_THAN;
import static org.lmdbjava2.ComparatorResult.LESS_THAN;
import static org.lmdbjava2.TestUtils.ARENA;

import com.google.common.primitives.SignedBytes;
import com.google.common.primitives.UnsignedBytes;
import java.lang.foreign.MemorySegment;
import java.util.Comparator;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.ArgumentsProvider;
import org.junit.jupiter.params.provider.ArgumentsSource;
import org.junit.jupiter.params.support.ParameterDeclarations;

/** Tests the {@link KeyComparators} byte order against reference comparators. */
public final class ComparatorTest {

  // H = 1 (high), L = 0 (low), X = byte not set in buffer
  private static final byte[] HL = buffer(1, 0);
  private static final byte[] HLLLLLLL = buffer(1, 0, 0, 0, 0, 0, 0, 0);
  private static final byte[] HLLLLLLX = buffer(1, 0, 0, 0, 0, 0, 0);
  private static final byte[] HX = buffer(1);
  private static final byte[] LH = buffer(0, 1);
  private static final byte[] LHLLLLLL = buffer(0, 1, 0, 0, 0, 0, 0, 0);
  private static final byte[] LL = buffer(0, 0);
  private static final byte[] LLLLLLLL = buffer(0, 0, 0, 0, 0, 0, 0, 0);
  private static final byte[] LLLLLLLX = buffer(0, 0, 0, 0, 0, 0, 0);
  private static final byte[] LX = buffer(0);
  private static final byte[] XX = buffer();

  static class MyArgumentProvider implements ArgumentsProvider {
    @Override
    public Stream<? extends Arguments> provideArguments(
        ParameterDeclarations parameters, ExtensionContext context) {
      return Stream.of(
          Arguments.argumentSet("StringRunner", new StringRunner()),
          Arguments.argumentSet("NativeSegmentRunner", new NativeSegmentRunner()),
          Arguments.argumentSet("SlicedSegmentRunner", new SlicedSegmentRunner()),
          Arguments.argumentSet("GuavaUnsignedBytes", new GuavaUnsignedBytes()),
          Arguments.argumentSet("GuavaSignedBytes", new GuavaSignedBytes()));
    }
  }

  @Test
  void reverseKeyHasNoJavaComparator() {
    assertThatThrownBy(() -> KeyComparators.getComparator(DbiFlagSet.of(DbiFlags.MDB_REVERSEKEY)))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private static byte[] buffer(final int... bytes) {
    final byte[] array = new byte[bytes.length];
    for (int i = 0; i < bytes.length; i++) {
      array[i] = (byte) bytes[i];
    }
    return array;
  }

  private static ComparatorResult compare(
      final Comparator<byte[]> comparator, final byte[] o1, final byte[] o2) {
    return ComparatorResult.get(comparator.compare(o1, o2));
  }

  @ParameterizedTest
  @ArgumentsSource(MyArgumentProvider.class)
  void atLeastOneBufferHasEightBytes(final ComparatorRunner comparator) {
    assertThat(compare(comparator, HLLLLLLL, LLLLLLLL)).isEqualTo(GREATER_THAN);
    assertThat(compare(comparator, LLLLLLLL, HLLLLLLL)).isEqualTo(LESS_THAN);

    assertThat(compare(comparator, LHLLLLLL, LLLLLLLL)).isEqualTo(GREATER_THAN);
    assertThat(compare(comparator, LLLLLLLL, LHLLLLLL)).isEqualTo(LESS_THAN);

    assertThat(compare(comparator, LLLLLLLL, LLLLLLLX)).isEqualTo(GREATER_THAN);
    assertThat(compare(comparator, LLLLLLLX, LLLLLLLL)).isEqualTo(LESS_THAN);

    assertThat(compare(comparator, HLLLLLLL, HLLLLLLX)).isEqualTo(GREATER_THAN);
    assertThat(compare(comparator, HLLLLLLX, HLLLLLLL)).isEqualTo(LESS_THAN);

    assertThat(compare(comparator, HLLLLLLX, LHLLLLLL)).isEqualTo(GREATER_THAN);
    assertThat(compare(comparator, LHLLLLLL, HLLLLLLX)).isEqualTo(LESS_THAN);
  }

  @ParameterizedTest
  @ArgumentsSource(MyArgumentProvider.class)
  void buffersOfTwoBytes(final ComparatorRunner comparator) {
    assertThat(compare(comparator, LL, XX)).isEqualTo(GREATER_THAN);
    assertThat(compare(comparator, XX, LL)).isEqualTo(LESS_THAN);

    assertThat(compare(comparator, LL, LX)).isEqualTo(GREATER_THAN);
    assertThat(compare(comparator, LX, LL)).isEqualTo(LESS_THAN);

    assertThat(compare(comparator, LH, LX)).isEqualTo(GREATER_THAN);
    assertThat(compare(comparator, LX, HL)).isEqualTo(LESS_THAN);

    assertThat(compare(comparator, HX, LL)).isEqualTo(GREATER_THAN);
    assertThat(compare(comparator, LH, HX)).isEqualTo(LESS_THAN);
  }

  @ParameterizedTest
  @ArgumentsSource(MyArgumentProvider.class)
  void equalBuffers(final ComparatorRunner comparator) {
    assertThat(compare(comparator, LL, LL)).isEqualTo(EQUAL_TO);
    assertThat(compare(comparator, HX, HX)).isEqualTo(EQUAL_TO);
    assertThat(compare(comparator, LH, LH)).isEqualTo(EQUAL_TO);
    assertThat(compare(comparator, LL, LL)).isEqualTo(EQUAL_TO);
    assertThat(compare(comparator, LX, LX)).isEqualTo(EQUAL_TO);

    assertThat(compare(comparator, HLLLLLLL, HLLLLLLL)).isEqualTo(EQUAL_TO);
    assertThat(compare(comparator, HLLLLLLX, HLLLLLLX)).isEqualTo(EQUAL_TO);
    assertThat(compare(comparator, LHLLLLLL, LHLLLLLL)).isEqualTo(EQUAL_TO);
    assertThat(compare(comparator, LLLLLLLL, LLLLLLLL)).isEqualTo(EQUAL_TO);
    assertThat(compare(comparator, LLLLLLLX, LLLLLLLX)).isEqualTo(EQUAL_TO);
  }

  // Bytes above 0x7F sort after those below, unlike a signed comparison.
  @Test
  void bytesAreUnsigned() {
    final Comparator<MemorySegment> c = KeyComparators.getComparator();
    assertThat(c.compare(native_(buffer(0x80)), native_(buffer(0x7F)))).isPositive();
    assertThat(c.compare(native_(buffer(0xFF, 0)), native_(buffer(0x01, 0xFF)))).isPositive();
  }

  private static MemorySegment native_(final byte[] bytes) {
    return TestUtils.bytes(bytes);
  }

  /** Tests {@link KeyComparators} on native segments sized to the bytes. */
  private static final class NativeSegmentRunner implements ComparatorRunner {

    @Override
    public int compare(final byte[] o1, final byte[] o2) {
      return KeyComparators.getComparator().compare(native_(o1), native_(o2));
    }
  }

  /**
   * Tests {@link KeyComparators} on slices of larger segments, heap and native, so bytes past a
   * key's end are never compared.
   */
  private static final class SlicedSegmentRunner implements ComparatorRunner {

    @Override
    public int compare(final byte[] o1, final byte[] o2) {
      final Comparator<MemorySegment> c = KeyComparators.getComparator();
      final int result = c.compare(slice(o1, 3, false), slice(o2, 2, true));
      assertThat(c.compare(slice(o1, 2, true), slice(o2, 3, false))).isEqualTo(result);
      return result;
    }

    private static MemorySegment slice(final byte[] bytes, final int times, final boolean heap) {
      final int capacity = Math.max(1, bytes.length * times);
      final MemorySegment whole =
          heap ? MemorySegment.ofArray(new byte[capacity]) : ARENA.allocate(capacity);
      // Fill past the key with bytes that would change the result if they were compared
      whole.fill((byte) 0x55);
      MemorySegment.copy(bytes, 0, whole, JAVA_BYTE, 0, bytes.length);
      return whole.asSlice(0, bytes.length);
    }
  }

  /** Tests using Guava's {@link SignedBytes} comparator. */
  private static final class GuavaSignedBytes implements ComparatorRunner {

    @Override
    public int compare(final byte[] o1, final byte[] o2) {
      final Comparator<byte[]> c = SignedBytes.lexicographicalComparator();
      return c.compare(o1, o2);
    }
  }

  /** Tests using Guava's {@link UnsignedBytes} comparator. */
  private static final class GuavaUnsignedBytes implements ComparatorRunner {

    @Override
    public int compare(final byte[] o1, final byte[] o2) {
      final Comparator<byte[]> c = UnsignedBytes.lexicographicalComparator();
      return c.compare(o1, o2);
    }
  }

  /**
   * Tests {@link String} by providing a reference implementation of what a comparator involving
   * ASCII-encoded bytes should return.
   */
  private static final class StringRunner implements ComparatorRunner {

    @Override
    public int compare(final byte[] o1, final byte[] o2) {
      final String o1s = new String(o1, US_ASCII);
      final String o2s = new String(o2, US_ASCII);
      return o1s.compareTo(o2s);
    }
  }

  /** A comparator of the test's byte arrays, converted to what is under test. */
  private interface ComparatorRunner extends Comparator<byte[]> {

    /**
     * Convert the passed byte arrays into the type under test and then invoke its comparator.
     *
     * @param o1 lhs buffer content
     * @param o2 rhs buffer content
     * @return as per {@link Comparable}
     */
    @Override
    int compare(byte[] o1, byte[] o2);
  }
}
