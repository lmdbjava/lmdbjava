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

import io.netty.buffer.ByteBuf;
import java.nio.ByteBuffer;
import java.util.stream.Stream;
import org.agrona.DirectBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** Test {@link BufferUtils}. */
final class BufferUtilsTest {

  private static final long[] VALUES = {
    0L, 1L, -1L, Long.MIN_VALUE, Long.MAX_VALUE, 0x0123456789ABCDEFL
  };

  /** Each buffer type, paired with the proxy that reads its bytes, so encodings can be compared. */
  static Stream<Arguments> bufferTypes() {
    return Stream.of(
        Arguments.of(ByteBuffer.class, ByteBufferProxy.PROXY_OPTIMAL),
        Arguments.of(byte[].class, ByteArrayProxy.PROXY_BA),
        Arguments.of(DirectBuffer.class, DirectBufferProxy.PROXY_DB),
        Arguments.of(ByteBuf.class, ByteBufProxy.PROXY_NETTY));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("bufferTypes")
  <T> void roundTrip(final Class<T> type, final BufferProxy<T> proxy) {
    final BufferUtils<T> utils = BufferUtils.forBufferType(type);
    for (final long value : VALUES) {
      assertThat(utils.toLong(utils.fromLong(value))).isEqualTo(value);
    }
  }

  /** Every buffer type must encode identically, as they all write LMDB's native order bytes. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("bufferTypes")
  <T> void encodingMatchesByteArray(final Class<T> type, final BufferProxy<T> proxy) {
    final BufferUtils<T> utils = BufferUtils.forBufferType(type);
    final BufferUtils<byte[]> reference = BufferUtils.forBufferType(byte[].class);
    for (final long value : VALUES) {
      assertThat(proxy.getBytes(utils.fromLong(value))).isEqualTo(reference.fromLong(value));
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("bufferTypes")
  <T> void toLongRejectsWrongSize(final Class<T> type, final BufferProxy<T> proxy) {
    final BufferUtils<T> utils = BufferUtils.forBufferType(type);
    assertThatThrownBy(() -> utils.toLong(proxy.allocate()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("not a long");
  }

  @Test
  void unsupportedBufferTypeIsRejected() {
    assertThatThrownBy(() -> BufferUtils.forBufferType(String.class))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("java.lang.String");
  }

  /** The returned buffer must be usable as a key without any further positioning by the caller. */
  @Test
  void byteBufferIsReadyToUse() {
    final BufferUtils<ByteBuffer> utils = BufferUtils.forBufferType(ByteBuffer.class);
    final ByteBuffer buffer = utils.fromLong(42L);
    assertThat(buffer.position()).isZero();
    assertThat(buffer.remaining()).isEqualTo(Long.BYTES);
    assertThat(buffer.isDirect()).isTrue();
  }
}
