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

import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** Test {@link BufferProxy#fromLong(long)} and {@link BufferProxy#toLong(Object)}. */
final class BufferProxyLongTest {

  private static final long[] VALUES = {
    0L, 1L, -1L, Long.MIN_VALUE, Long.MAX_VALUE, 0x0123456789ABCDEFL
  };

  static Stream<Arguments> proxies() {
    return Stream.of(
        Arguments.of("ByteBuffer", ByteBufferProxy.PROXY_OPTIMAL),
        Arguments.of("ByteBuffer safe", ByteBufferProxy.PROXY_SAFE),
        Arguments.of("byte[]", ByteArrayProxy.PROXY_BA),
        Arguments.of("DirectBuffer", DirectBufferProxy.PROXY_DB),
        Arguments.of("ByteBuf", ByteBufProxy.PROXY_NETTY));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("proxies")
  <T> void roundTrip(final String name, final BufferProxy<T> proxy) {
    for (final long value : VALUES) {
      assertThat(proxy.toLong(proxy.fromLong(value))).isEqualTo(value);
    }
  }

  /** Every proxy must encode identically, as they all write LMDB's native order bytes. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("proxies")
  <T> void encodingMatchesByteArrayProxy(final String name, final BufferProxy<T> proxy) {
    for (final long value : VALUES) {
      final T buffer = proxy.fromLong(value);
      assertThat(proxy.getBytes(buffer)).isEqualTo(ByteArrayProxy.PROXY_BA.fromLong(value));
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("proxies")
  <T> void toLongRejectsWrongSize(final String name, final BufferProxy<T> proxy) {
    assertThatThrownBy(() -> proxy.toLong(proxy.allocate()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("not a long");
  }

  /** A proxy that does not override the methods must say so rather than misencode. */
  @SuppressWarnings("PMD")
  @org.junit.jupiter.api.Test
  void defaultImplementationIsUnsupported() {
    final BufferProxy<byte[]> proxy = new UnsupportedProxy();
    assertThatThrownBy(() -> proxy.fromLong(1L)).isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> proxy.toLong(new byte[Long.BYTES]))
        .isInstanceOf(UnsupportedOperationException.class);
  }

  /** A minimal proxy that inherits the default long behaviour. */
  private static final class UnsupportedProxy extends BufferProxy<byte[]> {

    @Override
    protected byte[] allocate() {
      return new byte[0];
    }

    @Override
    protected void deallocate(final byte[] buff) {
      // nothing to do
    }

    @Override
    protected byte[] getBytes(final byte[] buffer) {
      return buffer;
    }

    @Override
    public java.util.Comparator<byte[]> getComparator(final DbiFlagSet dbiFlagSet) {
      return ByteArrayProxy.PROXY_BA.getComparator(dbiFlagSet);
    }

    @Override
    protected jnr.ffi.Pointer in(final byte[] buffer, final jnr.ffi.Pointer ptr) {
      throw new UnsupportedOperationException();
    }

    @Override
    protected jnr.ffi.Pointer in(final byte[] buffer, final int size, final jnr.ffi.Pointer ptr) {
      throw new UnsupportedOperationException();
    }

    @Override
    protected byte[] out(final byte[] buffer, final jnr.ffi.Pointer ptr) {
      throw new UnsupportedOperationException();
    }

    @Override
    protected boolean containsPrefix(final byte[] buffer, final byte[] prefixBuffer) {
      throw new UnsupportedOperationException();
    }

    @Override
    protected byte[] prefixSuccessor(final byte[] buffer) {
      throw new UnsupportedOperationException();
    }
  }
}
