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
import static org.lmdbjava.BufferProxy.MDB_VAL_STRUCT_SIZE;
import static org.lmdbjava.BufferProxy.STRUCT_FIELD_OFFSET_DATA;
import static org.lmdbjava.BufferProxy.STRUCT_FIELD_OFFSET_SIZE;
import static org.lmdbjava.ByteArrayProxy.PROXY_BA;
import static org.lmdbjava.ByteBufProxy.PROXY_NETTY;
import static org.lmdbjava.ByteBufferProxy.PROXY_OPTIMAL;
import static org.lmdbjava.ByteBufferProxy.PROXY_SAFE;
import static org.lmdbjava.DirectBufferProxy.PROXY_DB;
import static org.lmdbjava.Library.RUNTIME;

import jnr.ffi.Pointer;
import org.junit.jupiter.api.Test;

/** Test every {@link BufferProxy} rejects values too large for a Java buffer. */
public final class BufferProxySizeTest {

  private static final long TOO_LARGE = Integer.MAX_VALUE + 1L;

  @Test
  void valuesOverTwoGibibytesRejected() {
    assertRejected(PROXY_BA);
    assertRejected(PROXY_OPTIMAL);
    assertRejected(PROXY_SAFE);
    assertRejected(PROXY_NETTY);
    assertRejected(PROXY_DB);
  }

  @Test
  void sizesFillTheWholeField() {
    assertWholeSize(PROXY_BA);
    assertWholeSize(PROXY_OPTIMAL);
    assertWholeSize(PROXY_SAFE);
    assertWholeSize(PROXY_NETTY);
    assertWholeSize(PROXY_DB);
  }

  /**
   * Each proxy must write all eight bytes of {@code mv_size}, including on Windows, where a C
   * {@code long} has four.
   */
  private static <T> void assertWholeSize(final BufferProxy<T> proxy) {
    final Pointer val = RUNTIME.getMemoryManager().allocateDirect(MDB_VAL_STRUCT_SIZE);
    for (int i = 0; i < MDB_VAL_STRUCT_SIZE; i++) {
      val.putByte(i, (byte) 0xFF);
    }
    final T buffer = proxy.allocate();
    proxy.in(buffer, val);
    assertThat(val.getLongLong(STRUCT_FIELD_OFFSET_SIZE))
        .as(proxy.getClass().getSimpleName())
        .isBetween(0L, (long) Integer.MAX_VALUE);
    proxy.deallocate(buffer);
  }

  private static <T> void assertRejected(final BufferProxy<T> proxy) {
    final Pointer val = RUNTIME.getMemoryManager().allocateDirect(MDB_VAL_STRUCT_SIZE);
    val.putAddress(STRUCT_FIELD_OFFSET_DATA, 0L);
    val.putAddress(STRUCT_FIELD_OFFSET_SIZE, TOO_LARGE);
    final T buffer = proxy.allocate();
    assertThatThrownBy(() -> proxy.out(buffer, val)).isInstanceOf(LmdbException.class);
  }
}
