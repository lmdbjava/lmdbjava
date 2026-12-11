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
package org.lmdbjava.external;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.foreign.MemorySegment;
import java.util.Comparator;
import org.junit.jupiter.api.Test;
import org.lmdbjava.BufferProxy;
import org.lmdbjava.DbiFlagSet;

/**
 * Checks that a {@link BufferProxy} can still be implemented outside the {@code org.lmdbjava}
 * package. If an abstract method is added that outside code cannot override, this class stops
 * compiling.
 */
final class CustomBufferProxyTest {

  /** A proxy that only needs to compile, so its methods are never called. */
  private static final class CustomProxy extends BufferProxy<Object> {

    @Override
    protected Object allocate() {
      throw new UnsupportedOperationException();
    }

    @Override
    protected void deallocate(final Object buff) {
      throw new UnsupportedOperationException();
    }

    @Override
    protected byte[] getBytes(final Object buffer) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Comparator<Object> getComparator(final DbiFlagSet dbiFlagSet) {
      throw new UnsupportedOperationException();
    }

    @Override
    protected MemorySegment in(final Object buffer, final MemorySegment ptr) {
      throw new UnsupportedOperationException();
    }

    @Override
    protected MemorySegment in(final Object buffer, final int size, final MemorySegment ptr) {
      throw new UnsupportedOperationException();
    }

    @Override
    protected Object out(final Object buffer, final MemorySegment ptr) {
      throw new UnsupportedOperationException();
    }

    @Override
    protected boolean containsPrefix(final Object buffer, final Object prefixBuffer) {
      throw new UnsupportedOperationException();
    }

    @Override
    protected Object prefixSuccessor(final Object buffer) {
      throw new UnsupportedOperationException();
    }
  }

  @Test
  void proxyCanBeImplementedOutsideThePackage() {
    assertThat(new CustomProxy()).isInstanceOf(BufferProxy.class);
  }
}
