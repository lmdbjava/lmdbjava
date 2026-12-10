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
import static org.lmdbjava.BufferProxy.STRUCT_FIELD_OFFSET_DATA;
import static org.lmdbjava.ByteArrayProxy.PROXY_BA;
import static org.lmdbjava.Library.RUNTIME;
import static org.lmdbjava.TestUtils.reuseFreedNativeMemory;

import java.util.Arrays;
import java.util.List;
import jnr.ffi.Pointer;
import jnr.ffi.provider.MemoryManager;
import org.junit.jupiter.api.Test;

/** Test {@link Key}. */
public final class KeyTest {

  private static final MemoryManager MEM_MGR = RUNTIME.getMemoryManager();
  private static final int SIZE = 400;

  @Test
  void keyCopyOutlivesGarbageCollection() throws InterruptedException {
    final byte[] key = new byte[SIZE];
    Arrays.fill(key, (byte) 1);
    try (Key<byte[]> k = PROXY_BA.key()) {
      k.keyIn(key);
      final List<Pointer> held = reuseFreedNativeMemory(SIZE);
      final long address = k.pointer().getAddress(STRUCT_FIELD_OFFSET_DATA);
      assertThat(MEM_MGR.newPointer(address).getByte(0)).isEqualTo((byte) 1);
      ReferenceUtil.reachabilityFence0(held);
    }
  }
}
