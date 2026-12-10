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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import jnr.ffi.Pointer;
import jnr.ffi.provider.MemoryManager;
import org.junit.jupiter.api.Test;

/** Test {@link KeyVal}. */
public final class KeyValTest {

  private static final MemoryManager MEM_MGR = RUNTIME.getMemoryManager();
  private static final int SIZE = 400;

  @Test
  void multipleValueCopyOutlivesGarbageCollection() throws InterruptedException {
    final byte[] values = new byte[SIZE];
    Arrays.fill(values, (byte) 1);
    try (KeyVal<byte[]> kv = PROXY_BA.keyVal()) {
      kv.valInMulti(values, SIZE / Integer.BYTES);
      final List<Pointer> held = reuseFreedMemory();
      final long address = kv.pointerVal().getAddress(STRUCT_FIELD_OFFSET_DATA);
      assertThat(MEM_MGR.newPointer(address).getByte(0)).isEqualTo((byte) 1);
      ReferenceUtil.reachabilityFence0(held);
    }
  }

  private static List<Pointer> reuseFreedMemory() throws InterruptedException {
    for (int i = 0; i < 5; i++) {
      System.gc();
      Thread.sleep(20);
    }
    final List<Pointer> held = new ArrayList<>();
    for (int i = 0; i < 200; i++) {
      final Pointer p = MEM_MGR.allocateDirect(SIZE);
      for (int j = 0; j < SIZE; j++) {
        p.putByte(j, (byte) -1);
      }
      held.add(p);
    }
    return held;
  }
}
