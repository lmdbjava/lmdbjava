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

import static java.util.Objects.requireNonNull;
import static org.lmdbjava.BufferProxy.MDB_VAL_STRUCT_SIZE;
import static org.lmdbjava.Library.RUNTIME;

import jnr.ffi.Pointer;
import jnr.ffi.provider.MemoryManager;

/**
 * Represents off-heap memory holding a key only. Equivalent to {@link KeyVal} without the val part.
 *
 * @param <T> buffer type
 */
final class Key<T> implements AutoCloseable {

  private static final MemoryManager MEM_MGR = RUNTIME.getMemoryManager();
  private boolean closed;
  private final T k;
  private Pointer keyCopy;
  private final BufferProxy<T> proxy;
  private final Pointer ptrKey;
  private final long ptrKeyAddress;
  // Allocated by the first long key written, as most keys are buffers and never need it; held so
  // jnr-ffi keeps the scratch alive, while the long key path works from its address
  private Pointer ptrKeyLong;
  private long ptrKeyLongAddress;

  Key(final BufferProxy<T> proxy) {
    requireNonNull(proxy);
    this.proxy = proxy;
    this.k = proxy.allocate();
    ptrKey = MEM_MGR.allocateTemporary(MDB_VAL_STRUCT_SIZE, false);
    ptrKeyAddress = ptrKey.address();
  }

  @Override
  public void close() {
    if (closed) {
      return;
    }
    closed = true;
    keyCopy = null;
    ptrKeyLong = null;
    proxy.deallocate(k);
  }

  void keyIn(final T key) {
    keyCopy = proxy.in(key, ptrKey);
  }

  /**
   * Set the key to a primitive long. The scratch memory it points at belongs to this {@link Key},
   * so stays valid until this is closed.
   *
   * @param key the key to pass to LMDB
   */
  void keyIn(final long key) {
    if (ptrKeyLong == null) {
      ptrKeyLong = LongKeys.allocateScratch();
      ptrKeyLongAddress = ptrKeyLong.address();
    }
    keyCopy = null;
    LongKeys.INSTANCE.keyIn(key, ptrKeyLongAddress, ptrKeyAddress);
  }

  Pointer pointer() {
    return ptrKey;
  }

  /**
   * A buffer viewing the key's current memory, for code that must hand the key to a Java {@link
   * java.util.Comparator}. The view stays valid until this is closed.
   *
   * @return the key as a buffer
   */
  T buffer() {
    return proxy.out(k, ptrKey);
  }
}
