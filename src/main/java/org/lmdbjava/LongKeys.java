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

import static org.lmdbjava.BufferProxy.STRUCT_FIELD_OFFSET_DATA;
import static org.lmdbjava.BufferProxy.STRUCT_FIELD_OFFSET_SIZE;
import static org.lmdbjava.Library.RUNTIME;

import java.nio.ByteOrder;
import jnr.ffi.Pointer;

/**
 * Moves primitive <code>long</code> keys in and out of the <code>MDB_val</code> memory LMDB
 * compares, without involving a {@link BufferProxy}. This keeps the long key overloads usable with
 * every buffer type, including user-supplied proxies.
 *
 * <p>Both the scratch and the <code>MDB_val</code> keep the same address for as long as their
 * holder lives, so callers pass the addresses they cached at construction rather than asking
 * jnr-ffi for them on every operation.
 */
abstract class LongKeys {

  /**
   * LMDB reads a {@link DbiFlags#MDB_INTEGERKEY} key as an integer in the platform's native byte
   * order, whatever order jnr-ffi happens to use for this runtime.
   */
  private static final boolean SWAP = RUNTIME.byteOrder() != ByteOrder.nativeOrder();

  /** The fastest strategy available on this platform. Never null. */
  static final LongKeys INSTANCE = create();

  private static LongKeys create() {
    try {
      return new UnsafeLongKeys();
    } catch (final RuntimeException | LinkageError e) {
      // Unsafe is disabled, unavailable or denied, exactly as ByteBufferProxy handles it
      return new JnrLongKeys();
    }
  }

  /**
   * Allocate the scratch memory an <code>MDB_val</code> can point its data at.
   *
   * <p>{@link DbiFlags#MDB_INTEGERKEY} normally compares with <code>mdb_cmp_cint</code>, which
   * tolerates any alignment, but LMDB's branch page fast path can instead dereference the key as a
   * <code>size_t</code>. The scratch must therefore be 8 byte aligned to stay defined on CPUs that
   * fault on unaligned access; a natively allocated region always is.
   *
   * <p>The returned pointer must be held for as long as its address is used, as jnr-ffi frees the
   * memory once the pointer is unreachable.
   *
   * @return scratch memory able to hold one long
   */
  static Pointer allocateScratch() {
    return RUNTIME.getMemoryManager().allocateDirect(Long.BYTES);
  }

  /** Native byte order bits for {@code key}, whatever order this runtime writes in. */
  private static long bits(final long key) {
    return SWAP ? Long.reverseBytes(key) : key;
  }

  /**
   * Write {@code key} into the scratch and point the <code>MDB_val</code> at it.
   *
   * @param key the key to pass to LMDB
   * @param scratchAddress address of memory from {@link #allocateScratch()}
   * @param mdbValAddress address of the <code>MDB_val</code> to populate
   */
  abstract void keyIn(long key, long scratchAddress, long mdbValAddress);

  /**
   * Read back the long an <code>MDB_val</code> refers to, wherever LMDB has left it pointing.
   *
   * @param mdbValAddress address of the <code>MDB_val</code> holding the key
   * @return the key as a long
   * @throws IllegalStateException if the key is not 8 bytes long
   */
  abstract long keyOut(long mdbValAddress);

  private static IllegalStateException notALong(final long size) {
    return new IllegalStateException(
        "Key is "
            + size
            + " bytes so it is not a long; "
            + DbiFlags.MDB_INTEGERKEY
            + " databases may hold "
            + Integer.BYTES
            + " byte keys instead");
  }

  /** Writes the key and the <code>MDB_val</code> fields with direct memory stores. */
  private static final class UnsafeLongKeys extends LongKeys {

    // Resolved at class initialisation, so constructing this fails (and create() falls back)
    // when Unsafe is disabled, unavailable or denied, rather than at the first key written
    private static final sun.misc.Unsafe UNSAFE = UnsafeAccess.UNSAFE;

    @Override
    void keyIn(final long key, final long scratchAddress, final long mdbValAddress) {
      UNSAFE.putLong(scratchAddress, bits(key));
      UNSAFE.putLong(mdbValAddress + STRUCT_FIELD_OFFSET_SIZE, Long.BYTES);
      UNSAFE.putLong(mdbValAddress + STRUCT_FIELD_OFFSET_DATA, scratchAddress);
    }

    @Override
    long keyOut(final long mdbValAddress) {
      final long size = UNSAFE.getLong(mdbValAddress + STRUCT_FIELD_OFFSET_SIZE);
      if (size != Long.BYTES) {
        throw notALong(size);
      }
      return bits(UNSAFE.getLong(UNSAFE.getLong(mdbValAddress + STRUCT_FIELD_OFFSET_DATA)));
    }
  }

  /** The portable fallback, using jnr-ffi pointers. */
  private static final class JnrLongKeys extends LongKeys {

    @Override
    void keyIn(final long key, final long scratchAddress, final long mdbValAddress) {
      Pointer.wrap(RUNTIME, scratchAddress, Long.BYTES).putLong(0, bits(key));
      final Pointer mdbVal = Pointer.wrap(RUNTIME, mdbValAddress, BufferProxy.MDB_VAL_STRUCT_SIZE);
      mdbVal.putAddress(STRUCT_FIELD_OFFSET_SIZE, Long.BYTES);
      mdbVal.putAddress(STRUCT_FIELD_OFFSET_DATA, scratchAddress);
    }

    @Override
    long keyOut(final long mdbValAddress) {
      final Pointer mdbVal = Pointer.wrap(RUNTIME, mdbValAddress, BufferProxy.MDB_VAL_STRUCT_SIZE);
      final long size = mdbVal.getAddress(STRUCT_FIELD_OFFSET_SIZE);
      if (size != Long.BYTES) {
        throw notALong(size);
      }
      final long address = mdbVal.getAddress(STRUCT_FIELD_OFFSET_DATA);
      return bits(Pointer.wrap(RUNTIME, address, Long.BYTES).getLong(0));
    }
  }
}
