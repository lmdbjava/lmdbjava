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

import static java.lang.Long.BYTES;
import static java.lang.ThreadLocal.withInitial;
import static org.lmdbjava.Env.SHOULD_CHECK;

import java.util.ArrayDeque;
import java.util.Comparator;
import jnr.ffi.Pointer;

/**
 * The strategy for mapping memory address to a given buffer type.
 *
 * <p>The proxy is passed to the {@link Env#create(org.lmdbjava.BufferProxy)} method and is
 * subsequently used by every {@link Txn}, {@link Dbi} and {@link Cursor} associated with the {@link
 * Env}.
 *
 * @param <T> buffer type
 */
public abstract class BufferProxy<T> {

  /** Size of a <code>MDB_val</code> pointer in bytes. */
  protected static final int MDB_VAL_STRUCT_SIZE = BYTES * 2;

  /** Offset from a pointer of the <code>MDB_val.mv_data</code> field. */
  protected static final int STRUCT_FIELD_OFFSET_DATA = BYTES;

  /** Offset from a pointer of the <code>MDB_val.mv_size</code> field. */
  protected static final int STRUCT_FIELD_OFFSET_SIZE = 0;

  /** Explicitly-defined default constructor to avoid warnings. */
  private static final int KEY_VAL_POOL_SIZE = 16;

  /** Each pooled {@link KeyVal} frees a key and a value buffer when closed. */
  static final int BUFFER_POOL_SIZE = 2 * KEY_VAL_POOL_SIZE;

  private final ThreadLocal<ArrayDeque<KeyVal<T>>> keyVals = withInitial(ArrayDeque::new);

  protected BufferProxy() {}

  static int bufferSize(final long size) {
    if (SHOULD_CHECK && size > Integer.MAX_VALUE) {
      throw new LmdbException(size + " bytes exceeds the largest possible Java buffer");
    }
    return (int) size;
  }

  /**
   * Allocate a new buffer suitable for passing to {@link #out(java.lang.Object, jnr.ffi.Pointer)}.
   *
   * @return a buffer for passing to the <code>out</code> method
   */
  protected abstract T allocate();

  /**
   * Deallocate a buffer that was previously provided by {@link #allocate()}.
   *
   * @param buff the buffer to deallocate (required)
   */
  protected abstract void deallocate(T buff);

  /**
   * Obtain a copy of the bytes contained within the passed buffer.
   *
   * @param buffer a non-null buffer created by this proxy instance
   * @return a copy of the bytes this buffer is currently representing
   */
  protected abstract byte[] getBytes(T buffer);

  /**
   * Get a suitable default {@link Comparator} given the provided flags.
   *
   * <p>The provided comparator must strictly match the lexicographical order of keys in the native
   * LMDB database.
   *
   * @param dbiFlagSet The {@link DbiFlags} set for the database.
   * @return a comparator that can be used (never null)
   * @throws IllegalArgumentException if {@link DbiFlags#MDB_REVERSEKEY} is set, as there is no Java
   *     comparator for its order
   */
  public abstract Comparator<T> getComparator(final DbiFlagSet dbiFlagSet);

  static void requireForwardKeyOrder(final DbiFlagSet dbiFlagSet) {
    if (dbiFlagSet.isSet(DbiFlags.MDB_REVERSEKEY)) {
      throw new IllegalArgumentException("No Java comparator for " + DbiFlags.MDB_REVERSEKEY);
    }
  }

  /**
   * Get a suitable default {@link Comparator}
   *
   * <p>The provided comparator must strictly match the lexicographical order of keys in the native
   * LMDB database.
   *
   * @return a comparator that can be used (never null)
   */
  public Comparator<T> getComparator() {
    return getComparator(DbiFlagSet.empty());
  }

  /**
   * Called when the <code>MDB_val</code> should be set to reflect the passed buffer. This buffer
   * will have been created by end users, not {@link #allocate()}.
   *
   * @param buffer the buffer to write to <code>MDB_val</code>
   * @param ptr the pointer to the <code>MDB_val</code>
   * @return a transient pointer that must be kept alive, or null if none
   */
  protected abstract Pointer in(T buffer, Pointer ptr);

  /**
   * As {@link #in(Object, Pointer)}, but may reuse {@code previous}, the transient pointer that the
   * last call for the same <code>MDB_val</code> returned, instead of allocating native memory. The
   * caller must hold the returned pointer until LMDB has finished with it, and must only pass a
   * previous pointer whose memory LMDB no longer uses. This default ignores {@code previous}.
   *
   * @param buffer the buffer to write to <code>MDB_val</code>
   * @param ptr the pointer to the <code>MDB_val</code>
   * @param previous the pointer the last call for this <code>MDB_val</code> returned, or null
   * @return a transient pointer that must be kept alive, or null if none
   */
  Pointer in(final T buffer, final Pointer ptr, final Pointer previous) {
    return in(buffer, ptr);
  }

  /**
   * Which transient pointer from {@link #in(Object, Pointer, Pointer)} a pooled {@link KeyVal}
   * keeps for its next owner when closed. LMDB no longer uses it then. This default keeps none.
   *
   * @param copy a transient pointer, or null
   * @return the pointer to keep, or null
   */
  Pointer retainOnClose(final Pointer copy) {
    return null;
  }

  /**
   * Called when the <code>MDB_val</code> should be set to reflect the passed buffer.
   *
   * @param buffer the buffer to write to <code>MDB_val</code>
   * @param size the buffer size to write to <code>MDB_val</code>
   * @param ptr the pointer to the <code>MDB_val</code>
   * @return a transient pointer that must be kept alive, or null if none
   */
  protected abstract Pointer in(T buffer, int size, Pointer ptr);

  /**
   * Called when the <code>MDB_val</code> may have changed and the passed buffer should be modified
   * to reflect the new <code>MDB_val</code>.
   *
   * @param buffer the buffer to write to <code>MDB_val</code>
   * @param ptr the pointer to the <code>MDB_val</code>
   * @return the buffer for <code>MDB_val</code>
   */
  protected abstract T out(T buffer, Pointer ptr);

  /**
   * Create a new {@link KeyVal} to hold pointers for this buffer proxy.
   *
   * @return a non-null key value holder
   */
  final KeyVal<T> keyVal() {
    final KeyVal<T> pooled = keyVals.get().poll();
    if (pooled == null) {
      return new KeyVal<>(this);
    }
    pooled.reopen();
    return pooled;
  }

  final void release(final KeyVal<T> keyVal) {
    final ArrayDeque<KeyVal<T>> pool = keyVals.get();
    if (pool.size() < KEY_VAL_POOL_SIZE) {
      pool.offer(keyVal);
    }
  }

  /**
   * Create a new {@link Key} to hold pointers for this buffer proxy.
   *
   * @return a non-null key holder
   */
  final Key<T> key() {
    return new Key<>(this);
  }

  /**
   * Test whether a buffer starts with the bytes of a prefix buffer. Used by prefix iteration (see
   * {@link KeyRange#prefix(Object)}) for every entry visited, so implementations should be fast and
   * should not allocate.
   *
   * <p>For both arguments, the bytes considered are those this proxy passes to LMDB in {@link
   * #in(Object, Pointer)}, e.g. from position to limit for a {@link java.nio.ByteBuffer}. Bytes are
   * compared for equality only, so signedness does not matter. The result must not depend on either
   * buffer's byte order, which may differ between them: compare bytes, or read multi-byte words in
   * one fixed order. Neither buffer may be modified.
   *
   * @param buffer the buffer to test (not null)
   * @param prefixBuffer the prefix to look for (not null)
   * @return true if the leading bytes of {@code buffer} equal all the bytes of {@code
   *     prefixBuffer}; an empty prefix matches any buffer
   */
  protected abstract boolean containsPrefix(T buffer, T prefixBuffer);

  /**
   * Create the prefix successor of a buffer: the shortest key that is greater than every key
   * starting with the buffer's bytes, using LMDB's default unsigned lexicographic byte order.
   * Backward prefix iteration (see {@link KeyRange#prefixBackward(Object)}) seeks to it and then
   * steps backward.
   *
   * <p>Drop any trailing {@code 0xFF} bytes, then increment the new last byte. For example {@code
   * {0x01,0x02}} gives {@code {0x01,0x03}} and {@code {0x01,0xFF}} gives {@code {0x02}}. Return
   * null if the buffer is empty or every byte is {@code 0xFF}, as no successor exists. The bytes
   * considered are those this proxy passes to LMDB in {@link #in(Object, Pointer)}, and the input
   * buffer must not be modified.
   *
   * <p>The result must be usable as a key with {@link #in(Object, Pointer)}. To avoid allocating on
   * every backward prefix scan, implementations may return a per-thread scratch buffer. Callers
   * must therefore use the result immediately, on the same thread, and must not release or retain
   * it: it is only valid until the next call on that thread.
   *
   * @param buffer the prefix buffer (may be null, which gives null)
   * @return the prefix successor, or null if none exists
   */
  protected abstract T prefixSuccessor(T buffer);

  /**
   * Whether a buffer has no bytes to pass to LMDB. The built-in proxies override this with a cheap
   * check. This default asks {@link #in(Object, Pointer)} what size it would pass, so it always
   * agrees with what LMDB receives, at the cost of a small native allocation.
   *
   * @param buffer the buffer to test (not null)
   * @return true if the buffer is empty
   */
  boolean isEmpty(final T buffer) {
    final Pointer val =
        Library.RUNTIME.getMemoryManager().allocateTemporary(MDB_VAL_STRUCT_SIZE, false);
    in(buffer, val);
    return val.getAddress(STRUCT_FIELD_OFFSET_SIZE) == 0;
  }
}
