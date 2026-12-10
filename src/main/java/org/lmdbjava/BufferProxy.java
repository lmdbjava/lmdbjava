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

  private final ThreadLocal<ArrayDeque<KeyVal<T>>> keyVals = withInitial(ArrayDeque::new);

  protected BufferProxy() {}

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
   */
  public abstract Comparator<T> getComparator(final DbiFlagSet dbiFlagSet);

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
   * Test if a supplied buffer contains the supplied prefix buffer.
   *
   * @param buffer The buffer to test.
   * @param prefixBuffer The prefix to find.
   * @return True if the key contains the prefix;
   */
  abstract boolean containsPrefix(T buffer, T prefixBuffer);

  /**
   * Make a buffer that is one bit greater than the supplied buffer by incrementing the least
   * significant byte that is not already 255. This is useful in situations where we want to move
   * past a key range before iterating backward.
   *
   * @param buffer The buffer to increment.
   * @return The incremented buffer or null if the buffer is already at max value.
   */
  abstract T incrementLeastSignificantByte(T buffer);
}
