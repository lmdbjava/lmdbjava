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

  // Each thread's two buffers for the keys LMDB passes to a callback comparator: one pair per
  // thread per proxy, not per comparison or per Dbi, deallocated once the thread has ended
  private final ThreadLocal<CallbackKeys<T>> callbackKeys = withInitial(this::newCallbackKeys);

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
   * <p>For a Java comparator that LMDB calls back to, each thread keeps two buffers per proxy and
   * calls {@link #out} on them for every comparison, with no {@link #allocate()} or {@code
   * deallocate} between. They are deallocated once the thread has ended, on whichever thread next
   * starts using a proxy, so this method may be called on a thread other than the one that
   * allocated the buffer, and after the environment has closed.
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
   * Compares two <code>MDB_val</code> keys for a comparator that LMDB calls back to, pointing this
   * thread's two reused buffers at the keys rather than allocating buffers for each comparison.
   *
   * <p>LMDB calls the comparator synchronously on the thread performing the operation, so a pair of
   * buffers per thread is never shared. A comparator that performs LMDB operations may cause a
   * comparison nested in its own on the same thread, which uses newly allocated buffers so that the
   * outer comparison's buffers keep pointing at its keys. The comparator must not retain or release
   * the buffers (see {@link DbiBuilder.Stage2#withCallbackComparator}).
   *
   * @param comparator the Java comparator (not null)
   * @param keyA pointer to the first <code>MDB_val</code>
   * @param keyB pointer to the second <code>MDB_val</code>
   * @return as specified by {@link Comparator#compare(Object, Object)}
   */
  final int compareCallback(
      final Comparator<T> comparator, final Pointer keyA, final Pointer keyB) {
    final CallbackKeys<T> keys = callbackKeys.get();
    if (keys.inUse) {
      return compareWithNewBuffers(comparator, keyA, keyB);
    }
    keys.inUse = true;
    try {
      return comparator.compare(callbackOut(keys.a, keyA), callbackOut(keys.b, keyB));
    } finally {
      keys.inUse = false;
    }
  }

  private int compareWithNewBuffers(
      final Comparator<T> comparator, final Pointer keyA, final Pointer keyB) {
    final T a = allocate();
    try {
      final T b = allocate();
      try {
        return comparator.compare(out(a, keyA), out(b, keyB));
      } finally {
        deallocate(b);
      }
    } finally {
      deallocate(a);
    }
  }

  /**
   * Points a reused callback comparator buffer at a key. Proxies whose {@link #out} leaves state
   * that {@link #deallocate} would reset override this to reset it.
   *
   * @param buffer a buffer from {@link #allocate()} that was passed to a callback comparator before
   * @param ptr the pointer to the <code>MDB_val</code>
   * @return the buffer for <code>MDB_val</code>
   */
  T callbackOut(final T buffer, final Pointer ptr) {
    return out(buffer, ptr);
  }

  private CallbackKeys<T> newCallbackKeys() {
    final T a = allocate();
    final T b = allocate();
    final CallbackKeys<T> keys = new CallbackKeys<>(a, b);
    // A proxy's buffers may need an explicit release, so free them once the thread has ended
    ThreadCleanup.register(
        keys,
        () -> {
          deallocate(a);
          deallocate(b);
        });
    return keys;
  }

  /**
   * The buffers a thread passes to callback comparators. Only the thread's own map refers to it, so
   * it becomes unreachable when the thread ends, while the release action holds the buffers.
   */
  private static final class CallbackKeys<T> {

    final T a;
    final T b;

    /** Whether a comparison on this thread is using the buffers. */
    boolean inUse;

    CallbackKeys(final T a, final T b) {
      this.a = a;
      this.b = b;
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
