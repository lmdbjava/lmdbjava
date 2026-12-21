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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.nio.ByteOrder.BIG_ENDIAN;
import static java.nio.charset.StandardCharsets.UTF_8;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.nio.ByteBuffer;
import java.util.Comparator;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Function;

/// Static constants and methods that are convenient when writing LMDB-related tests.
final class TestUtils {

  static final ValueLayout.OfInt INT_BE = JAVA_INT_UNALIGNED.withOrder(BIG_ENDIAN);
  static final ValueLayout.OfLong LONG_BE = JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN);
  public static final String DB_1 = "test-db-1";
  public static final String DB_2 = "test-db-2";
  public static final String DB_3 = "test-db-3";
  public static final String DB_4 = "test-db-2";

  static final boolean LMDB_1 = Meta.version().major() >= 1;

  private TestUtils() {}

  /// The key LMDB stores a database name under in the unnamed database.
  static MemorySegment nameKey(final String name) {
    final byte[] bytes = name.getBytes(UTF_8);
    final MemorySegment key = Arena.ofAuto().allocate(bytes.length + (LMDB_1 ? 1 : 0));
    MemorySegment.copy(bytes, 0, key, JAVA_BYTE, 0, bytes.length);
    return key;
  }

  static byte[] ba(final int value) {
    byte[] bytes = new byte[4];
    ByteBuffer.wrap(bytes).putInt(value);
    return bytes;
  }

  static int fromBa(final byte[] ba) {
    return ByteBuffer.wrap(ba).getInt();
  }

  static MemorySegment bb(final int value) {
    final MemorySegment segment = Arena.ofAuto().allocate(Integer.BYTES);
    segment.set(INT_BE, 0, value);
    return segment;
  }

  static MemorySegment bb(final long value) {
    final MemorySegment segment = Arena.ofAuto().allocate(Long.BYTES);
    segment.set(LONG_BE, 0, value);
    return segment;
  }

  static MemorySegment bb(final String value) {
    return bb(value.getBytes(UTF_8));
  }

  static MemorySegment bb(final byte[] value) {
    final MemorySegment segment = Arena.ofAuto().allocate(Math.max(1, value.length));
    MemorySegment.copy(value, 0, segment, JAVA_BYTE, 0, value.length);
    return segment.asSlice(0, value.length);
  }

  static MemorySegment bbNative(final int value) {
    final MemorySegment segment = Arena.ofAuto().allocate(Integer.BYTES);
    segment.set(JAVA_INT_UNALIGNED, 0, value);
    return segment;
  }

  static MemorySegment bbNative(final long value) {
    final MemorySegment segment = Arena.ofAuto().allocate(Long.BYTES);
    segment.set(JAVA_LONG_UNALIGNED, 0, value);
    return segment;
  }

  static int compareSigned(final MemorySegment a, final MemorySegment b) {
    final long index = a.mismatch(b);
    if (index == -1) {
      return 0;
    }
    if (index == a.byteSize() || index == b.byteSize()) {
      return Long.compare(a.byteSize(), b.byteSize());
    }
    return Byte.compare(a.get(JAVA_BYTE, index), b.get(JAVA_BYTE, index));
  }

  static int getInt(final MemorySegment segment) {
    return segment.get(INT_BE, 0);
  }

  static long getLong(final MemorySegment segment) {
    return segment.get(LONG_BE, 0);
  }

  static int getNativeInt(final MemorySegment segment) {
    return segment.get(JAVA_INT_UNALIGNED, 0);
  }

  static long getNativeLong(final MemorySegment segment) {
    return segment.get(JAVA_LONG_UNALIGNED, 0);
  }

  static long getNativeIntOrLong(final MemorySegment segment) {
    return segment.byteSize() == Integer.BYTES ? getNativeInt(segment) : getNativeLong(segment);
  }

  static String getString(final MemorySegment segment) {
    return new String(getBytes(segment), UTF_8);
  }

  static byte[] getBytes(final MemorySegment segment) {
    return segment == null ? null : segment.toArray(JAVA_BYTE);
  }

  static int parseInt(final String str) {
    Objects.requireNonNull(str);
    final String trimmed = str.trim();
    try {
      return Integer.parseInt(trimmed);
    } catch (NumberFormatException e) {
      throw new RuntimeException("Unable to parse '" + trimmed + "' as an int.");
    }
  }

  static long parseLong(final String str) {
    Objects.requireNonNull(str);
    final String trimmed = str.trim();
    try {
      return Long.parseLong(trimmed);
    } catch (NumberFormatException e) {
      throw new RuntimeException("Unable to parse '" + trimmed + "' as a long.");
    }
  }

  static void invokePrivateConstructor(final Class<?> clazz) {
    try {
      final Constructor<?> c = clazz.getDeclaredConstructor();
      c.setAccessible(true);
      c.newInstance();
    } catch (final NoSuchMethodException
        | InstantiationException
        | IllegalAccessException
        | IllegalArgumentException
        | InvocationTargetException e) {
      throw new LmdbException("Private construction failed", e);
    }
  }

  static void doWithReadTxn(final Env env, final Consumer<Txn> work) {
    Objects.requireNonNull(env);
    Objects.requireNonNull(work);
    try (Txn readTxn = env.txnRead()) {
      work.accept(readTxn);
    }
  }

  static <R> R getWithReadTxn(final Env env, final Function<Txn, R> work) {
    Objects.requireNonNull(env);
    Objects.requireNonNull(work);
    try (Txn readTxn = env.txnRead()) {
      return work.apply(readTxn);
    }
  }

  static void doWithWriteTxn(final Env env, final Consumer<Txn> work) {
    Objects.requireNonNull(env);
    Objects.requireNonNull(work);
    try (Txn readTxn = env.txnWrite()) {
      work.accept(readTxn);
    }
  }

  static <R> R getWithWriteTxn(final Env env, final Function<Txn, R> work) {
    Objects.requireNonNull(env);
    Objects.requireNonNull(work);
    try (Txn readTxn = env.txnWrite()) {
      return work.apply(readTxn);
    }
  }

  static <T> ComparatorResult compare(final Comparator<T> comparator, final T o1, final T o2) {
    Objects.requireNonNull(comparator);
    final int result = comparator.compare(o1, o2);
    return ComparatorResult.get(result);
  }

  /// Reverse the provided comparator
  static KeyComparator reverse(final KeyComparator keyComparator) {
    return new KeyComparator() {
      @Override
      public int compare(MemorySegment o1, MemorySegment o2) {
        final int result = keyComparator.compare(o1, o2);
        return result * -1;
      }

      @Override
      public int compareRaw(MemorySegment o1, long offset, long size, MemorySegment o2) {
        final int result = keyComparator.compareRaw(o1, offset, size, o2);
        return result * -1;
      }
    };
  }
}
