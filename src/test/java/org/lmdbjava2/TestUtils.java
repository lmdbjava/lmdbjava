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
package org.lmdbjava2;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.nio.ByteOrder.BIG_ENDIAN;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Function;

/** Helpers for the <code>org.lmdbjava2</code> tests. */
public final class TestUtils {

  /** True when the loaded native library is LMDB 1.x. */
  public static final boolean LMDB_1 = Meta.version().major >= 1;

  /** Database names. */
  public static final String DB_1 = "test-db-1";

  /** Database names. */
  public static final String DB_2 = "test-db-2";

  /** Database names. */
  public static final String DB_3 = "test-db-3";

  /** Database names. */
  public static final String DB_4 = "test-db-4";

  /**
   * The arena tests create environments and keys with: automatic, so shared and freed by the GC.
   */
  public static final Arena ARENA = Arena.ofAuto();

  private static final ValueLayout.OfInt BE_INT = JAVA_INT_UNALIGNED.withOrder(BIG_ENDIAN);
  private static final ValueLayout.OfLong BE_LONG = JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN);

  private TestUtils() {}

  /**
   * The key LMDB stores a database name under in the unnamed database.
   *
   * @param name database name
   * @return the key
   */
  static MemorySegment nameKey(final String name) {
    final byte[] bytes = name.getBytes(StandardCharsets.UTF_8);
    final MemorySegment key = ARENA.allocate(bytes.length + (LMDB_1 ? 1 : 0));
    MemorySegment.copy(bytes, 0, key, JAVA_BYTE, 0, bytes.length);
    return key;
  }

  static byte[] ba(final int value) {
    final byte[] bytes = new byte[4];
    ByteBuffer.wrap(bytes).putInt(value);
    return bytes;
  }

  static int fromBa(final byte[] ba) {
    return ByteBuffer.wrap(ba).getInt();
  }

  /** A native big-endian int, as a direct <code>ByteBuffer</code> holds it by default. */
  static MemorySegment bb(final int value) {
    final MemorySegment seg = ARENA.allocate(Integer.BYTES);
    seg.set(BE_INT, 0, value);
    return seg;
  }

  /** A native big-endian long. */
  static MemorySegment bb(final long value) {
    final MemorySegment seg = ARENA.allocate(Long.BYTES);
    seg.set(BE_LONG, 0, value);
    return seg;
  }

  /** A native UTF-8 string; for null, 100 zero bytes, as the old helper's empty buffer had. */
  static MemorySegment bb(final String value) {
    if (value == null) {
      return ARENA.allocate(100);
    }
    return bytes(value.getBytes(StandardCharsets.UTF_8));
  }

  /** Native memory holding a copy of the bytes. */
  static MemorySegment bytes(final byte[] value) {
    final MemorySegment seg = ARENA.allocate(Math.max(1, value.length)).asSlice(0, value.length);
    MemorySegment.copy(value, 0, seg, JAVA_BYTE, 0, value.length);
    return seg;
  }

  static MemorySegment bbNative(final int value) {
    final MemorySegment seg = ARENA.allocate(Integer.BYTES);
    seg.set(JAVA_INT_UNALIGNED, 0, value);
    return seg;
  }

  static MemorySegment bbNative(final long value) {
    final MemorySegment seg = ARENA.allocate(Long.BYTES);
    seg.set(JAVA_LONG_UNALIGNED, 0, value);
    return seg;
  }

  /** The first four bytes as a big-endian int, as <code>ByteBuffer.getInt()</code> reads. */
  static int getInt(final MemorySegment seg) {
    return seg.get(BE_INT, 0);
  }

  /** The first eight bytes as a big-endian long. */
  static long getLong(final MemorySegment seg) {
    return seg.get(BE_LONG, 0);
  }

  static int getNativeInt(final MemorySegment seg) {
    return seg.get(JAVA_INT_UNALIGNED, 0);
  }

  static long getNativeLong(final MemorySegment seg) {
    return seg.get(JAVA_LONG_UNALIGNED, 0);
  }

  static long getNativeIntOrLong(final MemorySegment seg) {
    return seg.byteSize() == Integer.BYTES ? getNativeInt(seg) : getNativeLong(seg);
  }

  static String getString(final MemorySegment seg) {
    return new String(seg.toArray(JAVA_BYTE), StandardCharsets.UTF_8);
  }

  static byte[] getBytes(final MemorySegment seg) {
    return seg == null ? null : seg.toArray(JAVA_BYTE);
  }

  /**
   * Opens a database with the default comparator, as the old tests' deprecated <code>
   * Env.openDbi(name, flags...)</code> did.
   */
  static Dbi openDbi(final Env env, final String name, final DbiFlags... flags) {
    return env.dbiBuilder().name(name).defaultComparator().flags(DbiFlagSet.of(flags)).open();
  }

  /**
   * Signed bytes, then length, as <code>ByteBuffer.compareTo</code> orders: the old tests' signed
   * comparator.
   */
  static int compareSigned(final MemorySegment a, final MemorySegment b) {
    return java.util.Arrays.compare(a.toArray(JAVA_BYTE), b.toArray(JAVA_BYTE));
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

  /**
   * Calls a class's private no-argument constructor, for coverage.
   *
   * @param clazz the class
   */
  public static void invokePrivateConstructor(final Class<?> clazz) {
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
    try (Txn readTxn = env.txnRead()) {
      work.accept(readTxn);
    }
  }

  static <R> R getWithReadTxn(final Env env, final Function<Txn, R> work) {
    try (Txn readTxn = env.txnRead()) {
      return work.apply(readTxn);
    }
  }

  static void doWithWriteTxn(final Env env, final Consumer<Txn> work) {
    try (Txn txn = env.txnWrite()) {
      work.accept(txn);
    }
  }

  static <R> R getWithWriteTxn(final Env env, final Function<Txn, R> work) {
    try (Txn txn = env.txnWrite()) {
      return work.apply(txn);
    }
  }

  /** The value of a key, as a segment, or null: Dbi.get, which lmdbjava2 does not offer. */
  static MemorySegment get(final Dbi dbi, final Txn txn, final MemorySegment key) {
    final Entry found = dbi.find(txn, key);
    return found == null ? null : found.val();
  }

  /** Stores a key and value in their own transaction, which lmdbjava2 does not offer. */
  static void put(final Dbi dbi, final MemorySegment key, final MemorySegment val) {
    try (Txn txn = dbi.env().txnWrite()) {
      dbi.put(txn, key, val);
      txn.commit();
    }
  }

  /** Deletes a key in its own transaction, which lmdbjava2 does not offer. */
  static boolean delete(final Dbi dbi, final MemorySegment key) {
    try (Txn txn = dbi.env().txnWrite()) {
      final boolean deleted = dbi.delete(txn, key);
      txn.commit();
      return deleted;
    }
  }
}
