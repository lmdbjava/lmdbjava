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
import static java.util.Objects.requireNonNull;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.Comparator;

/**
 * Java comparators that order keys as LMDB's own comparators do, used by {@link
 * DbiBuilder.Stage2#withDefaultComparator()} for {@link CursorIterable} range checks.
 */
public final class KeyComparators {

  /** Per-thread scratch memory for {@link #prefixSuccessor(MemorySegment)}, grown as needed. */
  private static final ThreadLocal<MemorySegment> SUCCESSOR =
      ThreadLocal.withInitial(() -> Arena.ofAuto().allocate(64));

  private KeyComparators() {}

  /**
   * Returns the comparator matching LMDB's order for a database without flags: unsigned bytes, with
   * a shorter key before a longer one it starts.
   *
   * @return the comparator (never null)
   */
  public static Comparator<MemorySegment> getComparator() {
    return LEXICOGRAPHIC;
  }

  // One instance of each, so CursorIterable can recognise them and compare keys in place
  static final Comparator<MemorySegment> LEXICOGRAPHIC = KeyComparators::compareLexicographically;
  static final Comparator<MemorySegment> INTEGER_KEYS = KeyComparators::compareAsIntegerKeys;

  /**
   * Returns the comparator matching LMDB's key order for a database's flags.
   *
   * @param dbiFlagSet the database's flags (not null)
   * @return numeric order for {@link DbiFlags#MDB_INTEGERKEY}, else unsigned byte order (never
   *     null)
   * @throws IllegalArgumentException for {@link DbiFlags#MDB_REVERSEKEY}, which has no Java
   *     comparator: LMDB compares those keys
   */
  public static Comparator<MemorySegment> getComparator(final DbiFlagSet dbiFlagSet) {
    requireNonNull(dbiFlagSet);
    if (dbiFlagSet.isSet(DbiFlags.MDB_REVERSEKEY)) {
      throw new IllegalArgumentException("No Java comparator for " + DbiFlags.MDB_REVERSEKEY);
    }
    if (dbiFlagSet.isSet(DbiFlags.MDB_INTEGERKEY)) {
      return INTEGER_KEYS;
    }
    return LEXICOGRAPHIC;
  }

  /**
   * Compares two keys as unsigned bytes, with a shorter key before a longer one it starts, as LMDB
   * does by default.
   *
   * @param o1 left key (not null)
   * @param o2 right key (not null)
   * @return as specified by {@link Comparable}
   */
  public static int compareLexicographically(final MemorySegment o1, final MemorySegment o2) {
    final long len1 = o1.byteSize();
    final long len2 = o2.byteSize();
    final long i = MemorySegment.mismatch(o1, 0, len1, o2, 0, len2);
    if (i < 0) {
      return 0;
    }
    if (i == len1 || i == len2) {
      return Long.compare(len1, len2);
    }
    return Integer.compare(
        Byte.toUnsignedInt(o1.get(JAVA_BYTE, i)), Byte.toUnsignedInt(o2.get(JAVA_BYTE, i)));
  }

  /**
   * Compares two 4 or 8 byte keys as unsigned integers in native byte order, as LMDB does for
   * {@link DbiFlags#MDB_INTEGERKEY}. Keys of other sizes are compared as bytes.
   *
   * @param o1 left key (not null)
   * @param o2 right key (not null)
   * @return as specified by {@link Comparable}
   * @throws IllegalArgumentException if the keys differ in length, which LMDB does not allow
   */
  public static int compareAsIntegerKeys(final MemorySegment o1, final MemorySegment o2) {
    final long len1 = o1.byteSize();
    final long len2 = o2.byteSize();
    if (len1 != len2) {
      throw new IllegalArgumentException(
          "Length mismatch, len1: "
              + len1
              + ", len2: "
              + len2
              + ". Lengths must be identical and either 4 or 8 bytes.");
    }
    if (len1 == Long.BYTES) {
      return Long.compareUnsigned(o1.get(JAVA_LONG_UNALIGNED, 0), o2.get(JAVA_LONG_UNALIGNED, 0));
    }
    if (len1 == Integer.BYTES) {
      return Integer.compareUnsigned(o1.get(JAVA_INT_UNALIGNED, 0), o2.get(JAVA_INT_UNALIGNED, 0));
    }
    return compareLexicographically(o1, o2);
  }

  /**
   * Whether a key starts with a prefix. An empty prefix matches any key.
   *
   * @param key the key
   * @param prefix the prefix
   * @return true if the key starts with every byte of the prefix
   */
  static boolean containsPrefix(final MemorySegment key, final MemorySegment prefix) {
    final long length = prefix.byteSize();
    return key.byteSize() >= length
        && MemorySegment.mismatch(key, 0, length, prefix, 0, length) < 0;
  }

  /**
   * Returns the shortest key greater than every key with the prefix: the prefix without its
   * trailing 0xFF bytes, with its new last byte incremented. It is per-thread scratch memory, valid
   * until the next call on this thread, so it is used straight away.
   *
   * @param prefix the prefix
   * @return the successor, or null if the prefix is empty or all 0xFF bytes
   */
  static MemorySegment prefixSuccessor(final MemorySegment prefix) {
    for (long i = prefix.byteSize() - 1; i >= 0; i--) {
      final byte b = prefix.get(JAVA_BYTE, i);
      if (b != (byte) 0xFF) {
        final long length = i + 1;
        MemorySegment scratch = SUCCESSOR.get();
        if (scratch.byteSize() < length) {
          scratch = Arena.ofAuto().allocate(Math.max(length, scratch.byteSize() * 2));
          SUCCESSOR.set(scratch);
        }
        MemorySegment.copy(prefix, 0, scratch, 0, i);
        scratch.set(JAVA_BYTE, i, (byte) (b + 1));
        return scratch.asSlice(0, length);
      }
    }
    return null;
  }
}
