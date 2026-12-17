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
import static java.lang.foreign.ValueLayout.JAVA_DOUBLE_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_FLOAT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_SHORT_UNALIGNED;
import static java.nio.ByteOrder.BIG_ENDIAN;
import static java.nio.charset.StandardCharsets.UTF_8;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.SegmentAllocator;
import java.lang.foreign.ValueLayout;

/**
 * Layouts and string encodings that match what LmdbJava and most other LMDB code store.
 *
 * <p>LMDB stores bytes; how numbers and strings become bytes is up to the caller, and data written
 * by other code reads back correctly only if it is decoded the way it was encoded. Two defaults of
 * the Foreign Function and Memory API differ from what such code usually did:
 *
 * <ul>
 *   <li>{@link ValueLayout#JAVA_LONG} and its kin are in the CPU's byte order (little-endian on x86
 *       and ARM) and require aligned addresses, which LMDB's keys and values do not have. A direct
 *       {@link java.nio.ByteBuffer} is big-endian. The layouts here are big-endian and unaligned,
 *       and big-endian unsigned numbers also sort correctly under LMDB's default comparator.
 *   <li>{@link SegmentAllocator#allocateFrom(String)}, {@link MemorySegment#setString} and {@link
 *       MemorySegment#getString} are for C strings: they add, or look for, a terminating zero byte.
 *       A key written with them is one byte longer than the same string written by {@link
 *       String#getBytes}, so it does not find it. The methods here write and read exactly the
 *       string's UTF-8 bytes.
 * </ul>
 *
 * <p>Use the layouts with {@link MemorySegment#get} and {@link MemorySegment#set}, including on the
 * segments {@link MemorySegmentDbi#get} and {@link Cursor#key()} return. For a native-order key in
 * a database opened with {@link DbiFlags#MDB_INTEGERKEY}, use {@link
 * ValueLayout#JAVA_LONG_UNALIGNED} or {@link ValueLayout#JAVA_INT_UNALIGNED} instead.
 */
public final class Codec {

  /** A big-endian <code>short</code> at any address. */
  public static final ValueLayout.OfShort BE_SHORT = JAVA_SHORT_UNALIGNED.withOrder(BIG_ENDIAN);

  /** A big-endian <code>int</code> at any address. */
  public static final ValueLayout.OfInt BE_INT = JAVA_INT_UNALIGNED.withOrder(BIG_ENDIAN);

  /** A big-endian <code>long</code> at any address. */
  public static final ValueLayout.OfLong BE_LONG = JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN);

  /**
   * A native-order <code>long</code> at any address, as {@link DbiFlags#MDB_INTEGERKEY} stores an 8
   * byte key. Equivalent to {@link ValueLayout#JAVA_LONG_UNALIGNED}, named to match {@link
   * #BE_LONG}.
   */
  public static final ValueLayout.OfLong NATIVE_LONG = JAVA_LONG_UNALIGNED;

  /**
   * A big-endian <code>float</code> at any address, as a direct {@link java.nio.ByteBuffer} stores
   * it. Its bytes do not sort as the numbers do when some are negative.
   */
  public static final ValueLayout.OfFloat BE_FLOAT = JAVA_FLOAT_UNALIGNED.withOrder(BIG_ENDIAN);

  /**
   * A big-endian <code>double</code> at any address, as a direct {@link java.nio.ByteBuffer} stores
   * it. Its bytes do not sort as the numbers do when some are negative.
   */
  public static final ValueLayout.OfDouble BE_DOUBLE = JAVA_DOUBLE_UNALIGNED.withOrder(BIG_ENDIAN);

  private Codec() {}

  /**
   * Allocates a segment holding exactly a string's UTF-8 bytes, with no terminating zero byte.
   *
   * <p>This allocates on each call. For keys in a hot path, write into a buffer you reuse with
   * {@link #writeUtf8(MemorySegment, long, String)}.
   *
   * @param allocator where to allocate, such as an {@link java.lang.foreign.Arena}
   * @param s the string
   * @return a segment of {@link #utf8Length(String)} bytes
   */
  public static MemorySegment utf8(final SegmentAllocator allocator, final String s) {
    return allocator.allocateFrom(JAVA_BYTE, s.getBytes(UTF_8));
  }

  /**
   * Returns the number of bytes in a string's UTF-8 encoding, as {@link String#getBytes} with UTF-8
   * would produce, without encoding it.
   *
   * @param s the string
   * @return its UTF-8 length in bytes
   * @throws IllegalArgumentException if it is more than {@link Integer#MAX_VALUE} bytes
   */
  public static int utf8Length(final String s) {
    final int n = s.length();
    long bytes = n;
    for (int i = 0; i < n; i++) {
      final char c = s.charAt(i);
      if (c < 0x80) {
        continue;
      }
      if (c < 0x800) {
        bytes += 1;
      } else if (Character.isHighSurrogate(c)
          && i + 1 < n
          && Character.isLowSurrogate(s.charAt(i + 1))) {
        bytes += 2; // four bytes for the pair's two chars
        i++;
      } else if (!Character.isSurrogate(c)) {
        bytes += 2;
      } // an unpaired surrogate is written as '?', one byte
    }
    if (bytes > Integer.MAX_VALUE) {
      throw new IllegalArgumentException("UTF-8 encoding of " + bytes + " bytes is too large");
    }
    return (int) bytes;
  }

  /**
   * Writes a string's UTF-8 bytes into a segment, with no terminating zero byte, without
   * allocating. Pass <code>dst.asSlice(offset, length)</code> to LMDB as the key, where <code>
   * length</code> is what this returns. An unpaired surrogate is written as <code>'?'</code>, as
   * {@link String#getBytes} does.
   *
   * @param dst the destination, such as a key buffer kept for the thread
   * @param offset where to write in <code>dst</code>
   * @param s the string
   * @return the number of bytes written
   * @throws IndexOutOfBoundsException if <code>dst</code> has no room for them, before writing any
   */
  public static int writeUtf8(final MemorySegment dst, final long offset, final String s) {
    final int length = utf8Length(s);
    // One bounds check for the whole string, so nothing is written if it does not fit
    final MemorySegment out = dst.asSlice(offset, length);
    final int n = s.length();
    long pos = 0;
    for (int i = 0; i < n; i++) {
      final char c = s.charAt(i);
      if (c < 0x80) {
        out.set(JAVA_BYTE, pos++, (byte) c);
      } else if (c < 0x800) {
        out.set(JAVA_BYTE, pos++, (byte) (0xC0 | c >> 6));
        out.set(JAVA_BYTE, pos++, (byte) (0x80 | c & 0x3F));
      } else if (Character.isHighSurrogate(c)
          && i + 1 < n
          && Character.isLowSurrogate(s.charAt(i + 1))) {
        final int cp = Character.toCodePoint(c, s.charAt(++i));
        out.set(JAVA_BYTE, pos++, (byte) (0xF0 | cp >> 18));
        out.set(JAVA_BYTE, pos++, (byte) (0x80 | cp >> 12 & 0x3F));
        out.set(JAVA_BYTE, pos++, (byte) (0x80 | cp >> 6 & 0x3F));
        out.set(JAVA_BYTE, pos++, (byte) (0x80 | cp & 0x3F));
      } else if (Character.isSurrogate(c)) {
        out.set(JAVA_BYTE, pos++, (byte) '?');
      } else {
        out.set(JAVA_BYTE, pos++, (byte) (0xE0 | c >> 12));
        out.set(JAVA_BYTE, pos++, (byte) (0x80 | c >> 6 & 0x3F));
        out.set(JAVA_BYTE, pos++, (byte) (0x80 | c & 0x3F));
      }
    }
    return length;
  }

  /**
   * Decodes a whole segment as UTF-8, taking every byte as part of the string: a zero byte does not
   * end it, unlike {@link MemorySegment#getString}. Pass it a key or value LMDB returned.
   *
   * @param segment the bytes
   * @return the string
   */
  public static String utf8(final MemorySegment segment) {
    return new String(segment.toArray(JAVA_BYTE), UTF_8);
  }
}
