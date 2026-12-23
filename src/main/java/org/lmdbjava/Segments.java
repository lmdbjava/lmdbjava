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
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static org.lmdbjava.Env.SHOULD_CHECK;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

/// Moves [MemorySegment]s in and out of LMDB's `MDB_val` structures.
final class Segments {

  static final int MDB_VAL_STRUCT_SIZE = 2 * Long.BYTES;
  static final int STRUCT_FIELD_OFFSET_DATA = Long.BYTES;
  static final int STRUCT_FIELD_OFFSET_SIZE = 0;

  private static final long MIN_SCRATCH = 64;

  // Every address, so the iterator can compare LMDB's keys where they are without creating a
  // segment per entry. Only read here, for the length LMDB gives; never returned. It has no scope,
  // which loses nothing: with checks on it is read straight after a checked cursor move, and an
  // Env with open transactions cannot close. Read-only, so even a comparator trusted to see it
  // whole (see TrustedKeyComparator) cannot write through it.
  static final MemorySegment ALL = MemorySegment.NULL.reinterpret(Long.MAX_VALUE).asReadOnly();

  private Segments() {}

  /// Points an `MDB_val` at a native segment.
  ///
  /// @param segment the key or value, which must be native
  /// @param val the `MDB_val`
  static void point(final MemorySegment segment, final MemorySegment val) {
    // Unaligned access to the aligned MDB_val skips an alignment check, which keeps Dbi.get small
    // enough for C2 to inline. Bounds are still checked.
    val.set(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_SIZE, segment.byteSize());
    val.set(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_DATA, segment.address());
  }

  /// Copies a segment into a scratch buffer and points an `MDB_val` at the copy.
  ///
  /// @param segment the key or value
  /// @param val the `MDB_val`
  /// @param scratch the buffer to copy into if large enough, or [MemorySegment#NULL]
  /// @return the scratch buffer, replaced by a larger one if needed
  static MemorySegment copyIn(
      final MemorySegment segment, final MemorySegment val, final MemorySegment scratch) {
    final long size = segment.byteSize();
    final MemorySegment target =
        scratch.byteSize() >= size && scratch.byteSize() > 0
            ? scratch
            : Arena.ofAuto().allocate(Math.max(MIN_SCRATCH, size));
    MemorySegment.copy(segment, 0, target, 0, size);
    val.set(JAVA_LONG, STRUCT_FIELD_OFFSET_SIZE, size);
    val.set(JAVA_LONG, STRUCT_FIELD_OFFSET_DATA, target.address());
    return target;
  }

  /// Whether a native segment starts inside a scratch buffer, as one an earlier call returned can.
  ///
  /// @param segment a native segment
  /// @param scratch the scratch buffer, or [MemorySegment#NULL]
  /// @return true if writing the scratch buffer would change the segment
  static boolean startsIn(final MemorySegment segment, final MemorySegment scratch) {
    final long offset = segment.address() - scratch.address();
    return offset >= 0 && offset < scratch.byteSize();
  }

  static void reserve(final long size, final MemorySegment val) {
    val.set(JAVA_LONG, STRUCT_FIELD_OFFSET_SIZE, size);
    val.set(JAVA_LONG, STRUCT_FIELD_OFFSET_DATA, 0);
  }

  /// The segment an `MDB_val` points at, read-only and not tied to a transaction, for the keys LMDB
  /// passes to a callback comparator.
  ///
  /// @param val the `MDB_val`
  /// @return the segment
  static MemorySegment out(final MemorySegment val) {
    return out(val, null);
  }

  /// The segment an `MDB_val` points at, valid until the scope closes.
  ///
  /// @param val the `MDB_val`
  /// @param scope the owning transaction's arena, or null for an unchecked segment
  /// @return the segment
  static MemorySegment out(final MemorySegment val, final Arena scope) {
    // LMDB maps the file read-only unless MDB_WRITEMAP is set, so a write would crash the JVM
    return writable(val, scope).asReadOnly();
  }

  /// As [#out(MemorySegment, Arena)], but writable, for space LMDB has reserved.
  static long copyOut(final MemorySegment val, final MemorySegment into) {
    final long address = val.get(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_DATA);
    final long size = val.get(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_SIZE);
    if (size <= into.byteSize()) {
      // The source never leaves this method, so it needs no scope and is not allocated
      MemorySegment.copy(MemorySegment.ofAddress(address).reinterpret(size), 0, into, 0, size);
    }
    return size;
  }

  static MemorySegment writable(final MemorySegment val, final Arena scope) {
    final long address = val.get(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_DATA);
    final long size = val.get(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_SIZE);
    final MemorySegment segment = MemorySegment.ofAddress(address);
    // SHOULD_CHECK is a constant, so when checks are off only the unscoped form is compiled.
    return SHOULD_CHECK && scope != null
        ? segment.reinterpret(size, scope, null)
        : segment.reinterpret(size);
  }

  /// Compares `size` bytes of `o1` from `offset` against `o2` with `comparator`: its raw in-place
  /// method directly, if it is one of LmdbJava's own ([TrustedKeyComparator]), or else its ordinary
  /// [KeyComparator#compare(MemorySegment, MemorySegment)], given only a bounds-checked, read-only
  /// slice of `o1` holding exactly those bytes.
  static int compareRaw(
      final KeyComparator comparator,
      final MemorySegment o1,
      final long offset,
      final long size,
      final MemorySegment o2) {
    // If it is one our own comparators then we trust it to not abuse o1. If it is a user comparator
    // then protect o1 by making read-only and enforcing bounds.
    // o1 may be the Segments.All which is all addressable memory, so we have to be careful.
    return switch (comparator) {
      case TrustedKeyComparator trustedKeyComparator ->
          trustedKeyComparator.compareRaw(o1, offset, size, o2);
      case null -> throw new NullPointerException("comparator must be provided");
      default -> comparator.compare(o1.asSlice(offset, size).asReadOnly(), o2);
    };
  }

  /// Compares the key an `MDB_val` points at with another, as unsigned bytes, where LMDB holds it.
  ///
  /// @param val the `MDB_val`
  /// @param other the key to compare with
  /// @return as specified by [java.util.Comparator#compare]
  static int compareInPlace(
      final MemorySegment val, final MemorySegment other, final KeyComparator keyComparator) {
    final long address = val.get(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_DATA);
    final long size = val.get(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_SIZE);
    return compareRaw(keyComparator, ALL, address, size, other);
  }

  /// Whether the key an `MDB_val` points at starts with a prefix, read where LMDB holds it.
  ///
  /// @param val the `MDB_val`
  /// @param prefix the prefix
  /// @return true if the key starts with the prefix
  static boolean startsWithInPlace(
      final MemorySegment val, final MemorySegment prefix, final KeyComparator comparator) {
    final long address = val.get(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_DATA);
    final long size = val.get(JAVA_LONG_UNALIGNED, STRUCT_FIELD_OFFSET_SIZE);
    final long length = prefix.byteSize();

    return size >= length && compareRaw(comparator, ALL, address, length, prefix) == 0;
  }

  static boolean containsPrefix(
      final MemorySegment key, final MemorySegment prefix, final KeyComparator comparator) {
    final long length = prefix.byteSize();
    return key.byteSize() >= length && compareRaw(comparator, key, 0, length, prefix) == 0;
  }

  /// The smallest key greater than every key with the given prefix, or null if there is none.
  ///
  /// @param prefix the prefix
  /// @return a new heap segment, or null when the prefix is empty or every byte is 0xFF
  static MemorySegment prefixSuccessor(final MemorySegment prefix) {
    for (long i = prefix.byteSize() - 1; i >= 0; i--) {
      final byte b = prefix.get(JAVA_BYTE, i);
      if (b != (byte) 0xFF) {
        final byte[] successor = prefix.asSlice(0, i + 1).toArray(JAVA_BYTE);
        successor[(int) i] = (byte) (b + 1);
        return MemorySegment.ofArray(successor);
      }
    }
    return null;
  }
}
