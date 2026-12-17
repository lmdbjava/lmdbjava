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
package org.lmdbjava.migrate;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static org.lmdbjava.migrate.Lmdb.MDB_FIRST;
import static org.lmdbjava.migrate.Lmdb.MDB_NEXT;
import static org.lmdbjava.migrate.Lmdb.MDB_NOSUBDIR;
import static org.lmdbjava.migrate.Lmdb.MDB_RDONLY;
import static org.lmdbjava.migrate.Lmdb.PERSISTENT_DB_FLAGS;
import static org.lmdbjava.migrate.Migrate.DB_RECORD_SIZE;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Reads an old environment through one library and a new one through the other at the same time,
 * and compares every database entry by entry, in stored order.
 */
final class Verifier {

  private Verifier() {}

  static List<Migrate.Database> verify(
      final Lmdb oldLib, final Path oldPath, final Lmdb newLib, final Path newPath)
      throws Throwable {
    final int layout = Files.isDirectory(oldPath) ? 0 : MDB_NOSUBDIR;
    final List<Migrate.Database> compared = new ArrayList<>();
    try (Arena arena = Arena.ofConfined()) {
      final List<byte[]> names = Migrate.databaseNames(oldLib, oldPath, layout, arena);
      final MemorySegment a = oldLib.envCreate(arena);
      final MemorySegment b = newLib.envCreate(arena);
      try {
        oldLib.envSetMaxdbs(a, Math.max(1, names.size()));
        oldLib.envOpen(a, oldPath, layout | MDB_RDONLY, arena);
        newLib.envSetMaxdbs(b, Math.max(1, names.size()));
        newLib.envOpen(b, newPath, layout | MDB_RDONLY, arena);
        final MemorySegment ta = oldLib.txnBegin(a, MDB_RDONLY, arena);
        final MemorySegment tb = newLib.txnBegin(b, MDB_RDONLY, arena);
        try {
          final Set<ByteBuffer> nameSet = new HashSet<>();
          for (final byte[] name : names) {
            nameSet.add(ByteBuffer.wrap(name));
          }
          compared.add(compare(oldLib, ta, newLib, tb, null, nameSet, arena));
          for (final byte[] name : names) {
            compared.add(compare(oldLib, ta, newLib, tb, name, Set.of(), arena));
          }
        } finally {
          oldLib.txnAbort(ta);
          newLib.txnAbort(tb);
        }
      } finally {
        oldLib.envClose(a);
        newLib.envClose(b);
      }
    }
    return Collections.unmodifiableList(compared);
  }

  private static Migrate.Database compare(
      final Lmdb oldLib,
      final MemorySegment ta,
      final Lmdb newLib,
      final MemorySegment tb,
      final byte[] name,
      final Set<ByteBuffer> names,
      final Arena arena)
      throws Throwable {
    final String label = name == null ? "(unnamed)" : "\"" + Migrate.display(name) + "\"";
    final MemorySegment n = name == null ? MemorySegment.NULL : Migrate.cString(name, arena);
    final int da = oldLib.dbiOpen(ta, n, 0, arena);
    final int db = newLib.dbiOpen(tb, n, 0, arena);
    if (db < 0) {
      throw new IllegalStateException("Database " + label + " is missing from the new one");
    }
    final int flags = oldLib.dbiFlags(ta, da, arena) & PERSISTENT_DB_FLAGS;
    final int newFlags = newLib.dbiFlags(tb, db, arena) & PERSISTENT_DB_FLAGS;
    if (flags != newFlags) {
      throw new IllegalStateException(
          "Database " + label + " has flags 0x" + Integer.toHexString(newFlags) + ", not 0x"
              + Integer.toHexString(flags));
    }
    final MemorySegment ca = oldLib.cursorOpen(ta, da, arena);
    final MemorySegment cb = newLib.cursorOpen(tb, db, arena);
    final MemorySegment ka = arena.allocate(16);
    final MemorySegment va = arena.allocate(16);
    final MemorySegment kb = arena.allocate(16);
    final MemorySegment vb = arena.allocate(16);
    long count = 0;
    long entries = 0;
    try {
      boolean moreA = oldLib.cursorGet(ca, ka, va, MDB_FIRST);
      boolean moreB = newLib.cursorGet(cb, kb, vb, MDB_FIRST);
      while (moreA && moreB) {
        final MemorySegment keyA = Lmdb.bytes(ka);
        MemorySegment keyB = Lmdb.bytes(kb);
        // A named database's record in the unnamed database holds page numbers, which differ,
        // and LMDB 1.0 stores the name with a terminating zero byte, which 0.9 does not. Only
        // the names of databases count: a plain entry can have a value of the same size
        final boolean dbRecord =
            !names.isEmpty()
                && Lmdb.bytes(va).byteSize() == DB_RECORD_SIZE
                && names.contains(ByteBuffer.wrap(keyA.toArray(JAVA_BYTE)));
        if (dbRecord && keyB.byteSize() > 0 && keyB.get(JAVA_BYTE, keyB.byteSize() - 1) == 0) {
          keyB = keyB.asSlice(0, keyB.byteSize() - 1);
        }
        if (keyA.mismatch(keyB) != -1) {
          throw new IllegalStateException("Database " + label + ": key " + count + " differs");
        }
        if (!dbRecord && Lmdb.bytes(va).mismatch(Lmdb.bytes(vb)) != -1) {
          throw new IllegalStateException("Database " + label + ": value " + count + " differs");
        }
        count++;
        if (!dbRecord) {
          // As Migrate.copy counts: the unnamed database's own entries, not the names
          entries++;
        }
        moreA = oldLib.cursorGet(ca, ka, va, MDB_NEXT);
        moreB = newLib.cursorGet(cb, kb, vb, MDB_NEXT);
      }
      if (moreA != moreB) {
        throw new IllegalStateException(
            "Database " + label + ": the " + (moreA ? "new" : "old") + " one ends after " + count
                + " entries");
      }
    } finally {
      oldLib.cursorClose(ca);
      newLib.cursorClose(cb);
    }
    return new Migrate.Database(Migrate.display(name), flags, entries);
  }
}
