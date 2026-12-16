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

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.nio.ByteOrder.BIG_ENDIAN;
import static org.lmdbjava.migrate.Lmdb.MDB_CREATE;
import static org.lmdbjava.migrate.Lmdb.MDB_DUPSORT;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Random;

/** Writes LMDB environments for the tests, through either bundled library. */
final class OldEnvironment {

  static final ValueLayout.OfLong BE_LONG = JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN);

  /** An application's own order: big-endian longs, descending. */
  static final Comparator<MemorySegment> DESCENDING =
      (a, b) -> Long.compareUnsigned(b.get(BE_LONG, 0), a.get(BE_LONG, 0));

  static final int MDB_REVERSEKEY = 0x02;
  static final int MDB_INTEGERKEY = 0x08;
  static final int MDB_DUPFIXED = 0x10;

  private OldEnvironment() {}

  /**
   * Writes every kind of database an application might have, with LMDB 0.9: plain, duplicates,
   * fixed-size duplicates, integer keys, reversed keys, large values, keys and duplicates in an
   * order only a callback comparator knows, and plain entries in the unnamed database beside the
   * names. Keys are random, so trees are built out of order.
   *
   * @param path a file, or an existing directory
   * @param layout {@code MDB_NOSUBDIR} or 0
   * @param scale entries per database are proportional to this
   */
  static void write(final Path path, final int layout, final int scale) throws Throwable {
    final Lmdb lib = Migrate.Libraries.OLD;
    final Random random = new Random(42);
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment env = lib.envCreate(arena);
      try {
        lib.envSetMaxdbs(env, 16);
        lib.envSetMapsize(env, 1L << 30);
        lib.envOpen(env, path, layout, arena);
        final Writer w = new Writer(lib, random, arena);
        final MemorySegment txn = lib.txnBegin(env, 0, arena);
        w.db(txn, "plain", 0, 20 * scale, null, null);
        w.db(txn, "dups", MDB_DUPSORT, scale, null, null);
        w.db(txn, "fixed", MDB_DUPSORT | MDB_DUPFIXED, scale / 2, null, null);
        w.db(txn, "intkey", MDB_INTEGERKEY, 10 * scale, null, null);
        w.db(txn, "reverse", MDB_REVERSEKEY, 5 * scale, null, null);
        w.db(txn, "big", 0, Math.max(5, scale / 20), null, null);
        w.db(txn, "custom", 0, 10 * scale, Lmdb.upcall(DESCENDING, arena), null);
        w.db(txn, "customdup", MDB_DUPSORT, scale / 2, null, Lmdb.upcall(DESCENDING, arena));
        w.unnamed(txn, "aardvark", "format-version", "zebra");
        lib.txnCommit(txn);
      } finally {
        lib.envClose(env);
      }
    }
  }

  /** Writes and reads entries through MDB_vals that point at reused buffers. */
  static final class Writer {
    private final Lmdb lib;
    private final Random random;
    private final Arena arena;
    private final MemorySegment k;
    private final MemorySegment v;
    private final MemorySegment kb;
    private final MemorySegment vb;

    Writer(final Lmdb lib, final Random random, final Arena arena) {
      this.lib = lib;
      this.random = random;
      this.arena = arena;
      k = arena.allocate(16);
      v = arena.allocate(16);
      kb = arena.allocate(512);
      vb = arena.allocate(100_000);
    }

    void db(
        final MemorySegment txn,
        final String name,
        final int flags,
        final int keys,
        final MemorySegment keyFn,
        final MemorySegment dupFn)
        throws Throwable {
      db(txn, arena.allocateFrom(name), name, flags, keys, keyFn, dupFn);
    }

    /** As above, with the name as a C string of any bytes. */
    void db(
        final MemorySegment txn,
        final MemorySegment cName,
        final String name,
        final int flags,
        final int keys,
        final MemorySegment keyFn,
        final MemorySegment dupFn)
        throws Throwable {
      final int dbi = lib.dbiOpen(txn, cName, flags | MDB_CREATE, arena);
      if (keyFn != null) {
        lib.setCompare(txn, dbi, keyFn);
      }
      if (dupFn != null) {
        lib.setDupsort(txn, dbi, dupFn);
      }
      final MemorySegment c = lib.cursorOpen(txn, dbi, arena);
      final boolean dupsort = (flags & MDB_DUPSORT) != 0;
      for (int i = 0; i < keys; i++) {
        final long id = random.nextLong() >>> 1;
        final int keyLen;
        if ((flags & MDB_INTEGERKEY) != 0) {
          kb.set(JAVA_LONG, 0, id);
          keyLen = 8;
        } else if ((flags & MDB_REVERSEKEY) != 0) {
          final byte[] b = ("item-" + id).getBytes(StandardCharsets.UTF_8);
          MemorySegment.copy(b, 0, kb, JAVA_BYTE, 0, b.length);
          keyLen = b.length;
        } else {
          kb.set(BE_LONG, 0, id);
          keyLen = 8;
        }
        final int dups = dupsort ? 20 : 1;
        for (int d = 0; d < dups; d++) {
          final int valLen;
          if (dupsort) {
            vb.set(BE_LONG, 0, random.nextLong());
            valLen = 8;
          } else {
            valLen = name.equals("big") ? 10_000 + random.nextInt(90_000) : 16 + random.nextInt(184);
            for (int j = 0; j + 8 <= valLen; j += 8) {
              vb.set(JAVA_LONG_UNALIGNED, j, random.nextLong());
            }
          }
          put(c, keyLen, valLen, 0);
        }
      }
      lib.cursorClose(c);
    }

    void unnamed(final MemorySegment txn, final String... keys) throws Throwable {
      unnamedSized(txn, 8, keys);
    }

    /** Plain entries in the unnamed database, with values of the given size. */
    void unnamedSized(final MemorySegment txn, final int valLen, final String... keys)
        throws Throwable {
      final int main = lib.dbiOpen(txn, MemorySegment.NULL, 0, arena);
      final MemorySegment c = lib.cursorOpen(txn, main, arena);
      for (final String s : keys) {
        final byte[] b = s.getBytes(StandardCharsets.UTF_8);
        MemorySegment.copy(b, 0, kb, JAVA_BYTE, 0, b.length);
        for (int j = 0; j < valLen; j++) {
          vb.set(JAVA_BYTE, j, (byte) (j + 1));
        }
        put(c, b.length, valLen, 0);
      }
      lib.cursorClose(c);
    }

    void put(final MemorySegment cursor, final long keyLen, final long valLen, final int flags)
        throws Throwable {
      k.set(JAVA_LONG, 0, keyLen);
      k.set(ADDRESS, 8, kb);
      v.set(JAVA_LONG, 0, valLen);
      v.set(ADDRESS, 8, vb);
      lib.cursorPut(cursor, k, v, flags);
    }
  }
}
