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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.lmdbjava.migrate.Lmdb.MDB_NOSUBDIR;
import static org.lmdbjava.migrate.OldEnvironment.DESCENDING;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class MigrateTest {

  private static final int SCALE = 1_000;

  @TempDir Path dir;

  private static Migrate.Options withComparators() {
    return Migrate.options().keyOrder("custom", DESCENDING).dupOrder("customdup", DESCENDING);
  }

  private static Map<String, Long> entries(final List<Migrate.Database> dbs) {
    return dbs.stream()
        .collect(
            Collectors.toMap(
                d -> d.name() == null ? "" : d.name(), Migrate.Database::entries));
  }

  @Test
  void bundlesBothVersions() {
    assertTrue(Migrate.Libraries.OLD.name.startsWith("LMDB 0.9."), Migrate.Libraries.OLD.name);
    assertTrue(Migrate.Libraries.NEW.name.startsWith("LMDB 1."), Migrate.Libraries.NEW.name);
  }

  @Test
  void copiesEveryKindOfDatabase() throws Throwable {
    final Path from = dir.resolve("old.db");
    final Path to = dir.resolve("new.db");
    OldEnvironment.write(from, MDB_NOSUBDIR, SCALE);

    final List<Migrate.Database> copied = Migrate.copy(from, to, withComparators());

    final Map<String, Long> expected =
        Map.of(
            "", 3L,
            "plain", 20_000L,
            "dups", 20_000L,
            "fixed", 10_000L,
            "intkey", 10_000L,
            "reverse", 5_000L,
            "big", 50L,
            "custom", 10_000L,
            "customdup", 10_000L);
    assertEquals(expected, entries(copied));
    // Read through both libraries at once: every database, flag, key and value, in order
    assertEquals(expected, entries(Migrate.verify(from, to)));
    assertTrue(Files.exists(to));
    assertFalse(Files.exists(dir.resolve("new.db.migrating")));
  }

  @Test
  void copiesDirectoryLayout() throws Throwable {
    final Path from = Files.createDirectory(dir.resolve("old"));
    final Path to = dir.resolve("new");
    OldEnvironment.write(from, 0, 100);

    Migrate.copy(from, to, withComparators());

    assertTrue(Files.exists(to.resolve("data.mdb")));
    assertEquals(9, Migrate.verify(from, to).size());
    assertFalse(Files.exists(dir.resolve("new.migrating")));
  }

  @Test
  void refusesCustomOrderWithoutComparator() throws Throwable {
    final Path from = dir.resolve("old.db");
    final Path to = dir.resolve("new.db");
    OldEnvironment.write(from, MDB_NOSUBDIR, 100);

    final IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> Migrate.copy(from, to, Migrate.options().dupOrder("customdup", DESCENDING)));

    assertTrue(e.getMessage().contains("\"custom\""), e.getMessage());
    // Nothing is left behind, so the copy can simply be run again
    try (Stream<Path> files = Files.list(dir)) {
      assertEquals(
          List.of("old.db", "old.db-lock"),
          files.map(p -> p.getFileName().toString()).sorted().toList());
    }
    Migrate.copy(from, to, withComparators());
    Migrate.verify(from, to);
  }

  @Test
  void copiesAcrossBatchBoundaries() throws Throwable {
    final Path from = dir.resolve("old.db");
    final Path to = dir.resolve("new.db");
    OldEnvironment.write(from, MDB_NOSUBDIR, 100);

    // 7 does not divide the 20 duplicates per key, so commits fall between a key's duplicates
    final List<Migrate.Database> copied = Migrate.copy(from, to, withComparators().batch(7));

    assertEquals(entries(copied), entries(Migrate.verify(from, to)));
  }

  @Test
  void copiesOddNamesAndEntriesThatLookLikeDatabases() throws Throwable {
    final Path from = dir.resolve("old.db");
    final Path to = dir.resolve("new.db");
    // LmdbJava's setDbName(byte[]) takes any bytes; 0xC3 0x28 is not UTF-8
    final byte[] oddName = {'o', 'd', 'd', (byte) 0xC3, 0x28};
    try (Arena arena = Arena.ofConfined()) {
      final Lmdb lib = Migrate.Libraries.OLD;
      final MemorySegment env = lib.envCreate(arena);
      lib.envSetMaxdbs(env, 4);
      lib.envOpen(env, from, MDB_NOSUBDIR, arena);
      final MemorySegment txn = lib.txnBegin(env, 0, arena);
      final OldEnvironment.Writer w = new OldEnvironment.Writer(lib, new Random(3), arena);
      w.db(txn, cString(oddName, arena), "odd", 0, 10, null, null);
      w.db(txn, "plain", 0, 10, null, null);
      // A plain entry whose value is the size of a database's record
      w.unnamedSized(txn, 48, "lookalike");
      lib.txnCommit(txn);
      lib.envClose(env);
    }

    Migrate.copy(from, to);

    // Checked through LMDB 1.x directly, as verify shares copy's view of what is a database
    try (Arena arena = Arena.ofConfined()) {
      final Lmdb lib = Migrate.Libraries.NEW;
      final MemorySegment env = lib.envCreate(arena);
      lib.envSetMaxdbs(env, 4);
      lib.envOpen(env, to, MDB_NOSUBDIR | Lmdb.MDB_RDONLY, arena);
      final MemorySegment txn = lib.txnBegin(env, Lmdb.MDB_RDONLY, arena);
      final int odd = lib.dbiOpen(txn, cString(oddName, arena), 0, arena);
      assertTrue(odd >= 0, "the database with a non-UTF-8 name was not copied as a database");
      assertEquals(10, lib.entries(txn, odd, arena));
      assertTrue(lib.dbiOpen(txn, arena.allocateFrom("lookalike"), 0, arena) < 0);
      // The unnamed database: two names and the plain entry
      assertEquals(3, lib.entries(txn, lib.dbiOpen(txn, MemorySegment.NULL, 0, arena), arena));
      lib.txnAbort(txn);
      lib.envClose(env);
    }
    Migrate.verify(from, to);
  }

  private static MemorySegment cString(final byte[] bytes, final Arena arena) {
    final MemorySegment s = arena.allocate(bytes.length + 1);
    MemorySegment.copy(bytes, 0, s, java.lang.foreign.ValueLayout.JAVA_BYTE, 0, bytes.length);
    return s;
  }

  @Test
  void explainsAMapThatIsTooSmall() throws Throwable {
    final Path from = dir.resolve("old.db");
    final Path to = dir.resolve("new.db");
    OldEnvironment.write(from, MDB_NOSUBDIR, 100);

    final IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> Migrate.copy(from, to, withComparators().mapSize(256 * 1024)));

    assertTrue(e.getMessage().contains("mapSize"), e.getMessage());
    assertFalse(Files.exists(to));
    assertFalse(Files.exists(dir.resolve("new.db.migrating")));
    Migrate.copy(from, to, withComparators().mapSize(64L << 20));
    Migrate.verify(from, to);
  }

  @Test
  void reusesExtractedLibraries() {
    final Path first = Lmdb.extract("1.0");
    final Path second = Lmdb.extract("1.0");
    assertEquals(first, second);
    assertTrue(first.getFileName().toString().endsWith(Lmdb.platform()));
  }

  @Test
  void refusesAnExistingDestination() throws Throwable {
    final Path from = dir.resolve("old.db");
    OldEnvironment.write(from, MDB_NOSUBDIR, 10);
    final Path to = Files.createFile(dir.resolve("new.db"));

    assertThrows(IllegalArgumentException.class, () -> Migrate.copy(from, to, withComparators()));
  }

  @Test
  void verifyFindsAChange() throws Throwable {
    final Path from = dir.resolve("old.db");
    final Path to = dir.resolve("new.db");
    OldEnvironment.write(from, MDB_NOSUBDIR, 100);
    Migrate.copy(from, to, withComparators());

    // One more entry in the new environment, written through LMDB 1.x
    final Lmdb lib = Migrate.Libraries.NEW;
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment env = lib.envCreate(arena);
      lib.envSetMaxdbs(env, 16);
      lib.envOpen(env, to, MDB_NOSUBDIR, arena);
      final MemorySegment txn = lib.txnBegin(env, 0, arena);
      new OldEnvironment.Writer(lib, new Random(1), arena)
          .db(txn, "plain", 0, 1, null, null);
      lib.txnCommit(txn);
      lib.envClose(env);
    }

    final IllegalStateException e =
        assertThrows(IllegalStateException.class, () -> Migrate.verify(from, to));
    assertTrue(e.getMessage().contains("\"plain\""), e.getMessage());
  }
}
