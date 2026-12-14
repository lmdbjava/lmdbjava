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
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;
import static org.lmdbjava2.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava2.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava2.DbiFlags.MDB_REVERSEKEY;
import static org.lmdbjava2.GetOp.MDB_SET;
import static org.lmdbjava2.SeekOp.MDB_FIRST;
import static org.lmdbjava2.SeekOp.MDB_LAST;
import static org.lmdbjava2.SeekOp.MDB_PREV;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.lmdbjava2.CursorIterable.KeyVal;

/**
 * Welcome to lmdbjava2!
 *
 * <p>This short tutorial will walk you through using lmdbjava2 step-by-step. It follows the
 * LmdbJava tutorial, with <code>MemorySegment</code> for every key and value.
 *
 * <p>lmdbjava2 calls LMDB through the Foreign Function and Memory API, so start the JVM with <code>
 * --enable-native-access=ALL-UNNAMED</code> (or your module's name) to avoid a warning.
 */
public final class TutorialTest {

  private static final String DB_NAME = "my DB";
  private static final ValueLayout.OfInt BE_INT =
      JAVA_INT_UNALIGNED.withOrder(ByteOrder.BIG_ENDIAN);

  private TempDir tempDir;

  @BeforeEach
  void beforeEach() {
    tempDir = new TempDir();
  }

  @AfterEach
  void afterEach() {
    tempDir.cleanup();
  }

  /** In this first tutorial we will use lmdbjava2 with some basic defaults. */
  @Test
  void tutorial1() {
    // We need a storage directory first.
    // The path cannot be on a remote file system.
    final Path dir = tempDir.createTempDir();

    // Every Env needs an Arena, which owns the native memory the Env uses for its own work. Its
    // transactions may run on any thread, so it must be a shared arena (or the global or automatic
    // one). Close the arena after the Env.
    try (Arena arena = Arena.ofShared()) {
      // We always need an Env. An Env owns a physical on-disk storage file. One
      // Env can store many different databases (ie sorted maps).
      final Env env =
          Env.create(arena)
              // LMDB also needs to know how large our DB might be. Over-estimating is OK.
              .setMapSize(10_485_760)
              // LMDB also needs to know how many DBs (Dbi) we want to store in this Env.
              .setMaxDbs(1)
              // Now let's open the Env. The same path can be concurrently opened and
              // used in different processes, but do not open the same path twice in
              // the same process at the same time.
              .open(dir);

      // We need a Dbi for each DB. A Dbi roughly equates to a sorted map. The
      // MDB_CREATE flag causes the DB to be created if it doesn't already exist.
      final Dbi db =
          env.createDbi().setDbName(DB_NAME).withDefaultComparator().setDbiFlags(MDB_CREATE).open();

      // We want to store some data, so we need native memory: a MemorySegment from an arena.
      // A segment's size is exactly the bytes LMDB stores. Note that LMDB keys cannot exceed
      // maxKeySize bytes (511 bytes by default). Values can be larger.
      final MemorySegment key = utf8(arena, "greeting");
      final MemorySegment val = utf8(arena, "Hello world");
      assertThat(key.byteSize()).isLessThanOrEqualTo(env.getMaxKeySize());

      // Now store it. Every write goes through a write transaction (Txn), which must be
      // committed; closing it without a commit rolls it back. Write many entries in one
      // Txn rather than one Txn each: a commit is the expensive part.
      try (Txn txn = env.txnWrite()) {
        db.put(txn, key, val);
        txn.commit();
      }

      // To fetch any data from LMDB we need a Txn. A Txn is very important in
      // lmdbjava2 because it offers ACID characteristics. Values read through it are
      // segments that point to LMDB-managed memory. They remain valid only until the
      // Txn is released or the next write. If you need data afterwards, you should
      // copy the bytes to your own memory.
      try (Txn txn = env.txnRead()) {
        // find returns an Entry, or null if the key is absent. Reading through it creates
        // nothing; val() gives a segment over the value, in LMDB memory
        final Entry found = db.find(txn, key);
        assertThat(found).isNotNull();
        assertThat(found.valSize()).isEqualTo(val.byteSize());
        final MemorySegment fetchedVal = found.val();

        // Let's double-check the fetched value is correct
        assertThat(string(fetchedVal)).isEqualTo("Hello world");
      }

      // We can also delete, in a write Txn too
      try (Txn txn = env.txnWrite()) {
        assertThat(db.delete(txn, key)).isTrue();
        txn.commit();
      }

      // Now if we try to fetch the deleted row, it won't be present
      try (Txn txn = env.txnRead()) {
        assertThat(db.find(txn, key)).isNull();
      }

      env.close();
    }
  }

  /** In this second tutorial we'll learn more about LMDB's ACID Txns. */
  @Test
  void tutorial2() throws InterruptedException {
    final Path dir = tempDir.createTempDir();
    try (Arena arena = Arena.ofShared()) {
      final Env env = createSimpleEnv(arena, dir);
      final Dbi db =
          env.createDbi().setDbName(DB_NAME).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
      final MemorySegment key1 = utf8(arena, "key1");
      final MemorySegment key2 = utf8(arena, "key2");
      final MemorySegment val = utf8(arena, "lmdb");

      // Let's write and commit "key1" via a Txn. A Txn can include multiple Dbis.
      // Note write Txns block other write Txns, due to writes being serialized.
      // It's therefore important to avoid unnecessarily long-lived write Txns.
      try (Txn txn = env.txnWrite()) {
        db.put(txn, key1, val);

        // We can read data too, even though this is a write Txn.
        assertThat(db.find(txn, key1)).isNotNull();

        // An explicit commit is required, otherwise Txn.close() rolls it back.
        txn.commit();
      }

      // Open a read-only Txn. It only sees data that existed at Txn creation time.
      final Txn rtx = env.txnRead();

      // Our read Txn can fetch key1 without problem, as it existed at Txn creation.
      assertThat(db.find(rtx, key1)).isNotNull();

      // Note that our main test thread holds the Txn. Only one Txn per thread is
      // typically permitted (the exception is a read-only Env with MDB_NOTLS).
      //
      // Let's write out a "key2" via a new write Txn in a different thread. The
      // segments come from a shared arena, so the other thread can use them.
      final ExecutorService es = Executors.newCachedThreadPool();
      es.execute(
          () -> {
            try (Txn txn = env.txnWrite()) {
              db.put(txn, key2, val);
              txn.commit();
            }
          });
      es.shutdown();
      es.awaitTermination(10, SECONDS);

      // Even though key2 has been committed, our read Txn still can't see it.
      assertThat(db.find(rtx, key2)).isNull();

      // To see key2, we could create a new Txn. But a reset/renew is much faster.
      // Reset/renew is also important to avoid long-lived read Txns, as these
      // prevent the re-use of free pages by write Txns (ie the DB will grow).
      rtx.reset();
      // ... potentially long operation here ...
      rtx.renew();
      assertThat(db.find(rtx, key2)).isNotNull();

      // Don't forget to close the read Txn now we're completely finished. We could
      // have avoided this if we used a try-with-resources block, but we wanted to
      // play around with multiple concurrent Txns to demonstrate the "I" in ACID.
      rtx.close();
      env.close();
    }
  }

  /**
   * In this third tutorial we'll have a look at the Cursor. Up until now we've just used Dbi, which
   * is good enough for simple cases but unsuitable if you don't know the key to fetch, or want to
   * iterate over all the data etc.
   */
  @Test
  void tutorial3() {
    final Path dir = tempDir.createTempDir();
    try (Arena arena = Arena.ofShared()) {
      final Env env = createSimpleEnv(arena, dir);
      final Dbi db =
          env.createDbi().setDbName(DB_NAME).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
      final MemorySegment val = utf8(arena, "lmdb");

      try (Txn txn = env.txnWrite()) {
        // A cursor always belongs to a particular Dbi.
        final Cursor c = db.openCursor(txn);

        // We can put via a Cursor. Note we're adding keys in a strange order,
        // as we want to show you that LMDB returns them in sorted order.
        c.put(utf8(arena, "zzz"), val);
        c.put(utf8(arena, "aaa"), val);
        final MemorySegment key = utf8(arena, "ccc");
        c.put(key, val);

        // We can read from the Cursor by key.
        c.get(key, MDB_SET);
        assertThat(string(c.key())).isEqualTo("ccc");

        // Let's see that LMDB provides the keys in appropriate order....
        c.seek(MDB_FIRST);
        assertThat(string(c.key())).isEqualTo("aaa");

        c.seek(MDB_LAST);
        assertThat(string(c.key())).isEqualTo("zzz");

        c.seek(MDB_PREV);
        assertThat(string(c.key())).isEqualTo("ccc");

        // Cursors can also delete the current key.
        c.delete();

        c.close();
        txn.commit();
      }

      // A read-only Cursor can survive its original Txn being closed. This is
      // useful if you want to close the original Txn (eg maybe you created the
      // Cursor during the constructor of a singleton with a throw-away Txn). Of
      // course, you cannot use the Cursor if its Txn is closed or currently reset.
      final Txn tx1 = env.txnRead();
      final Cursor c = db.openCursor(tx1);
      tx1.close();

      // The Cursor becomes usable again by "renewing" it with an active read Txn.
      final Txn tx2 = env.txnRead();
      c.renew(tx2);
      c.seek(MDB_FIRST);

      // As usual with read Txns, we can reset and renew them. LMDB requires
      // the Cursor to be renewed too before it is used again.
      tx2.reset();
      // ... potentially long operation here ...
      tx2.renew();
      c.renew(tx2);
      c.seek(MDB_LAST);

      // A read-only Cursor gives its memory back to the Env when closed. Close
      // it before its Txn, as LMDB 1.x requires.
      c.close();
      tx2.close();
      env.close();
    }
  }

  /**
   * In this fourth tutorial we'll take a quick look at the iterators. These are a more Java
   * idiomatic form of using the Cursors we looked at in tutorial 3.
   */
  @Test
  void tutorial4() {
    final Path dir = tempDir.createTempDir();
    try (Arena arena = Arena.ofShared()) {
      final Env env = createSimpleEnv(arena, dir);
      final Dbi db =
          env.createDbi().setDbName(DB_NAME).withDefaultComparator().setDbiFlags(MDB_CREATE).open();

      try (Txn txn = env.txnWrite()) {
        // Insert some data. Big-endian ints sort as numbers, as LMDB compares keys byte by byte.
        final MemorySegment val = arena.allocate(700);
        val.set(BE_INT, 0, 100);
        db.put(txn, beInt(arena, 1), val);
        db.put(txn, beInt(arena, 2), val);

        // Each iterable uses a cursor and must be closed when finished. Iterate
        // forward in terms of key ordering starting with the first key.
        try (CursorIterable ci = db.iterate(txn, KeyRange.all())) {
          for (final KeyVal kv : ci) {
            assertThat(kv.key()).isNotNull();
            assertThat(kv.val()).isNotNull();
          }
        }

        // Iterate backward in terms of key ordering starting with the last key.
        try (CursorIterable ci = db.iterate(txn, KeyRange.allBackward())) {
          for (final KeyVal kv : ci) {
            assertThat(kv.key()).isNotNull();
            assertThat(kv.val()).isNotNull();
          }
        }

        // There are many ways to control the desired key range via KeyRange, such
        // as arbitrary start and stop values, direction etc. We've adopted Guava's
        // terminology for our range classes (see KeyRangeType for further details).
        final KeyRange range = KeyRange.atLeastBackward(beInt(arena, 1));
        try (CursorIterable ci = db.iterate(txn, range)) {
          for (final KeyVal kv : ci) {
            assertThat(kv.key()).isNotNull();
            assertThat(kv.val()).isNotNull();
          }
        }

        // Dbi.forEach iterates the same way, and closes its own cursor
        db.forEach(txn, e -> assertThat(e.keySize()).isEqualTo(Integer.BYTES));
      }

      env.close();
    }
  }

  /** In this fifth tutorial we'll explore multiple values sharing a single key. */
  @Test
  void tutorial5() {
    final Path dir = tempDir.createTempDir();
    try (Arena arena = Arena.ofShared()) {
      final Env env = createSimpleEnv(arena, dir);

      // This time we're going to tell the Dbi it can store > 1 value per key.
      // There are other flags available if we're storing integers etc.
      final Dbi db =
          env.createDbi()
              .setDbName(DB_NAME)
              .withDefaultComparator()
              .setDbiFlags(MDB_CREATE, MDB_DUPSORT)
              .open();

      // Duplicate support requires both keys and values to be <= max key size.
      final MemorySegment key = utf8(arena, "key");

      try (Txn txn = env.txnWrite()) {
        final Cursor c = db.openCursor(txn);

        // Store one key, but many values, and in non-natural order.
        c.put(key, utf8(arena, "xxx"));
        c.put(key, utf8(arena, "kkk"));
        c.put(key, utf8(arena, "lll"));

        // Cursor can tell us how many values the current key has.
        final long count = c.count();
        assertThat(count).isEqualTo(3L);

        // Let's position the Cursor. Note sorting still works.
        c.seek(MDB_FIRST);
        assertThat(string(c.val())).isEqualTo("kkk");

        c.seek(MDB_LAST);
        assertThat(string(c.val())).isEqualTo("xxx");

        c.seek(MDB_PREV);
        assertThat(string(c.val())).isEqualTo("lll");

        c.close();
        txn.commit();
      }

      env.close();
    }
  }

  /**
   * Next up we'll show you how to easily check your platform (operating system and Java version) is
   * working properly with lmdbjava2 and the embedded LMDB native library.
   */
  @Test
  void tutorial6() {
    final Path dir = tempDir.createTempDir();
    try (Arena arena = Arena.ofShared()) {
      // Note we need to specify the Verifier's DBI_COUNT for the Env.
      final Env env =
          Env.create(arena)
              .setMapSize(10, ByteUnit.MEBIBYTES)
              .setMaxDbs(Verifier.DBI_COUNT)
              .open(dir);

      // Create a Verifier (it's a Callable<Long> for those needing full control).
      final Verifier v = new Verifier(env);

      // We now run the verifier for 3 seconds; it raises an exception on failure.
      // The method returns the number of entries it successfully verified.
      v.runFor(3, SECONDS);

      env.close();
    }
  }

  /**
   * In place of the old Agrona tutorial: storing part of a larger segment. A segment has no
   * position or limit, so a slice says exactly which bytes LMDB stores.
   */
  @Test
  void tutorial7() {
    final Path dir = tempDir.createTempDir();
    try (Arena arena = Arena.ofShared()) {
      final Env env = createSimpleEnv(arena, dir);
      final Dbi db =
          env.createDbi().setDbName(DB_NAME).withDefaultComparator().setDbiFlags(MDB_CREATE).open();

      // A reusable buffer as large as the largest key, filled with zeros
      final MemorySegment keyBuffer = arena.allocate(env.getMaxKeySize());
      final MemorySegment val = utf8(arena, "The Value");

      try (Txn txn = env.txnWrite()) {
        try (Cursor c = db.openCursor(txn)) {
          // Write 12 characters at the start of the buffer...
          final byte[] chars = "12characters".getBytes(UTF_8);
          MemorySegment.copy(chars, 0, keyBuffer, JAVA_BYTE, 0, chars.length);

          // ...and store only those 12 bytes, by slicing the buffer.
          final MemorySegment key = keyBuffer.asSlice(0, chars.length);
          assertThat(key.byteSize()).isEqualTo(12);
          c.put(key, val);

          // The whole buffer would be a different, longer key, padded with zeros.
          c.put(keyBuffer, val);

          c.seek(MDB_FIRST);
          assertThat(c.key().byteSize()).isEqualTo(12);
          assertThat(string(c.key())).isEqualTo("12characters");

          c.seek(MDB_LAST);
          assertThat(c.key().byteSize()).isEqualTo(env.getMaxKeySize());
        }
        txn.commit();
      }

      env.close();
    }
  }

  /**
   * In this tutorial we'll look at using MDB_INTEGERKEY, which tells LMDB the keys are native order
   * integers so it can compare them as numbers. Here, longs; it also applies to int keys.
   */
  @Test
  void tutorial8() {
    final Path dir = tempDir.createTempDir();
    try (Arena arena = Arena.ofShared()) {
      final Env env = createSimpleEnv(arena, dir);

      // This time we're going to tell the Dbi that all the keys are integers.
      // MDB_INTEGERKEY applies to both int and long keys.
      // LMDB can make optimisations for better performance.
      final Dbi db =
          env.createDbi()
              .setDbName(DB_NAME)
              .withDefaultComparator()
              .setDbiFlags(MDB_CREATE, MDB_INTEGERKEY)
              .open();

      try (Txn txn = env.txnWrite()) {
        // MDB_INTEGERKEY requires that the keys are written and read in native order, which
        // JAVA_LONG_UNALIGNED uses. Store the keys in non-natural order.
        for (final long k : new long[] {42L, 1L, Long.MAX_VALUE, 1_000L}) {
          final MemorySegment key = arena.allocate(Long.BYTES);
          key.set(JAVA_LONG_UNALIGNED, 0, k);
          db.put(txn, key, utf8(arena, "val-" + k));
        }

        // Get all the keys
        final List<Long> keys = new ArrayList<>();
        try (CursorIterable ci = db.iterate(txn, KeyRange.all())) {
          for (final KeyVal kv : ci) {
            assertThat(kv.key()).isNotNull();
            assertThat(kv.val()).isNotNull();
            keys.add(kv.key().get(JAVA_LONG_UNALIGNED, 0));
          }
        }

        assertThat(keys).containsExactly(1L, 42L, 1_000L, Long.MAX_VALUE);

        txn.commit();
      }
      env.close();
    }
  }

  /** In this tutorial we'll look storing the data in reverse order */
  @Test
  void tutorial9() {
    final Path dir = tempDir.createTempDir();
    try (Arena arena = Arena.ofShared()) {
      final Env env = createSimpleEnv(arena, dir);

      final Dbi db =
          env.createDbi()
              .setDbName(DB_NAME)
              .withDefaultComparator()
              .setDbiFlags(MDB_CREATE, MDB_REVERSEKEY)
              .open();

      try (Txn txn = env.txnWrite()) {
        // MDB_REVERSEKEY compares keys from their last byte to their first.
        db.put(txn, utf8(arena, "tac"), utf8(arena, "CAT"));
        db.put(txn, utf8(arena, "god"), utf8(arena, "DOG"));
        db.put(txn, utf8(arena, "esroh"), utf8(arena, "HORSE"));
        db.put(txn, utf8(arena, "tnahpele"), utf8(arena, "ELEPHANT"));

        // Get all the keys
        final List<String> keys = new ArrayList<>();
        final List<String> values = new ArrayList<>();
        try (CursorIterable ci = db.iterate(txn, KeyRange.all())) {
          for (final KeyVal kv : ci) {
            assertThat(kv.key()).isNotNull();
            assertThat(kv.val()).isNotNull();
            keys.add(string(kv.key()));
            values.add(string(kv.val()));
          }
        }

        assertThat(keys).containsExactly("tac", "god", "tnahpele", "esroh");
        assertThat(values).containsExactly("CAT", "DOG", "ELEPHANT", "HORSE");

        txn.commit();
      }
      env.close();
    }
  }

  // You've finished! There are lots of other neat things we could show you (eg
  // how to speed up inserts by appending them in key order, using integer
  // or reverse ordered keys, using Env.DISABLE_CHECKS_PROP etc), but you now
  // know enough to tackle the JavaDocs with confidence. Have fun!
  private static Env createSimpleEnv(final Arena arena, final Path path) {
    return Env.create(arena)
        .setMapSize(10, ByteUnit.MEBIBYTES)
        .setMaxDbs(1)
        .setMaxReaders(1)
        .open(path);
  }

  /** The UTF-8 bytes of a string, without the terminating zero <code>allocateFrom</code> adds. */
  private static MemorySegment utf8(final Arena arena, final String s) {
    final byte[] bytes = s.getBytes(UTF_8);
    final MemorySegment segment = arena.allocate(bytes.length);
    MemorySegment.copy(bytes, 0, segment, JAVA_BYTE, 0, bytes.length);
    return segment;
  }

  /** A big-endian int, which sorts as a number when LMDB compares keys byte by byte. */
  private static MemorySegment beInt(final Arena arena, final int value) {
    final MemorySegment segment = arena.allocate(Integer.BYTES);
    segment.set(BE_INT, 0, value);
    return segment;
  }

  private static String string(final MemorySegment segment) {
    return new String(segment.toArray(JAVA_BYTE), UTF_8);
  }
}
