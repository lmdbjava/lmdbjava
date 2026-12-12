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
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;
import static org.lmdbjava2.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava2.GetOp.MDB_SET;
import static org.lmdbjava2.SeekOp.MDB_FIRST;
import static org.lmdbjava2.SeekOp.MDB_LAST;
import static org.lmdbjava2.SeekOp.MDB_PREV;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Welcome to lmdbjava2!
 *
 * <p>This short tutorial will walk you through using lmdbjava2 step-by-step. It follows the
 * LmdbJava tutorial, with <code>MemorySegment</code> for every key and value.
 *
 * <p>lmdbjava2 calls LMDB through the Foreign Function and Memory API, so start the JVM with <code>
 * --enable-native-access=ALL-UNNAMED</code> (or your module's name) to avoid a warning.
 *
 * <p>The tutorials on iterators, the Verifier and long or reversed keys, which iterate with <code>
 * CursorIterable</code> and <code>KeyRange</code>, come in phase 3.
 */
public final class TutorialTest {

  private static final String DB_NAME = "my DB";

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

      // Now store it. Dbi.put() internally begins and commits a transaction (Txn).
      db.put(key, val);

      // To fetch any data from LMDB we need a Txn. A Txn is very important in
      // lmdbjava2 because it offers ACID characteristics. Values read through it are
      // segments that point to LMDB-managed memory. They remain valid only until the
      // Txn is released or the next write. If you need data afterwards, you should
      // copy the bytes to your own memory.
      try (Txn txn = env.txnRead()) {
        final MemorySegment found = db.get(txn, key);
        assertThat(found).isNotNull();

        // The Txn's val() is the value the last get found, pointing to LMDB memory
        final MemorySegment fetchedVal = txn.val();
        assertThat(fetchedVal.byteSize()).isEqualTo(val.byteSize());

        // Let's double-check the fetched value is correct
        assertThat(string(fetchedVal)).isEqualTo("Hello world");
      }

      // We can also delete. The simplest way is to let Dbi allocate a new Txn...
      db.delete(key);

      // Now if we try to fetch the deleted row, it won't be present
      try (Txn txn = env.txnRead()) {
        assertThat(db.get(txn, key)).isNull();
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
        final MemorySegment found = db.get(txn, key1);
        assertThat(found).isNotNull();

        // An explicit commit is required, otherwise Txn.close() rolls it back.
        txn.commit();
      }

      // Open a read-only Txn. It only sees data that existed at Txn creation time.
      final Txn rtx = env.txnRead();

      // Our read Txn can fetch key1 without problem, as it existed at Txn creation.
      MemorySegment found = db.get(rtx, key1);
      assertThat(found).isNotNull();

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
      found = db.get(rtx, key2);
      assertThat(found).isNull();

      // To see key2, we could create a new Txn. But a reset/renew is much faster.
      // Reset/renew is also important to avoid long-lived read Txns, as these
      // prevent the re-use of free pages by write Txns (ie the DB will grow).
      rtx.reset();
      // ... potentially long operation here ...
      rtx.renew();
      found = db.get(rtx, key2);
      assertThat(found).isNotNull();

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

      // As usual with read Txns, we can reset and renew them. The Cursor does
      // not need any special handling if we do this.
      tx2.reset();
      // ... potentially long operation here ...
      tx2.renew();
      c.seek(MDB_LAST);

      // A read-only Cursor gives its memory back to the Env when closed.
      c.close();
      tx2.close();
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

  private static String string(final MemorySegment segment) {
    return new String(segment.toArray(JAVA_BYTE), UTF_8);
  }
}
