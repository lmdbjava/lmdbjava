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
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static java.nio.ByteOrder.BIG_ENDIAN;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava.DbiFlags.MDB_REVERSEKEY;
import static org.lmdbjava.GetOp.MDB_SET;
import static org.lmdbjava.SeekOp.MDB_FIRST;
import static org.lmdbjava.SeekOp.MDB_LAST;
import static org.lmdbjava.SeekOp.MDB_PREV;
import static org.lmdbjava.TestUtils.INT_BE;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Welcome to LmdbJava!
 *
 * <p>This short tutorial will walk you through using LmdbJava step-by-step.
 *
 * <p>If you are using a 64-bit Windows, Linux or OS X machine, you can simply run this tutorial by
 * adding the LmdbJava JAR to your classpath. It includes the required system libraries. If you are
 * using another 64-bit platform, you'll need to install the LMDB system library yourself. 32-bit
 * platforms are not supported.
 *
 * <p>Start the JVM with the argument <code>--enable-native-access=ALL-UNNAMED</code> to suppress
 * JVM warnings.
 */
public final class TutorialTest {

  private static final String DB_NAME = "my DB";
  private static final ValueLayout.OfInt INT_BE = JAVA_INT_UNALIGNED.withOrder(BIG_ENDIAN);

  private TempDir tempDir;

  @BeforeEach
  void beforeEach() {
    tempDir = new TempDir();
  }

  @AfterEach
  void afterEach() {
    tempDir.cleanup();
  }

  /** In this first tutorial we will use LmdbJava with some basic defaults. */
  @Test
  void tutorial1() {
    // We need a storage directory first.
    // The path cannot be on a remote file system.
    final Path dir = tempDir.createTempDir();

    // We always need an Env. An Env owns a physical on-disk storage file. One
    // Env can store many different databases (ie sorted maps).
    final Env env =
        Env.builder()
            // LMDB also needs to know how large our DB might be. Over-estimating is OK.
            .mapSize(10_485_760)
            // LMDB also needs to know how many DBs (MemorySegmentDbi) we want to store in this Env.
            .maxDbs(1)
            // Now let's open the Env. The same path can be concurrently opened and
            // used in different processes, but do not open the same path twice in
            // the same process at the same time.
            .open(dir);

    // We need a MemorySegmentDbi for each DB. A MemorySegmentDbi roughly equates to a sorted map.
    // The
    // MDB_CREATE flag causes the DB to be created if it doesn't already exist.
    final MemorySegmentDbi db =
        env.dbiBuilder().name(DB_NAME).defaultComparator().flags(MDB_CREATE).open();

    // We want to store some data, so we will need a MemorySegment. Native segments
    // are passed straight to LMDB, while heap segments are copied first.
    // Note that LMDB keys cannot exceed maxKeySize bytes (511 bytes by default).
    // Values can be larger.
    final MemorySegment key = utf8("greeting");
    final MemorySegment val = utf8("Hello world");

    // Now store it. MemorySegmentDbi.put() internally begins and commits a transaction (Txn).
    db.put(key, val);

    // To fetch any data from LMDB we need a Txn. A Txn is very important in
    // LmdbJava because it offers ACID characteristics. Fetched keys and values
    // are segments pointing to LMDB-managed memory. They remain valid only until
    // the Txn is released or the next write. If you need data afterwards, you
    // should copy the bytes to your own segment or array.
    try (Txn txn = env.txnRead()) {
      // The fetchedVal is read-only and points to LMDB memory
      final MemorySegment fetchedVal = db.get(txn, key);
      assertThat(fetchedVal).isNotNull();
      assertThat(fetchedVal.byteSize()).isEqualTo(val.byteSize());

      // Let's double-check the fetched value is correct
      assertThat(utf8(fetchedVal)).isEqualTo("Hello world");
    }

    // We can also delete. The simplest way is to let MemorySegmentDbi allocate a new Txn...
    db.delete(key);

    // Now if we try to fetch the deleted row, it won't be present
    try (Txn txn = env.txnRead()) {
      assertThat(db.get(txn, key)).isNull();
    }

    env.close();
  }

  /** In this second tutorial we'll learn more about LMDB's ACID Txns. */
  @Test
  void tutorial2() {
    final Path dir = tempDir.createTempDir();
    try {
      final Env env = createSimpleEnv(dir);
      final MemorySegmentDbi db =
          env.dbiBuilder().name(DB_NAME).defaultComparator().flags(MDB_CREATE).open();
      final MemorySegment key1 = utf8("key1");
      final MemorySegment key2 = utf8("key2");
      final MemorySegment val = utf8("lmdb");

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
      // Let's write out a "key2" via a new write Txn in a different thread.
      final ExecutorService es = Executors.newCachedThreadPool();
      es.execute(
          () -> {
            try (Txn txn = env.txnWrite()) {
              db.put(txn, key2, val);
              txn.commit();
            }
          });
      es.shutdown();
      assertThat(es.awaitTermination(10, SECONDS)).isTrue();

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
    } catch (final InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * In this third tutorial we'll have a look at the Cursor. Up until now we've just used
   * MemorySegmentDbi, which is good enough for simple cases but unsuitable if you don't know the
   * key to fetch, or want to iterate over all the data etc.
   */
  @Test
  void tutorial3() {
    final Path dir = tempDir.createTempDir();
    final Env env = createSimpleEnv(dir);
    final MemorySegmentDbi db =
        env.dbiBuilder().name(DB_NAME).defaultComparator().flags(MDB_CREATE).open();
    final MemorySegment val = utf8("lmdb");

    try (Txn txn = env.txnWrite()) {
      // A cursor always belongs to a particular MemorySegmentDbi.
      final Cursor c = db.openCursor(txn);

      // We can put via a Cursor. Note we're adding keys in a strange order,
      // as we want to show you that LMDB returns them in sorted order.
      c.put(utf8("zzz"), val);
      c.put(utf8("aaa"), val);
      c.put(utf8("ccc"), val);

      // We can read from the Cursor by key.
      c.get(utf8("ccc"), MDB_SET);
      assertThat(utf8(c.key())).isEqualTo("ccc");

      // Let's see that LMDB provides the keys in appropriate order....
      c.seek(MDB_FIRST);
      assertThat(utf8(c.key())).isEqualTo("aaa");

      c.seek(MDB_LAST);
      assertThat(utf8(c.key())).isEqualTo("zzz");

      c.seek(MDB_PREV);
      assertThat(utf8(c.key())).isEqualTo("ccc");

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

    // Close the Cursor before its Txn, as LMDB 1.x requires.
    c.close();
    tx2.close();
    env.close();
  }

  /**
   * In this fourth tutorial we'll take a quick look at the iterators. These are a more Java
   * idiomatic form of using the Cursors we looked at in tutorial 3.
   */
  @Test
  void tutorial4() {
    final Path dir = tempDir.createTempDir();
    final Env env = createSimpleEnv(dir);
    final MemorySegmentDbi db =
        env.dbiBuilder().name(DB_NAME).defaultComparator().flags(MDB_CREATE).open();

    try (Txn txn = env.txnWrite()) {
      // Insert some data. LMDB compares keys as unsigned bytes, so write numeric
      // keys big-endian if they should sort numerically. LMDB does not persist
      // the byte order, so if your keys don't sort as expected, review it.
      final Arena arena = Arena.ofAuto();
      final MemorySegment val = arena.allocateFrom(INT_BE, 100);
      db.put(txn, arena.allocateFrom(INT_BE, 1), val);
      db.put(txn, arena.allocateFrom(INT_BE, 2), val);

      // Each iterable uses a cursor and must be closed when finished. Iterate
      // forward in terms of key ordering starting with the first key.
      try (MemorySegmentCursorIterable ci = db.iterate(txn, MemorySegmentKeyRange.all())) {
        for (final MemorySegmentKeyVal kv : ci) {
          assertThat(kv.key()).isNotNull();
          assertThat(kv.val()).isNotNull();
        }
      }

      // Iterate backward in terms of key ordering starting with the last key.
      try (MemorySegmentCursorIterable ci = db.iterate(txn, MemorySegmentKeyRange.allBackward())) {
        for (final MemorySegmentKeyVal kv : ci) {
          assertThat(kv.key()).isNotNull();
          assertThat(kv.val()).isNotNull();
        }
      }

      // MemorySegmentKeyRange.builder() controls the desired key range: start and stop keys,
      // each inclusive or exclusive, and the direction. Iterate backward from
      // key 1, including it.
      final MemorySegmentKeyRange range =
          MemorySegmentKeyRange.builder()
              .reverse()
              .startInclusive(arena.allocateFrom(INT_BE, 1))
              .build();
      try (MemorySegmentCursorIterable ci = db.iterate(txn, range)) {
        for (final MemorySegmentKeyVal kv : ci) {
          assertThat(kv.key()).isNotNull();
          assertThat(kv.val()).isNotNull();
        }
      }
    }

    env.close();
  }

  /** In this fifth tutorial we'll explore multiple values sharing a single key. */
  @Test
  void tutorial5() {
    final Path dir = tempDir.createTempDir();
    final Env env = createSimpleEnv(dir);

    // This time we're going to tell the MemorySegmentDbi it can store > 1 value per key.
    // There are other flags available if we're storing integers etc.
    final MemorySegmentDbi db =
        env.dbiBuilder().name(DB_NAME).defaultComparator().flags(MDB_CREATE, MDB_DUPSORT).open();

    // Duplicate support requires both keys and values to be <= max key size.
    final MemorySegment key = utf8("key");

    try (Txn txn = env.txnWrite()) {
      final Cursor c = db.openCursor(txn);

      // Store one key, but many values, and in non-natural order.
      c.put(key, utf8("xxx"));
      c.put(key, utf8("kkk"));
      c.put(key, utf8("lll"));

      // Cursor can tell us how many values the current key has.
      final long count = c.count();
      assertThat(count).isEqualTo(3L);

      // Let's position the Cursor. Note sorting still works.
      c.seek(MDB_FIRST);
      assertThat(utf8(c.val())).isEqualTo("kkk");

      c.seek(MDB_LAST);
      assertThat(utf8(c.val())).isEqualTo("xxx");

      c.seek(MDB_PREV);
      assertThat(utf8(c.val())).isEqualTo("lll");

      c.close();
      txn.commit();
    }

    env.close();
  }

  /**
   * Next up we'll show you how to easily check your platform (operating system and Java version) is
   * working properly with LmdbJava and the embedded LMDB native library.
   */
  @Test
  void tutorial6() {
    final Path dir = tempDir.createTempDir();
    // Note we need to specify the Verifier's DBI_COUNT for the Env.
    final Env env =
        Env.builder().mapSize(10, ByteUnit.MEBIBYTES).maxDbs(Verifier.DBI_COUNT).open(dir);

    // Create a Verifier (it's a Callable<Long> for those needing full control).
    final Verifier v = new Verifier(env);

    // We now run the verifier for 3 seconds; it raises an exception on failure.
    // The method returns the number of entries it successfully verified.
    v.runFor(3, SECONDS);

    env.close();
  }

  /**
   * In this tutorial we'll look at using keys that are longs. The same approach applies would apply
   * to int keys.
   */
  @Test
  void tutorial8() {
    final Path dir = tempDir.createTempDir();
    final Env env = createSimpleEnv(dir);

    // This time we're going to tell the MemorySegmentDbi that all the keys are integers.
    // MDB_INTEGERKEY applies to both int and long keys.
    // LMDB can make optimisations for better performance.
    final MemorySegmentDbi db =
        env.dbiBuilder().name(DB_NAME).defaultComparator().flags(MDB_CREATE, MDB_INTEGERKEY).open();

    // MDB_INTEGERKEY requires that the keys are written/read in native order,
    // which is the order of the JAVA_LONG layout.
    final Arena arena = Arena.ofAuto();

    try (Txn txn = env.txnWrite()) {

      // Store one key, but many values, and in non-natural order.
      db.put(txn, arena.allocateFrom(JAVA_LONG, 42L), utf8("val-42"));
      db.put(txn, arena.allocateFrom(JAVA_LONG, 1L), utf8("val-1"));
      db.put(txn, arena.allocateFrom(JAVA_LONG, Long.MAX_VALUE), utf8("val-" + Long.MAX_VALUE));
      db.put(txn, arena.allocateFrom(JAVA_LONG, 1_000L), utf8("val-1"));

      // Get all the keys
      final List<Long> keys = new ArrayList<>();
      try (MemorySegmentCursorIterable ci = db.iterate(txn, MemorySegmentKeyRange.all())) {
        for (final MemorySegmentKeyVal kv : ci) {
          assertThat(kv.key()).isNotNull();
          assertThat(kv.val()).isNotNull();
          // LMDB need not align what it returns, so read with an unaligned layout.
          keys.add(kv.key().get(JAVA_LONG_UNALIGNED, 0));
        }
      }

      assertThat(keys).containsExactly(1L, 42L, 1_000L, Long.MAX_VALUE);

      txn.commit();
    }
    env.close();
  }

  /** In this tutorial we'll look storing the data in reverse order */
  @Test
  void tutorial9() {
    final Path dir = tempDir.createTempDir();
    final Env env = createSimpleEnv(dir);

    final MemorySegmentDbi db =
        env.dbiBuilder().name(DB_NAME).defaultComparator().flags(MDB_CREATE, MDB_REVERSEKEY).open();

    try (Txn txn = env.txnWrite()) {

      // Store one key, but many values, and in non-natural order.
      db.put(txn, utf8("tac"), utf8("CAT"));
      db.put(txn, utf8("god"), utf8("DOG"));
      db.put(txn, utf8("esroh"), utf8("HORSE"));
      db.put(txn, utf8("tnahpele"), utf8("ELEPHANT"));

      // Get all the keys
      final List<String> keys = new ArrayList<>();
      final List<String> values = new ArrayList<>();
      try (MemorySegmentCursorIterable ci = db.iterate(txn, MemorySegmentKeyRange.all())) {
        for (final MemorySegmentKeyVal kv : ci) {
          assertThat(kv.key()).isNotNull();
          assertThat(kv.val()).isNotNull();
          keys.add(utf8(kv.key()));
          values.add(utf8(kv.val()));
        }
      }

      assertThat(keys).containsExactly("tac", "god", "tnahpele", "esroh");
      assertThat(values).containsExactly("CAT", "DOG", "ELEPHANT", "HORSE");

      txn.commit();
    }
    env.close();
  }

  // You've finished! There are lots of other neat things we could show you (eg
  // how to speed up inserts by appending them in key order, using integer
  // or reverse ordered keys, using SystemProperties.CHECKS etc), but you now
  // know enough to tackle the JavaDocs with confidence. Have fun!
  private Env createSimpleEnv(final Path path) {
    return Env.builder().mapSize(10, ByteUnit.MEBIBYTES).maxDbs(1).maxReaders(1).open(path);
  }

  // Copies a string's UTF-8 bytes into native memory, freed once unreachable.
  private static MemorySegment utf8(final String value) {
    return Arena.ofAuto().allocateFrom(JAVA_BYTE, value.getBytes(UTF_8));
  }

  private static String utf8(final MemorySegment value) {
    return new String(value.toArray(JAVA_BYTE), UTF_8);
  }
}
