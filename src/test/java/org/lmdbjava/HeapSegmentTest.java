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
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.GetOp.MDB_SET;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests heap keys and values, which are copied into reused native scratch buffers. */
final class HeapSegmentTest {

  private TempDir tempDir;
  private Env env;
  private Dbi db;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    env = Env.create().setMapSize(8, ByteUnit.MEBIBYTES).setMaxDbs(1).open(tempDir.createTempDir());
    db = env.createDbi().setDbName("db").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
  }

  @AfterEach
  void after() {
    env.close();
    tempDir.cleanup();
  }

  @Test
  void keysAndValuesOfGrowingSizes() {
    final int[] sizes = {0, 1, 8, 63, 64, 65, 500, 100_000};
    try (Txn txn = env.txnWrite()) {
      for (final int size : sizes) {
        db.put(txn, heap(key(size)), heap(bytes(size, 7)));
      }
      for (final int size : sizes) {
        assertThat(db.get(txn, heap(key(size))).toArray(JAVA_BYTE)).isEqualTo(bytes(size, 7));
      }
      txn.commit();
    }
    try (Txn txn = env.txnRead()) {
      for (final int size : sizes) {
        assertThat(db.get(txn, heap(key(size))).toArray(JAVA_BYTE)).isEqualTo(bytes(size, 7));
      }
    }
  }

  @Test
  void largeScratchIsNotKeptByTheNextTransaction() {
    try (Txn txn = env.txnWrite()) {
      db.put(txn, heap(key(1)), heap(bytes(200_000, 3)));
      txn.commit();
    }
    try (Txn txn = env.txnWrite()) {
      db.put(txn, heap(key(2)), heap(bytes(10, 4)));
      txn.commit();
    }
    try (Txn txn = env.txnRead()) {
      assertThat(db.get(txn, heap(key(1))).toArray(JAVA_BYTE)).isEqualTo(bytes(200_000, 3));
      assertThat(db.get(txn, heap(key(2))).toArray(JAVA_BYTE)).isEqualTo(bytes(10, 4));
    }
  }

  @Test
  void returnedKeyInScratchCanBeTheNextValue() {
    db.put(heap(key(1)), heap(bytes(4, 1)));
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      // MDB_SET leaves the key pointing at the caller's key, here the scratch copy.
      assertThat(c.get(heap(key(1)), MDB_SET)).isTrue();
      final MemorySegment returned = c.key();
      assertThat(returned.isNative()).isTrue();
      c.put(heap(key(2)), returned);
      assertThat(db.get(txn, heap(key(2))).toArray(JAVA_BYTE)).isEqualTo(key(1));
    }
  }

  @Test
  void returnedValueInScratchCanBeTheNextKey() {
    try (Txn txn = env.txnWrite();
        Cursor c = db.openCursor(txn)) {
      // A put leaves the value pointing at the caller's value, here the scratch copy.
      c.put(heap(key(1)), heap(key(3)));
      final MemorySegment returned = c.val();
      assertThat(returned.isNative()).isTrue();
      c.put(returned, heap(bytes(4, 9)));
      assertThat(db.get(txn, heap(key(3))).toArray(JAVA_BYTE)).isEqualTo(bytes(4, 9));
    }
  }

  private static MemorySegment heap(final byte[] bytes) {
    return MemorySegment.ofArray(bytes);
  }

  private static byte[] key(final int id) {
    return ("key-" + id).getBytes();
  }

  private static byte[] bytes(final int size, final int fill) {
    final byte[] bytes = new byte[size];
    Arrays.fill(bytes, (byte) fill);
    return bytes;
  }
}
