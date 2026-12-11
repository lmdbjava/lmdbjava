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

import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava.ByteBufProxy.PROXY_NETTY;
import static org.lmdbjava.DbiFlags.MDB_CREATE;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.util.ResourceLeakDetector;
import io.netty.util.ResourceLeakDetector.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The Netty proxy works when Netty's leak detector wraps every buffer it allocates. */
class ByteBufLeakDetectionTest {

  private Level previous;

  @BeforeEach
  void paranoid() {
    previous = ResourceLeakDetector.getLevel();
    ResourceLeakDetector.setLevel(Level.PARANOID);
  }

  @AfterEach
  void restore() {
    ResourceLeakDetector.setLevel(previous);
  }

  @Test
  void allocateKeepsLeakAwareWrapper() {
    final ByteBuf buf = PROXY_NETTY.allocate();
    try {
      assertThat(buf.unwrap()).isNotNull();
      assertThat(buf.refCnt()).isEqualTo(1);
    } finally {
      PROXY_NETTY.deallocate(buf);
    }
    assertThat(buf.refCnt()).isZero();
  }

  @Test
  void txnGetPutCursorAndReserve() {
    final TempDir tempDir = new TempDir();
    try (Env<ByteBuf> env =
        Env.create(PROXY_NETTY).setMapSize(1_048_576).setMaxDbs(1).open(tempDir.createTempDir())) {
      final Dbi<ByteBuf> db =
          env.createDbi().setDbName("db").withDefaultComparator().addDbiFlag(MDB_CREATE).open();
      final ByteBuf key = PooledByteBufAllocator.DEFAULT.directBuffer(Long.BYTES);
      final ByteBuf val = PooledByteBufAllocator.DEFAULT.directBuffer(Long.BYTES);
      try {
        try (Txn<ByteBuf> txn = env.txnWrite()) {
          for (long i = 1; i <= 3; i++) {
            db.put(txn, key.clear().writeLong(i), val.clear().writeLong(i * 10));
          }
          final ByteBuf reserved = db.reserve(txn, key.clear().writeLong(4), Long.BYTES);
          reserved.clear().writeLong(40);
          txn.commit();
        }
        try (Txn<ByteBuf> txn = env.txnRead()) {
          final ByteBuf found = db.get(txn, key.clear().writeLong(2));
          assertThat(found).isNotNull();
          assertThat(found.unwrap()).isNotNull();
          assertThat(found.readableBytes()).isEqualTo(Long.BYTES);
          assertThat(found.getLong(found.readerIndex())).isEqualTo(20);
          try (Cursor<ByteBuf> c = db.openCursor(txn)) {
            long expected = 1;
            for (boolean ok = c.first(); ok; ok = c.next()) {
              assertThat(c.key().getLong(c.key().readerIndex())).isEqualTo(expected);
              assertThat(c.val().getLong(c.val().readerIndex())).isEqualTo(expected * 10);
              expected++;
            }
            assertThat(expected).isEqualTo(5);
          }
        }
      } finally {
        key.release();
        val.release();
      }
    } finally {
      tempDir.cleanup();
    }
  }
}
