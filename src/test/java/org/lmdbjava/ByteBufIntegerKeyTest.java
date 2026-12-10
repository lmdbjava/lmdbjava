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
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_INTEGERKEY;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

final class ByteBufIntegerKeyTest {

  private TempDir tempDir;

  @BeforeEach
  void beforeEach() {
    tempDir = new TempDir();
  }

  @AfterEach
  void afterEach() {
    tempDir.cleanup();
  }

  private static ByteBuf longKey(final long value) {
    return PooledByteBufAllocator.DEFAULT.directBuffer(Long.BYTES).writeLongLE(value);
  }

  @Test
  void compareLeavesReaderIndexUnchanged() {
    final ByteBuf a = longKey(1);
    final ByteBuf b = longKey(2);
    try {
      assertThat(ByteBufProxy.compareAsIntegerKeys(a, b)).isNegative();
      assertThat(a.readerIndex()).isZero();
      assertThat(b.readerIndex()).isZero();
    } finally {
      a.release();
      b.release();
    }
  }

  @Test
  void compareLeavesByteOrderUnchanged() {
    final ByteBuffer a = ByteBuffer.allocateDirect(Long.BYTES).order(ByteOrder.BIG_ENDIAN);
    final ByteBuffer b = ByteBuffer.allocateDirect(Long.BYTES).order(ByteOrder.BIG_ENDIAN);
    ByteBufferProxy.AbstractByteBufferProxy.compareAsIntegerKeys(a, b);
    assertThat(a.order()).isEqualTo(ByteOrder.BIG_ENDIAN);
    assertThat(b.order()).isEqualTo(ByteOrder.BIG_ENDIAN);
  }

  @Test
  void closedRangeOverIntegerKeys() {
    try (Env<ByteBuf> env =
        Env.create(ByteBufProxy.PROXY_NETTY)
            .setMapSize(10_485_760)
            .setMaxDbs(1)
            .open(tempDir.createTempDir())) {
      final Dbi<ByteBuf> db =
          env.createDbi()
              .setDbName("db")
              .withDefaultComparator()
              .setDbiFlags(MDB_CREATE, MDB_INTEGERKEY)
              .open();
      for (long i = 1; i <= 5; i++) {
        final ByteBuf k = longKey(i);
        final ByteBuf v = longKey(i * 10);
        db.put(k, v);
        k.release();
        v.release();
      }
      final ByteBuf start = longKey(2);
      final ByteBuf stop = longKey(4);
      final List<Long> seen = new ArrayList<>();
      try (Txn<ByteBuf> txn = env.txnRead();
          CursorIterable<ByteBuf> it = db.iterate(txn, KeyRange.closed(start, stop))) {
        for (final CursorIterable.KeyVal<ByteBuf> kv : it) {
          seen.add(kv.key().getLongLE(kv.key().readerIndex()));
        }
      } finally {
        start.release();
        stop.release();
      }
      assertThat(seen).containsExactly(2L, 3L, 4L);
    }
  }
}
