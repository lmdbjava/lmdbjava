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
import static org.lmdbjava.ByteBufferProxy.PROXY_OPTIMAL;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Test a callback comparator that performs LMDB operations, nesting comparisons. */
public final class CallbackComparatorNestingTest {

  private static final int KEYS = 20;

  @Test
  void nestedComparisonKeepsTheOuterKeys() {
    try (TempDir tempDir = new TempDir();
        Env<ByteBuffer> inner =
            Env.create(PROXY_OPTIMAL)
                .setMaxDbs(1)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile());
        Env<ByteBuffer> outer =
            Env.create(PROXY_OPTIMAL)
                .setMaxDbs(1)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final Dbi<ByteBuffer> innerDb =
          inner
              .createDbi()
              .setDbName("db")
              .withCallbackComparator(flags -> Comparator.<ByteBuffer>naturalOrder())
              .setDbiFlags(MDB_CREATE)
              .open();
      innerDb.put(key(1), key(1));
      innerDb.put(key(2), key(2));

      final AtomicInteger clobbered = new AtomicInteger();
      final Comparator<ByteBuffer> lookingUp =
          (a, b) -> {
            final int beforeA = a.getInt(0);
            final int beforeB = b.getInt(0);
            // A lookup in another environment, whose comparator is also called back on this thread
            try (Txn<ByteBuffer> txn = inner.txnRead()) {
              assertThat(innerDb.get(txn, key(2))).isNotNull();
            }
            if (a.getInt(0) != beforeA || b.getInt(0) != beforeB) {
              clobbered.incrementAndGet();
            }
            return Integer.compare(a.getInt(0), b.getInt(0));
          };
      final Dbi<ByteBuffer> outerDb =
          outer
              .createDbi()
              .setDbName("db")
              .withCallbackComparator(flags -> lookingUp)
              .setDbiFlags(MDB_CREATE)
              .open();
      for (int i = KEYS; i > 0; i--) {
        outerDb.put(key(i * 7 % KEYS), key(i));
      }

      assertThat(clobbered.get()).isZero();
      final List<Integer> stored = new ArrayList<>();
      try (Txn<ByteBuffer> txn = outer.txnRead();
          CursorIterable<ByteBuffer> it = outerDb.iterate(txn)) {
        for (final CursorIterable.KeyVal<ByteBuffer> kv : it) {
          stored.add(kv.key().getInt(0));
        }
      }
      assertThat(stored).hasSize(KEYS).isSorted();
    }
  }

  private static ByteBuffer key(final int value) {
    final ByteBuffer bb = ByteBuffer.allocateDirect(Integer.BYTES);
    bb.putInt(0, value);
    return bb;
  }
}
