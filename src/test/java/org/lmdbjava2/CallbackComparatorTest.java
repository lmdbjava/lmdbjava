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

import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;
import static org.lmdbjava2.Env.create;
import static org.lmdbjava2.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava2.TestUtils.ARENA;
import static org.lmdbjava2.TestUtils.bb;
import static org.lmdbjava2.TestUtils.getInt;

import java.lang.foreign.MemorySegment;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Test callback comparators outlive the {@link Dbi} that set them. */
public final class CallbackComparatorTest {

  private static final Comparator<MemorySegment> NATURAL = KeyComparators.getComparator();

  @Test
  void callbackOutlivesItsDbi() throws InterruptedException {
    try (TempDir tempDir = new TempDir();
        Env env =
            create(ARENA)
                .setMapSize(4, ByteUnit.MEBIBYTES)
                .setMaxDbs(40)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final WeakReference<Dbi> reversed =
          new WeakReference<>(open(env, "reversed", NATURAL.reversed()));
      for (int i = 0; i < 20 && reversed.get() != null; i++) {
        System.gc();
        Thread.sleep(50);
      }
      final List<Dbi> natural = new ArrayList<>();
      for (int i = 0; i < 30; i++) {
        System.gc();
        natural.add(open(env, "natural" + i, NATURAL));
      }

      final Dbi again = env.createDbi().setDbName("reversed").withDefaultComparator().open();
      for (int i = 0; i < 200; i++) {
        TestUtils.put(again, bb(i), bb(i));
      }
      try (Txn txn = env.txnRead();
          Cursor cursor = again.openCursor(txn)) {
        assertThat(cursor.first()).isTrue();
        assertThat(getInt(cursor.key())).isEqualTo(199);
      }
      assertThat(natural).hasSize(30);
    }
  }

  private static Dbi open(
      final Env env, final String name, final Comparator<MemorySegment> comparator) {
    return env.createDbi()
        .setDbName(name)
        .withCallbackComparator(flags -> comparator)
        .setDbiFlags(MDB_CREATE)
        .open();
  }
}
