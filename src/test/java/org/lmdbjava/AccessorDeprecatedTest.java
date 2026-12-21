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
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.TestUtils.bb;

import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;

/**
 * Tests the deprecated 0.9 accessor names. When they are deleted we can delete this test class.
 *
 * @deprecated Tests the deprecated 0.9 accessor names.
 */
@Deprecated
public final class AccessorDeprecatedTest {

  @Test
  void oldAccessorsMatchNewOnes() {
    try (TempDir tempDir = new TempDir();
        Env<ByteBuffer> env =
            Env.builder()
                .mapSize(256, ByteUnit.KIBIBYTES)
                .maxDbs(1)
                .flags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final Dbi<ByteBuffer> db =
          env.dbiBuilder().name("db").defaultComparator().flags(MDB_CREATE).open();
      assertThat(env.getMaxKeySize()).isEqualTo(env.maxKeySize());
      assertThat(env.getDbiNames()).containsExactlyElementsOf(env.dbiNames());
      // 0.9.4 returned a modifiable list
      assertThat(env.getDbiNames().add(new byte[0])).isTrue();
      assertThat(db.getName()).isEqualTo(db.name());
      assertThat(MDB_NOSUBDIR.getMask()).isEqualTo(MDB_NOSUBDIR.mask());
      try (Txn<ByteBuffer> txn = env.txnWrite()) {
        assertThat(txn.getId()).isEqualTo(txn.id());
        assertThat(txn.getParent()).isNull();
      }
      final KeyRange<ByteBuffer> range = KeyRange.closed(bb(1), bb(2));
      assertThat(range.getStart()).isSameAs(range.start());
      assertThat(range.getStop()).isSameAs(range.stop());
    }
  }

  @Test
  void oldCodeAccessorsMatchNewOnes() {
    final LmdbNativeException e = new Dbi.KeyExistsException();
    assertThat(e.getResultCode()).isEqualTo(e.resultCode());
    assertThat(GetOp.MDB_SET_KEY.getCode()).isEqualTo(GetOp.MDB_SET_KEY.code());
    assertThat(SeekOp.MDB_NEXT.getCode()).isEqualTo(SeekOp.MDB_NEXT.code());
  }
}
