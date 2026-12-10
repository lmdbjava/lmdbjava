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

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DirectBufferProxy.PROXY_DB;
import static org.lmdbjava.Env.create;
import static org.lmdbjava.TestUtils.DB_1;

import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.lmdbjava.ByteBufferProxy.BufferMustBeDirectException;

/** Test {@link DirectBufferProxy}. */
public final class DirectBufferProxyTest {

  @Test
  void buffersMustBeDirect() {
    FileUtil.useTempDir(
        dir -> {
          try (Env<DirectBuffer> env = create(PROXY_DB).setMaxReaders(1).open(dir.toFile())) {
            final Dbi<DirectBuffer> db = env.openDbi(DB_1, MDB_CREATE);
            final UnsafeBuffer key = new UnsafeBuffer(new byte[Integer.BYTES]);
            final UnsafeBuffer val = new UnsafeBuffer(new byte[Integer.BYTES]);
            assertThatThrownBy(() -> db.put(key, val))
                .isInstanceOf(BufferMustBeDirectException.class);
          }
        });
  }
}
