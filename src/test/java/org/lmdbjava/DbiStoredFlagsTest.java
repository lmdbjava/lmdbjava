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

import static java.nio.ByteBuffer.allocateDirect;
import static java.nio.ByteOrder.BIG_ENDIAN;
import static java.nio.ByteOrder.nativeOrder;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava.ByteArrayProxy.PROXY_BA;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava.DbiFlags.MDB_INTEGERDUP;
import static org.lmdbjava.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava.DbiFlags.MDB_REVERSEKEY;
import static org.lmdbjava.Env.create;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Test the default comparator follows the flags stored in the database. */
public final class DbiStoredFlagsTest {

  private TempDir tempDir;
  private Env<ByteBuffer> env;
  private Env<byte[]> envBa;

  @BeforeEach
  void beforeEach() {
    tempDir = new TempDir();
    env =
        create()
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .setEnvFlags(MDB_NOSUBDIR)
            .open(tempDir.createTempFile());
    envBa =
        create(PROXY_BA)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .setEnvFlags(MDB_NOSUBDIR)
            .open(tempDir.createTempFile());
  }

  @AfterEach
  void afterEach() {
    env.close();
    envBa.close();
    tempDir.cleanup();
  }

  @Test
  void integerKeyDbReopenedWithoutFlag() {
    open(env, MDB_CREATE, MDB_INTEGERKEY);
    final Dbi<ByteBuffer> db = open(env);
    for (final int key : new int[] {1, 2, 256}) {
      db.put(nativeInt(key), nativeInt(key));
    }
    assertThat(range(env, db, nativeInt(1), nativeInt(2), DbiStoredFlagsTest::nativeInt))
        .containsExactly(1, 2);
  }

  @Test
  void integerDupDoesNotMakeIntegerKeys() {
    final Dbi<ByteBuffer> db = open(env, MDB_CREATE, MDB_DUPSORT, MDB_INTEGERDUP);
    for (final int key : new int[] {1, 256}) {
      db.put(bigEndianInt(key), nativeInt(key));
    }
    assertThat(range(env, db, bigEndianInt(1), bigEndianInt(256), b -> b.getInt(0)))
        .containsExactly(1, 256);
  }

  @Test
  void reverseKey() {
    final Dbi<ByteBuffer> db = open(env, MDB_CREATE, MDB_REVERSEKEY);
    for (final String key : new String[] {"ab", "ba"}) {
      db.put(text(key), text(key));
    }
    assertThat(range(env, db, text("ba"), text("ab"), DbiStoredFlagsTest::text))
        .containsExactly("ba", "ab");
  }

  @Test
  void integerKeyByteArray() {
    final Dbi<byte[]> db = open(envBa, MDB_CREATE, MDB_INTEGERKEY);
    for (final int key : new int[] {1, 2, 256}) {
      db.put(array(nativeInt(key)), array(nativeInt(key)));
    }
    assertThat(
            range(
                envBa,
                db,
                array(nativeInt(1)),
                array(nativeInt(2)),
                b -> ByteBuffer.wrap(b).order(nativeOrder()).getInt()))
        .containsExactly(1, 2);
  }

  private static <T> Dbi<T> open(final Env<T> env, final DbiFlags... flags) {
    return env.createDbi().setDbName("db").withDefaultComparator().setDbiFlags(flags).open();
  }

  private static <T, R> List<R> range(
      final Env<T> env, final Dbi<T> db, final T start, final T stop, final Function<T, R> key) {
    final List<R> keys = new ArrayList<>();
    try (Txn<T> txn = env.txnRead();
        CursorIterable<T> it = db.iterate(txn, KeyRange.closed(start, stop))) {
      for (final CursorIterable.KeyVal<T> kv : it) {
        keys.add(key.apply(kv.key()));
      }
    }
    return keys;
  }

  private static ByteBuffer nativeInt(final int value) {
    final ByteBuffer b = allocateDirect(Integer.BYTES).order(nativeOrder());
    b.putInt(0, value);
    return b;
  }

  private static int nativeInt(final ByteBuffer buffer) {
    return buffer.duplicate().order(nativeOrder()).getInt(0);
  }

  private static ByteBuffer bigEndianInt(final int value) {
    final ByteBuffer b = allocateDirect(Integer.BYTES).order(BIG_ENDIAN);
    b.putInt(0, value);
    return b;
  }

  private static ByteBuffer text(final String value) {
    final byte[] bytes = value.getBytes(UTF_8);
    final ByteBuffer b = allocateDirect(bytes.length);
    b.put(bytes).flip();
    return b;
  }

  private static String text(final ByteBuffer buffer) {
    final byte[] bytes = new byte[buffer.remaining()];
    buffer.duplicate().get(bytes);
    return new String(bytes, UTF_8);
  }

  private static byte[] array(final ByteBuffer buffer) {
    final byte[] bytes = new byte[buffer.remaining()];
    buffer.duplicate().get(bytes);
    return bytes;
  }
}
