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

import static java.nio.ByteOrder.BIG_ENDIAN;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava.ByteArrayProxy.PROXY_BA;
import static org.lmdbjava.ByteBufProxy.PROXY_NETTY;
import static org.lmdbjava.ByteBufferProxy.PROXY_OPTIMAL;
import static org.lmdbjava.ByteBufferProxy.PROXY_SAFE;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DirectBufferProxy.PROXY_DB;
import static org.lmdbjava.Env.create;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.TestUtils.bb;

import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import java.util.stream.Stream;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** Test callback comparators order keys and outlive the {@link Dbi} that set them. */
public final class CallbackComparatorTest {

  private static final int KEYS = 500;
  private static final int THREADS = 4;

  private static final Comparator<ByteBuffer> NATURAL =
      ByteBufferProxy.PROXY_OPTIMAL.getComparator();

  @Test
  void callbackOutlivesItsDbi() throws InterruptedException {
    try (TempDir tempDir = new TempDir();
        Env<ByteBuffer> env =
            create()
                .setMapSize(4, ByteUnit.MEBIBYTES)
                .setMaxDbs(40)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final WeakReference<Dbi<ByteBuffer>> reversed =
          new WeakReference<>(open(env, "reversed", NATURAL.reversed()));
      for (int i = 0; i < 20 && reversed.get() != null; i++) {
        System.gc();
        Thread.sleep(50);
      }
      final List<Dbi<ByteBuffer>> natural = new ArrayList<>();
      for (int i = 0; i < 30; i++) {
        System.gc();
        natural.add(open(env, "natural" + i, NATURAL));
      }

      final Dbi<ByteBuffer> again =
          env.createDbi().setDbName("reversed").withDefaultComparator().open();
      for (int i = 0; i < 200; i++) {
        again.put(bb(i), bb(i));
      }
      try (Txn<ByteBuffer> txn = env.txnRead();
          Cursor<ByteBuffer> cursor = again.openCursor(txn)) {
        assertThat(cursor.first()).isTrue();
        assertThat(cursor.key().getInt(0)).isEqualTo(199);
      }
      assertThat(natural).hasSize(30);
    }
  }

  @Test
  void getDbiNamesKeepsUnnamedCallback() {
    try (TempDir tempDir = new TempDir();
        Env<ByteBuffer> env =
            create()
                .setMapSize(4, ByteUnit.MEBIBYTES)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final Dbi<ByteBuffer> db =
          env.createDbi().withoutDbName().withCallbackComparator(f -> NATURAL.reversed()).open();
      db.put(bb(0), bb(0));
      env.getDbiNames();
      db.put(bb(1), bb(1));
      try (Txn<ByteBuffer> txn = env.txnRead();
          Cursor<ByteBuffer> cursor = db.openCursor(txn)) {
        assertThat(cursor.first()).isTrue();
        assertThat(cursor.key().getInt(0)).isEqualTo(1);
      }
    }
  }

  @Test
  void unnamedCallbackOutlivesClose() throws InterruptedException {
    try (TempDir tempDir = new TempDir();
        Env<ByteBuffer> env =
            create()
                .setMapSize(4, ByteUnit.MEBIBYTES)
                .setMaxDbs(40)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final AtomicInteger calls = new AtomicInteger();
      final Comparator<ByteBuffer> counting =
          (a, b) -> {
            calls.incrementAndGet();
            return NATURAL.compare(a, b);
          };
      final WeakReference<Dbi<ByteBuffer>> unnamed =
          new WeakReference<>(
              env.createDbi().withoutDbName().withCallbackComparator(f -> counting).open());
      for (int i = 0; i < 20; i++) {
        open(env, "named" + i, NATURAL);
      }
      unnamed.get().close();
      for (int i = 0; i < 20 && unnamed.get() != null; i++) {
        System.gc();
        Thread.sleep(50);
      }
      final int before = calls.get();
      open(env, "last", NATURAL);
      assertThat(calls.get()).isGreaterThan(before);
    }
  }

  private static MutableDirectBuffer mdbBigEndian(final int value) {
    final MutableDirectBuffer b = new UnsafeBuffer(ByteBuffer.allocateDirect(Integer.BYTES));
    b.putInt(0, value, ByteOrder.BIG_ENDIAN);
    return b;
  }

  static Stream<Codec<?>> codecs() {
    return Stream.of(
        new Codec<>("PROXY_OPTIMAL", PROXY_OPTIMAL, TestUtils::bb),
        new Codec<>("PROXY_SAFE", PROXY_SAFE, TestUtils::bb),
        new Codec<>("PROXY_DB", PROXY_DB, CallbackComparatorTest::mdbBigEndian),
        new Codec<>("PROXY_BA", PROXY_BA, TestUtils::ba),
        new Codec<>("PROXY_NETTY", PROXY_NETTY, TestUtils::nb));
  }

  @ParameterizedTest
  @MethodSource("codecs")
  <T> void callbackOrdersAndFindsKeysFromSeveralThreads(final Codec<T> codec) throws Exception {
    final BufferProxy<T> proxy = codec.proxy;
    try (TempDir tempDir = new TempDir();
        Env<T> env =
            create(proxy)
                .setMapSize(4, ByteUnit.MEBIBYTES)
                .setMaxDbs(1)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final Dbi<T> db =
          env.createDbi()
              .setDbName("reversed")
              .withCallbackComparator(flags -> proxy.getComparator(flags).reversed())
              .setDbiFlags(MDB_CREATE)
              .open();
      final List<Integer> shuffled = new ArrayList<>();
      for (int i = 0; i < KEYS; i++) {
        shuffled.add(i);
      }
      Collections.shuffle(shuffled);
      try (Txn<T> txn = env.txnWrite()) {
        for (final int i : shuffled) {
          db.put(txn, codec.encode.apply(i), codec.encode.apply(i));
        }
        txn.commit();
      }

      try (Txn<T> txn = env.txnRead();
          Cursor<T> cursor = db.openCursor(txn)) {
        assertThat(cursor.first()).isTrue();
        for (int i = KEYS - 1; i >= 0; i--) {
          assertThat(codec.decode(cursor.key())).isEqualTo(i);
          assertThat(cursor.next()).isEqualTo(i > 0);
        }
      }

      final ExecutorService pool = Executors.newFixedThreadPool(THREADS);
      try {
        final List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < THREADS; t++) {
          futures.add(
              pool.submit(
                  () -> {
                    for (int round = 0; round < 5; round++) {
                      try (Txn<T> txn = env.txnRead()) {
                        for (int i = 0; i < KEYS; i++) {
                          final T val = db.get(txn, codec.encode.apply(i));
                          assertThat(val).isNotNull();
                          assertThat(codec.decode(val)).isEqualTo(i);
                        }
                        assertThat(db.get(txn, codec.encode.apply(KEYS))).isNull();
                      }
                    }
                  }));
        }
        for (final Future<?> future : futures) {
          future.get();
        }
      } finally {
        pool.shutdown();
      }
    }
  }

  @Test
  void callbackByteBufferStartsBigEndian() {
    final AtomicInteger notBigEndian = new AtomicInteger();
    final Comparator<ByteBuffer> changesOrder =
        (a, b) -> {
          if (a.order() != BIG_ENDIAN || b.order() != BIG_ENDIAN) {
            notBigEndian.incrementAndGet();
          }
          final int result = NATURAL.compare(a, b);
          a.order(LITTLE_ENDIAN);
          b.order(LITTLE_ENDIAN);
          return result;
        };
    try (TempDir tempDir = new TempDir();
        Env<ByteBuffer> env =
            create()
                .setMapSize(4, ByteUnit.MEBIBYTES)
                .setMaxDbs(1)
                .setEnvFlags(MDB_NOSUBDIR)
                .open(tempDir.createTempFile())) {
      final Dbi<ByteBuffer> db = open(env, "order", changesOrder);
      for (int i = 0; i < 100; i++) {
        db.put(bb(i), bb(i));
      }
      try (Txn<ByteBuffer> txn = env.txnRead()) {
        assertThat(db.get(txn, bb(42)).getInt(0)).isEqualTo(42);
      }
      assertThat(notBigEndian).hasValue(0);
    }
  }

  /** Creates keys for a proxy and reads them back. */
  static final class Codec<T> {

    final String name;
    final BufferProxy<T> proxy;
    final IntFunction<T> encode;

    Codec(final String name, final BufferProxy<T> proxy, final IntFunction<T> encode) {
      this.name = name;
      this.proxy = proxy;
      this.encode = encode;
    }

    int decode(final T buffer) {
      return ByteBuffer.wrap(proxy.getBytes(buffer)).getInt();
    }

    @Override
    public String toString() {
      return name;
    }
  }

  private static Dbi<ByteBuffer> open(
      final Env<ByteBuffer> env, final String name, final Comparator<ByteBuffer> comparator) {
    return env.createDbi()
        .setDbName(name)
        .withCallbackComparator(flags -> comparator)
        .setDbiFlags(MDB_CREATE)
        .open();
  }
}
