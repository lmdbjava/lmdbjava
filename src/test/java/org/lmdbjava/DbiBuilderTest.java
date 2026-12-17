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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava.Env.builder;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.getInt;
import static org.lmdbjava.TestUtils.getString;

import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class DbiBuilderTest {

  private TempDir tempDir;
  private Env env;

  @BeforeEach
  public void before() {
    tempDir = new TempDir();
    env =
        builder()
            .mapSize(64, ByteUnit.MEBIBYTES)
            .maxReaders(2)
            .maxDbs(2)
            .flags(MDB_NOSUBDIR)
            .open(tempDir.createTempFile());
  }

  @AfterEach
  public void after() {
    env.close();
    tempDir.cleanup();
  }

  @Test
  public void unnamed() {
    final MemorySegmentDbi dbi =
        env.dbiBuilder().unnamed().defaultComparator().flags(DbiFlags.MDB_CREATE).open();
    assertThat(dbi.name()).isNull();
    assertThat(dbi.nameAsString()).isEmpty();
    assertThat(env.dbiNames()).isEmpty();
    assertPutAndGet(dbi);
  }

  @Test
  public void named() {
    final MemorySegmentDbi dbi =
        env.dbiBuilder().name("foo").defaultComparator().flags(DbiFlags.MDB_CREATE).open();

    assertPutAndGet(dbi);

    assertThat(env.dbiNames()).hasSize(1);
    assertThat(new String(env.dbiNames().get(0), StandardCharsets.UTF_8)).isEqualTo("foo");
    assertThat(dbi.nameAsString()).isEqualTo("foo");
    assertThat(dbi.nameAsString(StandardCharsets.UTF_8)).isEqualTo("foo");
  }

  @Test
  public void named2() {
    final MemorySegmentDbi dbi =
        env.dbiBuilder()
            .name("foo".getBytes(StandardCharsets.US_ASCII))
            .defaultComparator()
            .flags(DbiFlags.MDB_CREATE)
            .open();

    assertPutAndGet(dbi);

    assertThat(env.dbiNames()).hasSize(1);
    assertThat(new String(env.dbiNames().get(0), StandardCharsets.US_ASCII)).isEqualTo("foo");
    assertThat(dbi.nameAsString()).isEqualTo("foo");
    assertThat(dbi.nameAsString(StandardCharsets.US_ASCII)).isEqualTo("foo");
  }

  @Test
  public void nativeComparator() {
    final MemorySegmentDbi dbi =
        env.dbiBuilder().name("foo").nativeComparator().flags(DbiFlags.MDB_CREATE).open();

    assertPutAndGet(dbi);
    assertThat(env.dbiNames()).hasSize(1);
  }

  @Test
  public void callback() {
    final Comparator<MemorySegment> proxyOptimal = KeyComparators.lexicographic();
    // Compare on key length, falling back to default
    final Comparator<MemorySegment> comparator =
        (o1, o2) -> {
          final int res = Long.compare(o1.byteSize(), o2.byteSize());
          if (res == 0) {
            return proxyOptimal.compare(o1, o2);
          } else {
            return res;
          }
        };

    final MemorySegmentDbi dbi =
        env.dbiBuilder()
            .name("foo")
            .callbackComparator(ignored -> comparator)
            .flags(DbiFlags.MDB_CREATE)
            .open();

    TestUtils.doWithWriteTxn(
        env,
        txn -> {
          dbi.put(txn, bb("fox"), bb("val_1"));
          dbi.put(txn, bb("rabbit"), bb("val_2"));
          dbi.put(txn, bb("deer"), bb("val_3"));
          dbi.put(txn, bb("badger"), bb("val_4"));
          txn.commit();
        });

    final List<String> keys = new ArrayList<>();
    TestUtils.doWithReadTxn(
        env,
        txn -> {
          try (MemorySegmentCursorIterable cursorIterable = dbi.iterate(txn)) {
            final Iterator<MemorySegmentKeyVal> iterator = cursorIterable.iterator();
            iterator.forEachRemaining(
                keyVal -> {
                  keys.add(getString(keyVal.key()));
                });
          }
        });
    assertThat(keys).containsExactly("fox", "deer", "badger", "rabbit");
  }

  @Test
  public void flags() {
    final MemorySegmentDbi dbi =
        env.dbiBuilder()
            .name("foo")
            .defaultComparator()
            .flags(DbiFlags.MDB_DUPSORT, DbiFlags.MDB_DUPFIXED) // Will get overwritten
            .flags() // clear them
            .flags(DbiFlagSet.of(Collections.singletonList(DbiFlags.MDB_INTEGERDUP)))
            .flags() // clear them
            .flags(DbiFlags.MDB_CREATE, DbiFlags.MDB_INTEGERKEY, DbiFlags.MDB_REVERSEKEY)
            .open();

    assertPutAndGet(dbi);

    assertThat(env.dbiNames()).hasSize(1);
    assertThat(new String(env.dbiNames().get(0), StandardCharsets.UTF_8)).isEqualTo("foo");

    TestUtils.doWithReadTxn(
        env,
        readTxn -> {
          assertThat(dbi.listFlags(readTxn))
              .containsExactlyInAnyOrder(DbiFlags.MDB_INTEGERKEY, DbiFlags.MDB_REVERSEKEY);
        });
  }

  @Test
  public void longKeysDefaultComparator() {
    final LongDbi dbi =
        env.dbiBuilder()
            .name("longs")
            .longKeys()
            .defaultComparator()
            .flags(DbiFlags.MDB_CREATE)
            .open();

    try (Txn txn = env.txnWrite()) {
      dbi.put(txn, 42L, bb("forty two"));
      txn.commit();
    }
    try (Txn txn = env.txnRead()) {
      assertThat(getString(dbi.get(txn, 42L))).isEqualTo("forty two");
      assertThat(dbi.listFlags(txn)).contains(DbiFlags.MDB_INTEGERKEY);
    }
  }

  @Test
  public void longKeysNativeComparator() {
    final LongDbi dbi =
        env.dbiBuilder()
            .name("longs")
            .longKeys()
            .nativeComparator()
            .flags(DbiFlags.MDB_CREATE)
            .open();

    try (Txn txn = env.txnWrite()) {
      dbi.put(txn, 42L, bb("forty two"));
      txn.commit();
    }
    try (Txn txn = env.txnRead()) {
      assertThat(getString(dbi.get(txn, 42L))).isEqualTo("forty two");
    }
  }

  @Test
  public void longKeysRejectsIntegerKeyFlag() {
    assertThatThrownBy(
            () ->
                env.dbiBuilder()
                    .name("longs")
                    .longKeys()
                    .defaultComparator()
                    .flags(DbiFlags.MDB_CREATE, DbiFlags.MDB_INTEGERKEY))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void longKeysRejectsReverseKeyFlag() {
    assertThatThrownBy(
            () ->
                env.dbiBuilder()
                    .name("longs")
                    .longKeys()
                    .defaultComparator()
                    .flags(DbiFlags.MDB_CREATE, DbiFlags.MDB_REVERSEKEY))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void intKeysDefaultComparator() {
    final IntDbi dbi =
        env.dbiBuilder()
            .name("ints")
            .intKeys()
            .defaultComparator()
            .flags(DbiFlags.MDB_CREATE)
            .open();

    try (Txn txn = env.txnWrite()) {
      dbi.put(txn, 42, bb("forty two"));
      txn.commit();
    }
    try (Txn txn = env.txnRead()) {
      assertThat(getString(dbi.get(txn, 42))).isEqualTo("forty two");
      assertThat(dbi.listFlags(txn)).contains(DbiFlags.MDB_INTEGERKEY);
    }
  }

  @Test
  public void intKeysNativeComparator() {
    final IntDbi dbi =
        env.dbiBuilder()
            .name("ints")
            .intKeys()
            .nativeComparator()
            .flags(DbiFlags.MDB_CREATE)
            .open();

    try (Txn txn = env.txnWrite()) {
      dbi.put(txn, 42, bb("forty two"));
      txn.commit();
    }
    try (Txn txn = env.txnRead()) {
      assertThat(getString(dbi.get(txn, 42))).isEqualTo("forty two");
    }
  }

  @Test
  public void intKeysRejectsIntegerKeyFlag() {
    assertThatThrownBy(
            () ->
                env.dbiBuilder()
                    .name("ints")
                    .intKeys()
                    .defaultComparator()
                    .flags(DbiFlags.MDB_CREATE, DbiFlags.MDB_INTEGERKEY))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void intKeysRejectsReverseKeyFlag() {
    assertThatThrownBy(
            () ->
                env.dbiBuilder()
                    .name("ints")
                    .intKeys()
                    .defaultComparator()
                    .flags(DbiFlags.MDB_CREATE, DbiFlags.MDB_REVERSEKEY))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private void assertPutAndGet(MemorySegmentDbi dbi) {
    try (Txn writeTxn = env.txnWrite()) {
      dbi.put(writeTxn, bb(123), bb(123_000));
      writeTxn.commit();
    }

    try (Txn readTxn = env.txnRead()) {
      final MemorySegment segment = dbi.get(readTxn, bb(123));
      assertThat(segment).isNotNull();
      final int val = getInt(segment);
      assertThat(val).isEqualTo(123_000);
    }
  }
}
