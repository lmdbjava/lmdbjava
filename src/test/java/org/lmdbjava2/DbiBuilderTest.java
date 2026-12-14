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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava2.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava2.TestUtils.bb;
import static org.lmdbjava2.TestUtils.getInt;
import static org.lmdbjava2.TestUtils.getString;

import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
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
        Env.builder()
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
    final Dbi dbi =
        env.dbiBuilder().unnamed().defaultComparator().flags(DbiFlags.MDB_CREATE).open();
    assertThat(dbi.getName()).isNull();
    assertThat(dbi.getNameAsString()).isEmpty();
    assertThat(env.getDbiNames()).isEmpty();
    assertPutAndGet(dbi);
  }

  @Test
  public void named() {
    final Dbi dbi =
        env.dbiBuilder().name("foo").defaultComparator().flags(DbiFlags.MDB_CREATE).open();

    assertPutAndGet(dbi);

    assertThat(env.getDbiNames()).hasSize(1);
    assertThat(new String(env.getDbiNames().get(0), StandardCharsets.UTF_8)).isEqualTo("foo");
    assertThat(dbi.getNameAsString()).isEqualTo("foo");
    assertThat(dbi.getNameAsString(StandardCharsets.UTF_8)).isEqualTo("foo");
  }

  @Test
  public void named2() {
    final Dbi dbi =
        env.dbiBuilder()
            .name("foo".getBytes(StandardCharsets.US_ASCII))
            .defaultComparator()
            .flags(DbiFlags.MDB_CREATE)
            .open();

    assertPutAndGet(dbi);

    assertThat(env.getDbiNames()).hasSize(1);
    assertThat(new String(env.getDbiNames().get(0), StandardCharsets.US_ASCII)).isEqualTo("foo");
    assertThat(dbi.getNameAsString()).isEqualTo("foo");
    assertThat(dbi.getNameAsString(StandardCharsets.US_ASCII)).isEqualTo("foo");
  }

  @Test
  public void nativeComparator() {
    final Dbi dbi =
        env.dbiBuilder().name("foo").nativeComparator().flags(DbiFlags.MDB_CREATE).open();

    assertPutAndGet(dbi);
    assertThat(env.getDbiNames()).hasSize(1);
  }

  @Test
  public void callback() {
    final Comparator<MemorySegment> lexical = KeyComparators.getComparator();
    // Compare on key length, falling back to default
    final Comparator<MemorySegment> comparator =
        (o1, o2) -> {
          final int res = Long.compare(o1.byteSize(), o2.byteSize());
          if (res == 0) {
            return lexical.compare(o1, o2);
          } else {
            return res;
          }
        };

    final Dbi dbi =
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
          try (CursorIterable cursorIterable = dbi.iterate(txn)) {
            final Iterator<CursorIterable.KeyVal> iterator = cursorIterable.iterator();
            iterator.forEachRemaining(keyVal -> keys.add(getString(keyVal.key())));
          }
        });
    assertThat(keys).containsExactly("fox", "deer", "badger", "rabbit");
  }

  @Test
  public void flags() {
    final Dbi dbi =
        env.dbiBuilder()
            .name("foo")
            .defaultComparator()
            .flags(DbiFlagSet.of(DbiFlags.MDB_DUPSORT, DbiFlags.MDB_DUPFIXED)) // Replaced below
            // MDB_CREATE is not a flag LMDB stores for the database
            .flags(
                DbiFlagSet.of(
                    DbiFlags.MDB_CREATE, DbiFlags.MDB_INTEGERKEY, DbiFlags.MDB_REVERSEKEY))
            .open();

    assertPutAndGet(dbi);

    assertThat(env.getDbiNames()).hasSize(1);
    assertThat(new String(env.getDbiNames().get(0), StandardCharsets.UTF_8)).isEqualTo("foo");

    TestUtils.doWithReadTxn(
        env,
        readTxn -> {
          assertThat(dbi.listFlags(readTxn))
              .containsExactlyInAnyOrder(DbiFlags.MDB_INTEGERKEY, DbiFlags.MDB_REVERSEKEY);
        });
  }

  @Test
  public void eachStageKeepsItsName() {
    final DbiBuilder builder = env.dbiBuilder();
    final DbiBuilder.Stage3 stage = builder.name("foo").defaultComparator();
    builder.name("bar");
    stage.flags(DbiFlags.MDB_CREATE).open();
    assertThat(env.getDbiNames()).hasSize(1);
    assertThat(new String(env.getDbiNames().get(0), StandardCharsets.UTF_8)).isEqualTo("foo");
  }

  @Test
  public void callbackOpenedInAChildSurvivesItsParentsCommit() {
    final Comparator<MemorySegment> lexical = KeyComparators.getComparator();
    try (Txn parent = env.txnWrite()) {
      final Txn child = env.txn(parent);
      env.dbiBuilder()
          .name("foo")
          .callbackComparator(ignored -> lexical)
          .flags(DbiFlags.MDB_CREATE)
          .txn(child)
          .open();
      // Commits the open child into the parent, so LMDB keeps the handle and its comparator
      parent.commit();
    }
    // A later Dbi on the database must take the callback comparator LMDB still calls
    final Dbi again = env.dbiBuilder().name("foo").defaultComparator().open();
    assertThat(again.critical()).isFalse();
  }

  @Test
  public void flagSetsRefuseNullFlags() {
    assertThatThrownBy(() -> DbiFlagSet.of(DbiFlags.MDB_CREATE, null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> DbiFlagSet.of(Arrays.asList(DbiFlags.MDB_CREATE, null)))
        .isInstanceOf(NullPointerException.class);
  }

  private void assertPutAndGet(Dbi dbi) {
    try (Txn writeTxn = env.txnWrite()) {
      dbi.put(writeTxn, bb(123), bb(123_000));
      writeTxn.commit();
    }

    try (Txn readTxn = env.txnRead()) {
      final MemorySegment byteBuffer = TestUtils.get(dbi, readTxn, bb(123));
      assertThat(byteBuffer).isNotNull();
      final int val = getInt(byteBuffer);
      assertThat(val).isEqualTo(123_000);
    }
  }
}
