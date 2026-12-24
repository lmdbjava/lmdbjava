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
import static org.lmdbjava.Env.builder;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.KeyRange.closed;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.bbNative;
import static org.lmdbjava.TestUtils.getInt;
import static org.lmdbjava.TestUtils.getNativeInt;
import static org.lmdbjava.TestUtils.getString;

import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicReference;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class DbiBuilderTest {

  private TempDir tempDir;
  private Path endFile;
  private Env env;

  @BeforeEach
  public void before() {
    tempDir = new TempDir();
    endFile = tempDir.createTempFile();
    openEnv();
  }

  @AfterEach
  public void after() {
    closeEnv();
    tempDir.cleanup();
  }

  private void openEnv() {
    env =
        builder()
            .mapSize(64, ByteUnit.MEBIBYTES)
            .maxReaders(2)
            .maxDbs(2)
            .flags(MDB_NOSUBDIR)
            .open(endFile);
  }

  private void closeEnv() {
    env.close();
  }

  @Test
  public void unnamed() {
    final Dbi dbi =
        env.dbiBuilder().unnamed().defaultComparator().flags(DbiFlags.MDB_CREATE).open();
    assertThat(dbi.name()).isNull();
    assertThat(dbi.nameAsString()).isEmpty();
    assertThat(env.dbiNames()).isEmpty();
    assertPutAndGet(dbi);
  }

  @Test
  public void unnamedAddsToPersistentFlags_empty() {
    Dbi dbi =
        env.dbiBuilder()
            .unnamed()
            .defaultComparator()
            .flags(DbiFlags.MDB_CREATE, DbiFlags.MDB_DUPSORT, DbiFlags.MDB_DUPFIXED)
            .open();

    try (Txn txn = env.txnRead()) {
      assertThat(dbi.listFlags(txn)).containsExactly(DbiFlags.MDB_DUPSORT, DbiFlags.MDB_DUPFIXED);
    }
    assertThat(env.dbiNames()).isEmpty();

    // Now close the env and re-open the empty db with different flags
    closeEnv();
    openEnv();

    // Adding MDB_INTEGERKEY allowed as db is empty
    dbi =
        env.dbiBuilder()
            .unnamed()
            .defaultComparator()
            .flags(
                DbiFlags.MDB_CREATE,
                DbiFlags.MDB_DUPSORT,
                DbiFlags.MDB_DUPFIXED,
                DbiFlags.MDB_INTEGERKEY)
            .open();

    try (Txn txn = env.txnRead()) {
      assertThat(dbi.listFlags(txn))
          .containsExactlyInAnyOrder(
              DbiFlags.MDB_DUPSORT, DbiFlags.MDB_DUPFIXED, DbiFlags.MDB_INTEGERKEY);
    }

    try (Txn txn = env.txnWrite()) {
      dbi.put(txn, bbNative(1), bb(1));
      dbi.put(txn, bbNative(256), bb(256));
      txn.commit();
    }

    final List<Integer> keys = new ArrayList<>();
    try (Txn txn = env.txnRead();
        CursorIterable iterable = dbi.iterate(txn, closed(bbNative(1), bbNative(256)))) {
      for (final CursorIterable.KeyVal entry : iterable) {
        keys.add(getNativeInt(entry.key()));
      }
    }
    assertThat(keys).containsExactly(1, 256);
  }

  @Test
  public void unnamedAddedIntegerKeyFlagUsesIntegerComparator() {
    final Dbi dbi =
        env.dbiBuilder()
            .unnamed()
            .defaultComparator()
            .flags(DbiFlags.MDB_CREATE, DbiFlags.MDB_INTEGERKEY)
            .open();

    try (Txn txn = env.txnWrite()) {
      dbi.put(txn, bbNative(1), bb(1));
      dbi.put(txn, bbNative(256), bb(256));
      txn.commit();
    }

    final List<Integer> keys = new ArrayList<>();
    try (Txn txn = env.txnRead();
        CursorIterable iterable = dbi.iterate(txn, closed(bbNative(1), bbNative(256)))) {
      for (CursorIterable.KeyVal entry : iterable) {
        keys.add(getNativeInt(entry.key()));
      }
    }
    assertThat(keys).containsExactly(1, 256);
  }

  @Test
  public void unnamedAddedFlagsArePassedToComparatorFactory() {
    final AtomicReference<DbiFlagSet> flagsSeen = new AtomicReference<>();
    env.dbiBuilder()
        .unnamed()
        .callbackComparator(
            flags -> {
              flagsSeen.set(flags);
              return ComparatorFactories.createDefault(flags);
            })
        .flags(DbiFlags.MDB_CREATE, DbiFlags.MDB_INTEGERKEY)
        .open();

    assertThat(flagsSeen.get()).containsExactly(DbiFlags.MDB_INTEGERKEY);
  }

  @Test
  public void unnamedAddsToPersistentFlags_empty_notSuperset() {
    final DbiFlagSet initialFlagSet =
        DbiFlagSet.of(
            DbiFlags.MDB_CREATE,
            DbiFlags.MDB_DUPSORT,
            DbiFlags.MDB_DUPFIXED,
            DbiFlags.MDB_INTEGERKEY);
    final DbiFlagSet expectedStoredFlagSet =
        DbiFlagSet.of(DbiFlags.MDB_DUPSORT, DbiFlags.MDB_DUPFIXED, DbiFlags.MDB_INTEGERKEY);
    Dbi dbi = env.dbiBuilder().unnamed().defaultComparator().flags(initialFlagSet).open();

    try (Txn txn = env.txnRead()) {
      assertThat(dbi.listFlags(txn))
          .containsExactlyInAnyOrderElementsOf(expectedStoredFlagSet.flags());
    }
    assertThat(env.dbiNames()).isEmpty();

    // Now close the env and re-open the empty db with different flags
    closeEnv();
    openEnv();

    // Fewer flags than persisted, so not allowed
    Assertions.assertThatThrownBy(
            () -> {
              env.dbiBuilder()
                  .unnamed()
                  .defaultComparator()
                  .flags(DbiFlags.MDB_CREATE, DbiFlags.MDB_DUPSORT)
                  .open();
            })
        .hasMessageContaining("flags")
        .isInstanceOfSatisfying(
            Dbi.FlagMismatchException.class,
            e -> {
              final DbiFlagSet storedFlags = e.getStoredFlags();
              Assertions.assertThat(storedFlags.flags())
                  .containsExactlyInAnyOrderElementsOf(expectedStoredFlagSet.flags());
            });
  }

  @Test
  public void unnamedAddsToPersistentFlags_notEmpty_sameFlags() {
    Dbi dbi1 =
        env.dbiBuilder()
            .unnamed()
            .defaultComparator()
            .flags(DbiFlags.MDB_CREATE, DbiFlags.MDB_DUPSORT, DbiFlags.MDB_DUPFIXED)
            .open();

    env.write(
        writeTxn -> {
          assertThat(dbi1.listFlags(writeTxn))
              .containsExactlyInAnyOrder(DbiFlags.MDB_DUPSORT, DbiFlags.MDB_DUPFIXED);
          dbi1.put(writeTxn, bb("abc"), bb("def"));
          writeTxn.commit();
        });
    assertThat(env.dbiNames()).isNotEmpty();

    // Now close the env and re-open the empty db with different flags
    closeEnv();
    openEnv();

    // Same flags as persisted, so all good
    final Dbi dbi2 =
        env.dbiBuilder()
            .unnamed()
            .defaultComparator()
            .flags(DbiFlags.MDB_CREATE, DbiFlags.MDB_DUPSORT, DbiFlags.MDB_DUPFIXED)
            .open();

    try (Txn txn = env.txnRead()) {
      assertThat(dbi2.listFlags(txn))
          .containsExactlyInAnyOrder(DbiFlags.MDB_DUPSORT, DbiFlags.MDB_DUPFIXED);
    }
  }

  @Test
  public void unnamedAddsToPersistentFlags_notEmpty() {
    final DbiFlagSet initialFlagSet =
        DbiFlagSet.of(DbiFlags.MDB_CREATE, DbiFlags.MDB_DUPSORT, DbiFlags.MDB_DUPFIXED);
    final DbiFlagSet expectedStoredFlagSet =
        DbiFlagSet.of(DbiFlags.MDB_DUPSORT, DbiFlags.MDB_DUPFIXED);
    final Dbi dbi1 = env.dbiBuilder().unnamed().defaultComparator().flags(initialFlagSet).open();

    env.write(
        writeTxn -> {
          assertThat(dbi1.listFlags(writeTxn))
              .containsExactlyInAnyOrderElementsOf(expectedStoredFlagSet.flags());
          dbi1.put(writeTxn, bb("abc"), bb("def"));
          writeTxn.commit();
        });
    assertThat(env.dbiNames()).isNotEmpty();

    // Now close the env and re-open the empty db with different flags
    closeEnv();
    openEnv();

    // Adding MDB_INTEGERKEY not allowed as db is non-empty
    Assertions.assertThatThrownBy(
            () -> {
              env.dbiBuilder()
                  .unnamed()
                  .defaultComparator()
                  .flags(
                      DbiFlags.MDB_CREATE,
                      DbiFlags.MDB_DUPSORT,
                      DbiFlags.MDB_DUPFIXED,
                      DbiFlags.MDB_INTEGERKEY)
                  .open();
            })
        .hasMessageContaining("flags")
        .isInstanceOfSatisfying(
            Dbi.FlagMismatchException.class,
            e -> {
              final DbiFlagSet storedFlags = e.getStoredFlags();
              Assertions.assertThat(storedFlags.flags())
                  .containsExactlyInAnyOrderElementsOf(expectedStoredFlagSet.flags());
            });
  }

  @Test
  public void named() {
    final Dbi dbi =
        env.dbiBuilder().name("foo").defaultComparator().flags(DbiFlags.MDB_CREATE).open();

    assertPutAndGet(dbi);

    assertThat(env.dbiNames()).hasSize(1);
    assertThat(new String(env.dbiNames().get(0), StandardCharsets.UTF_8)).isEqualTo("foo");
    assertThat(dbi.nameAsString()).isEqualTo("foo");
    assertThat(dbi.nameAsString(StandardCharsets.UTF_8)).isEqualTo("foo");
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

    assertThat(env.dbiNames()).hasSize(1);
    assertThat(new String(env.dbiNames().get(0), StandardCharsets.US_ASCII)).isEqualTo("foo");
    assertThat(dbi.nameAsString()).isEqualTo("foo");
    assertThat(dbi.nameAsString(StandardCharsets.US_ASCII)).isEqualTo("foo");
  }

  @Test
  public void namedExistingWithDifferentPersistentFlags() {
    final DbiFlagSet initialFlagSet = DbiFlagSet.of(DbiFlags.MDB_CREATE, DbiFlags.MDB_DUPSORT);
    final DbiFlagSet expectedStoredFlagSet = DbiFlagSet.of(DbiFlags.MDB_DUPSORT);
    env.dbiBuilder().name("foo").defaultComparator().flags(initialFlagSet).open();

    closeEnv();
    openEnv();

    Assertions.assertThatThrownBy(
            () ->
                env.dbiBuilder()
                    .name("foo")
                    .defaultComparator()
                    .flags(DbiFlags.MDB_CREATE, DbiFlags.MDB_INTEGERKEY)
                    .open())
        .hasMessageContaining("flags")
        .isInstanceOfSatisfying(
            Dbi.FlagMismatchException.class,
            e -> {
              final DbiFlagSet storedFlags = e.getStoredFlags();
              Assertions.assertThat(storedFlags.flags())
                  .containsExactlyInAnyOrderElementsOf(expectedStoredFlagSet.flags());
            });
  }

  @Test
  public void namedExistingWithSamePersistentFlags() {
    Dbi dbi =
        env.dbiBuilder()
            .name("foo")
            .defaultComparator()
            .flags(DbiFlags.MDB_CREATE, DbiFlags.MDB_INTEGERKEY)
            .open();

    final DbiFlagSet dbiFlags1 = env.readValue(dbi::listFlags);

    closeEnv();
    openEnv();

    dbi =
        env.dbiBuilder()
            .name("foo")
            .defaultComparator()
            .flags(DbiFlags.MDB_CREATE, DbiFlags.MDB_INTEGERKEY)
            .open();

    final DbiFlagSet dbiFlags2 = env.readValue(dbi::listFlags);

    assertThat(dbiFlags1.flags()).containsExactlyInAnyOrderElementsOf(dbiFlags2.flags());
  }

  @Test
  public void nativeComparator() {
    final Dbi dbi =
        env.dbiBuilder().name("foo").nativeComparator().flags(DbiFlags.MDB_CREATE).open();

    assertPutAndGet(dbi);
    assertThat(env.dbiNames()).hasSize(1);
  }

  @Test
  public void iterationComparator() {
    final Dbi dbiDefault =
        env.dbiBuilder().name("default").defaultComparator().flags(DbiFlags.MDB_CREATE).open();
    final Dbi dbiCustom =
        env.dbiBuilder()
            .name("iterator")
            .iteratorComparator(ComparatorFactories.lexicographicWithMismatchKeyComparatorFactory())
            .flags(DbiFlags.MDB_CREATE)
            .open();

    final Random random = new Random(29384234L);
    env.write(
        txn -> {
          for (int i = 0; i < 1000; i++) {
            final String key = Long.toString(random.nextLong());
            dbiDefault.put(txn, bb(key), bb(key));
            dbiCustom.put(txn, bb(key), bb(key));
          }
          txn.commit();
        });
    final List<String> keysDefault = new ArrayList<>();
    final List<String> keysCustom = new ArrayList<>();

    env.read(
        txn -> {
          try (CursorIterable cursorIterable = dbiDefault.iterate(txn)) {
            final Iterator<CursorIterable.KeyVal> iterator = cursorIterable.iterator();
            iterator.forEachRemaining(
                keyVal -> {
                  keysDefault.add(getString(keyVal.key()));
                });
          }
          try (CursorIterable cursorIterable = dbiCustom.iterate(txn)) {
            final Iterator<CursorIterable.KeyVal> iterator = cursorIterable.iterator();
            iterator.forEachRemaining(
                keyVal -> {
                  keysCustom.add(getString(keyVal.key()));
                });
          }
        });

    Assertions.assertThat(keysDefault).isEqualTo(keysCustom);
  }

  @Test
  public void callback() {
    final Comparator<MemorySegment> proxyOptimal = KeyComparators.DEFAULT_LEXICOGRAPHIC;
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

    final Dbi dbi =
        env.dbiBuilder()
            .name("foo")
            .callbackComparator(ComparatorFactories.fromComparator(comparator))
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
            iterator.forEachRemaining(
                keyVal -> {
                  keys.add(getString(keyVal.key()));
                });
          }
        });
    assertThat(keys).containsExactly("fox", "deer", "badger", "rabbit");
  }

  @Test
  public void heldStageKeepsItsName() {
    final DbiBuilder builder = env.dbiBuilder();
    final DbiBuilder.Stage3 one =
        builder.name("one").defaultComparator().flags(DbiFlags.MDB_CREATE);
    final DbiBuilder.Stage3 two =
        builder.name("two").defaultComparator().flags(DbiFlags.MDB_CREATE);
    assertThat(one.open().nameAsString()).isEqualTo("one");
    assertThat(two.open().nameAsString()).isEqualTo("two");
  }

  @Test
  public void heldStageKeepsItsComparator() {
    final DbiBuilder.Stage2 stage2 = env.dbiBuilder().name("foo");
    final DbiBuilder.Stage3 lmdbOrder = stage2.defaultComparator();
    final Comparator<MemorySegment> reverseComparator =
        KeyComparators.DEFAULT_LEXICOGRAPHIC.reversed();
    stage2.callbackComparator(ComparatorFactories.fromComparator(reverseComparator));
    final Dbi dbi = lmdbOrder.flags(DbiFlags.MDB_CREATE).open();

    TestUtils.doWithWriteTxn(
        env,
        txn -> {
          dbi.put(txn, bb("a"), bb("val_1"));
          dbi.put(txn, bb("b"), bb("val_2"));
          txn.commit();
        });

    final List<String> keys = new ArrayList<>();
    TestUtils.doWithReadTxn(
        env,
        txn -> {
          try (CursorIterable cursorIterable = dbi.iterate(txn)) {
            cursorIterable.iterator().forEachRemaining(keyVal -> keys.add(getString(keyVal.key())));
          }
        });
    assertThat(keys).containsExactly("a", "b");
  }

  @Test
  public void flags() {
    final Dbi dbi =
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

  private void assertPutAndGet(Dbi dbi) {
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
