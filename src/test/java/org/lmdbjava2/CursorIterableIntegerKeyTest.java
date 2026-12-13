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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.util.Arrays.asList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;
import static org.lmdbjava2.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava2.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava2.KeyRange.all;
import static org.lmdbjava2.KeyRange.allBackward;
import static org.lmdbjava2.KeyRange.atLeast;
import static org.lmdbjava2.KeyRange.atLeastBackward;
import static org.lmdbjava2.KeyRange.atMost;
import static org.lmdbjava2.KeyRange.atMostBackward;
import static org.lmdbjava2.KeyRange.closed;
import static org.lmdbjava2.KeyRange.closedBackward;
import static org.lmdbjava2.KeyRange.closedOpen;
import static org.lmdbjava2.KeyRange.closedOpenBackward;
import static org.lmdbjava2.KeyRange.greaterThan;
import static org.lmdbjava2.KeyRange.greaterThanBackward;
import static org.lmdbjava2.KeyRange.lessThan;
import static org.lmdbjava2.KeyRange.lessThanBackward;
import static org.lmdbjava2.KeyRange.open;
import static org.lmdbjava2.KeyRange.openBackward;
import static org.lmdbjava2.KeyRange.openClosed;
import static org.lmdbjava2.KeyRange.openClosedBackward;
import static org.lmdbjava2.PutFlags.MDB_NOOVERWRITE;
import static org.lmdbjava2.TestUtils.ARENA;
import static org.lmdbjava2.TestUtils.DB_1;
import static org.lmdbjava2.TestUtils.DB_2;
import static org.lmdbjava2.TestUtils.DB_3;
import static org.lmdbjava2.TestUtils.DB_4;
import static org.lmdbjava2.TestUtils.bb;
import static org.lmdbjava2.TestUtils.bbNative;
import static org.lmdbjava2.TestUtils.getInt;
import static org.lmdbjava2.TestUtils.getNativeInt;
import static org.lmdbjava2.TestUtils.getNativeIntOrLong;
import static org.lmdbjava2.TestUtils.getNativeLong;
import static org.lmdbjava2.TestUtils.getString;

import com.google.common.primitives.UnsignedBytes;
import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.ArgumentsProvider;
import org.junit.jupiter.params.provider.ArgumentsSource;
import org.junit.jupiter.params.support.ParameterDeclarations;
import org.lmdbjava2.CursorIterable.KeyVal;

/**
 * Test {@link CursorIterable} using {@link DbiFlags#MDB_INTEGERKEY} to ensure that comparators work
 * with native order integer keys.
 */
@ParameterizedClass(name = "{index}: dbi: {0}")
@ArgumentsSource(CursorIterableIntegerKeyTest.MyArgumentProvider.class)
public final class CursorIterableIntegerKeyTest {

  private static final DbiFlagSet DBI_FLAGS = DbiFlagSet.of(MDB_CREATE, MDB_INTEGERKEY);

  private TempDir tempDir;
  private Env env;
  private Deque<Integer> list;

  @Parameter public DbiFactory dbiFactory;

  @BeforeEach
  public void before() throws IOException {
    tempDir = new TempDir();
    env =
        Env.create(ARENA)
            .setMapSize(256, ByteUnit.KIBIBYTES)
            .setMaxReaders(1)
            .setMaxDbs(3)
            .setEnvFlags(MDB_NOSUBDIR)
            .open(tempDir.createTempFile());

    populateTestDataList();
  }

  @AfterEach
  public void after() {
    env.close();
    tempDir.cleanup();
  }

  @Test
  public void testNumericOrderLong() {
    final Dbi dbi = dbiFactory.factory.apply(env);

    try (Txn txn = env.txnWrite()) {
      final Cursor c = dbi.openCursor(txn);
      long i = 1;
      while (true) {
        //        System.out.println("putting " + i);
        c.put(bbNative(i), bb(i + "-long"));
        final long i2 = i * 10;
        if (i2 < i) {
          // Overflowed
          break;
        }
        i = i2;
      }
      txn.commit();
    }

    final List<Map.Entry<Long, String>> entries = new ArrayList<>();
    try (Txn txn = env.txnRead()) {
      try (CursorIterable iterable = dbi.iterate(txn)) {
        for (KeyVal keyVal : iterable) {
          assertThat(keyVal.key().byteSize()).isEqualTo(Long.BYTES);
          final String val = getString(keyVal.val());
          final long key = getNativeLong(keyVal.key());
          entries.add(new AbstractMap.SimpleEntry<>(key, val));
          //          System.out.println(val);
        }
      }
    }

    final List<Long> dbKeys = entries.stream().map(Map.Entry::getKey).collect(Collectors.toList());
    final List<Long> dbKeysSorted =
        entries.stream().map(Map.Entry::getKey).sorted().collect(Collectors.toList());
    for (int i = 0; i < dbKeys.size(); i++) {
      final long dbKey1 = dbKeys.get(i);
      final long dbKey2 = dbKeysSorted.get(i);
      assertThat(dbKey1).isEqualTo(dbKey2);
    }
  }

  @Test
  public void testNumericOrderInt() {
    final Dbi dbi = dbiFactory.factory.apply(env);

    try (Txn txn = env.txnWrite()) {
      final Cursor c = dbi.openCursor(txn);
      int i = 1;
      while (true) {
        //        System.out.println("putting " + i);
        c.put(bbNative(i), bb(i + "-int"));
        final int i2 = i * 10;
        if (i2 < i) {
          // Overflowed
          break;
        }
        i = i2;
      }
      txn.commit();
    }

    final List<Map.Entry<Integer, String>> entries = new ArrayList<>();
    try (Txn txn = env.txnRead()) {
      try (CursorIterable iterable = dbi.iterate(txn)) {
        for (KeyVal keyVal : iterable) {
          assertThat(keyVal.key().byteSize()).isEqualTo(Integer.BYTES);
          final String val = getString(keyVal.val());
          final int key = TestUtils.getNativeInt(keyVal.key());
          entries.add(new AbstractMap.SimpleEntry<>(key, val));
          //          System.out.println(val);
        }
      }
    }

    final List<Integer> dbKeys =
        entries.stream().map(Map.Entry::getKey).collect(Collectors.toList());
    final List<Integer> dbKeysSorted =
        entries.stream().map(Map.Entry::getKey).sorted().collect(Collectors.toList());
    for (int i = 0; i < dbKeys.size(); i++) {
      final long dbKey1 = dbKeys.get(i);
      final long dbKey2 = dbKeysSorted.get(i);
      assertThat(dbKey1).isEqualTo(dbKey2);
    }
  }

  @Test
  public void testIntegerKeyKeySize() {
    final Dbi db = dbiFactory.factory.apply(env);
    long maxIntAsLong = Integer.MAX_VALUE;

    try (Txn txn = env.txnWrite()) {
      //      System.out.println("Flags: " + db.listFlags(txn));
      int val = 0;
      db.put(txn, bbNative(0L), bb("val_" + ++val));
      db.put(txn, bbNative(10L), bb("val_" + ++val));
      db.put(txn, bbNative(maxIntAsLong - 1_111_111_111), bb("val_" + ++val));
      db.put(txn, bbNative(maxIntAsLong - 111_111_111), bb("val_" + ++val));
      db.put(txn, bbNative(maxIntAsLong - 111_111), bb("val_" + ++val));
      db.put(txn, bbNative(maxIntAsLong - 111), bb("val_" + ++val));
      db.put(txn, bbNative(maxIntAsLong + 111), bb("val_" + ++val));
      db.put(txn, bbNative(maxIntAsLong + 111_111), bb("val_" + ++val));
      db.put(txn, bbNative(maxIntAsLong + 111_111_111), bb("val_" + ++val));
      db.put(txn, bbNative(maxIntAsLong + 1_111_111_111), bb("val_" + ++val));
      db.put(txn, bbNative(Long.MAX_VALUE), bb("val_" + ++val));
      txn.commit();
    }
    //    try (Txn txn = env.txnRead()) {
    //      try (CursorIterable iterable = db.iterate(txn)) {
    //        for (KeyVal keyVal : iterable) {
    //          final String val = getString(keyVal.val());
    //          final long key = getNativeLong(keyVal.key());
    //          final int remaining = keyVal.key().byteSize();
    //          System.out.println("key: " + key + ", val: " + val + ", remaining: " + remaining);
    //        }
    //      }
    //    }
  }

  @Test
  public void allBackwardTest() {
    verify(allBackward(), 8, 6, 4, 2);
  }

  @Test
  public void allTest() {
    verify(all(), 2, 4, 6, 8);
  }

  @Test
  public void atLeastBackwardTest() {
    verify(atLeastBackward(bbNative(5)), 4, 2);
    verify(atLeastBackward(bbNative(6)), 6, 4, 2);
    verify(atLeastBackward(bbNative(9)), 8, 6, 4, 2);
  }

  @Test
  public void atLeastTest() {
    verify(atLeast(bbNative(5)), 6, 8);
    verify(atLeast(bbNative(6)), 6, 8);
  }

  @Test
  public void atMostBackwardTest() {
    verify(atMostBackward(bbNative(5)), 8, 6);
    verify(atMostBackward(bbNative(6)), 8, 6);
  }

  @Test
  public void atMostTest() {
    verify(atMost(bbNative(5)), 2, 4);
    verify(atMost(bbNative(6)), 2, 4, 6);
  }

  private void populateTestDataList() {
    list = new LinkedList<>();
    list.addAll(asList(2, 3, 4, 5, 6, 7, 8, 9));
  }

  private void populateDatabase(final Dbi dbi) {
    try (Txn txn = env.txnWrite()) {
      final Cursor c = dbi.openCursor(txn);
      c.put(bbNative(2), bb(3), MDB_NOOVERWRITE);
      c.put(bbNative(4), bb(5));
      c.put(bbNative(6), bb(7));
      c.put(bbNative(8), bb(9));
      txn.commit();
    }
  }

  @Test
  public void closedBackwardTest() {
    verify(closedBackward(bbNative(7), bbNative(3)), 6, 4);
    verify(closedBackward(bbNative(6), bbNative(2)), 6, 4, 2);
    verify(closedBackward(bbNative(9), bbNative(3)), 8, 6, 4);
  }

  @Test
  public void closedOpenBackwardTest() {
    verify(closedOpenBackward(bbNative(8), bbNative(3)), 8, 6, 4);
    verify(closedOpenBackward(bbNative(7), bbNative(2)), 6, 4);
    verify(closedOpenBackward(bbNative(9), bbNative(3)), 8, 6, 4);
  }

  @Test
  public void closedOpenTest() {
    verify(closedOpen(bbNative(3), bbNative(8)), 4, 6);
    verify(closedOpen(bbNative(2), bbNative(6)), 2, 4);
  }

  @Test
  public void closedTest() {
    verify(closed(bbNative(3), bbNative(7)), 4, 6);
    verify(closed(bbNative(2), bbNative(6)), 2, 4, 6);
    verify(closed(bbNative(1), bbNative(7)), 2, 4, 6);
  }

  @Test
  public void greaterThanBackwardTest() {
    verify(greaterThanBackward(bbNative(6)), 4, 2);
    verify(greaterThanBackward(bbNative(7)), 6, 4, 2);
    verify(greaterThanBackward(bbNative(9)), 8, 6, 4, 2);
  }

  @Test
  public void greaterThanTest() {
    verify(greaterThan(bbNative(4)), 6, 8);
    verify(greaterThan(bbNative(3)), 4, 6, 8);
  }

  public void iterableOnlyReturnedOnce() {
    Assertions.assertThatThrownBy(
            () -> {
              final Dbi db = getDb();
              try (Txn txn = env.txnRead();
                  CursorIterable c = db.iterate(txn)) {
                c.iterator(); // ok
                c.iterator(); // fails
              }
            })
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  public void iterate() {
    populateTestDataList();
    final Dbi db = getDb();
    try (Txn txn = env.txnRead();
        CursorIterable c = db.iterate(txn)) {

      for (final KeyVal kv : c) {
        assertThat(getNativeInt(kv.key())).isEqualTo(list.pollFirst());
        assertThat(getInt(kv.val())).isEqualTo(list.pollFirst());
      }
    }
  }

  public void iteratorOnlyReturnedOnce() {
    Assertions.assertThatThrownBy(
            () -> {
              final Dbi db = getDb();
              try (Txn txn = env.txnRead();
                  CursorIterable c = db.iterate(txn)) {
                c.iterator(); // ok
                c.iterator(); // fails
              }
            })
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  public void lessThanBackwardTest() {
    verify(lessThanBackward(bbNative(5)), 8, 6);
    verify(lessThanBackward(bbNative(2)), 8, 6, 4);
  }

  @Test
  public void lessThanTest() {
    verify(lessThan(bbNative(5)), 2, 4);
    verify(lessThan(bbNative(8)), 2, 4, 6);
  }

  public void nextThrowsNoSuchElementExceptionIfNoMoreElements() {
    Assertions.assertThatThrownBy(
            () -> {
              populateTestDataList();
              final Dbi db = getDb();
              try (Txn txn = env.txnRead();
                  CursorIterable c = db.iterate(txn)) {
                final Iterator<KeyVal> i = c.iterator();
                while (i.hasNext()) {
                  final KeyVal kv = i.next();
                  assertThat(getNativeInt(kv.key())).isEqualTo(list.pollFirst());
                  assertThat(getInt(kv.val())).isEqualTo(list.pollFirst());
                }
                assertThat(i.hasNext()).isEqualTo(false);
                i.next();
              }
            })
        .isInstanceOf(NoSuchElementException.class);
  }

  @Test
  public void openBackwardTest() {
    verify(openBackward(bbNative(7), bbNative(2)), 6, 4);
    verify(openBackward(bbNative(8), bbNative(1)), 6, 4, 2);
    verify(openBackward(bbNative(9), bbNative(4)), 8, 6);
  }

  @Test
  public void openClosedBackwardTest() {
    verify(openClosedBackward(bbNative(7), bbNative(2)), 6, 4, 2);
    verify(openClosedBackward(bbNative(8), bbNative(4)), 6, 4);
    verify(openClosedBackward(bbNative(9), bbNative(4)), 8, 6, 4);
  }

  @Test
  public void openClosedBackwardTestWithGuava() {
    final Comparator<byte[]> guava = UnsignedBytes.lexicographicalComparator();
    final Comparator<MemorySegment> comparator =
        (bb1, bb2) -> {
          return guava.compare(bb1.toArray(JAVA_BYTE), bb2.toArray(JAVA_BYTE));
        };
    final Dbi guavaDbi =
        env.createDbi()
            .setDbName(DB_1)
            .withIteratorComparator(ignored -> comparator)
            .setDbiFlags(MDB_CREATE)
            .open();
    populateDatabase(guavaDbi);
    verify(openClosedBackward(bbNative(7), bbNative(2)), guavaDbi, 6, 4, 2);
    verify(openClosedBackward(bbNative(8), bbNative(4)), guavaDbi, 6, 4);
  }

  @Test
  public void openClosedTest() {
    verify(openClosed(bbNative(3), bbNative(8)), 4, 6, 8);
    verify(openClosed(bbNative(2), bbNative(6)), 4, 6);
  }

  @Test
  public void openTest() {
    verify(open(bbNative(3), bbNative(7)), 4, 6);
    verify(open(bbNative(2), bbNative(8)), 4, 6);
  }

  @Test
  public void removeOddElements() {
    final Dbi db = getDb();
    verify(db, all(), 2, 4, 6, 8);
    int idx = -1;
    try (Txn txn = env.txnWrite()) {
      try (CursorIterable ci = db.iterate(txn)) {
        final Iterator<KeyVal> c = ci.iterator();
        while (c.hasNext()) {
          c.next();
          idx++;
          if (idx % 2 == 0) {
            c.remove();
          }
        }
      }
      txn.commit();
    }
    verify(db, all(), 4, 8);
  }

  public void nextWithClosedEnvTest() {
    Assertions.assertThatThrownBy(
            () -> {
              final Dbi db = getDb();
              try (Txn txn = env.txnRead()) {
                try (CursorIterable ci = db.iterate(txn, KeyRange.all())) {
                  final Iterator<KeyVal> c = ci.iterator();

                  env.close();
                  c.next();
                }
              }
            })
        .isInstanceOf(Env.AlreadyClosedException.class);
  }

  public void removeWithClosedEnvTest() {
    Assertions.assertThatThrownBy(
            () -> {
              final Dbi db = getDb();
              try (Txn txn = env.txnWrite()) {
                try (CursorIterable ci = db.iterate(txn, KeyRange.all())) {
                  final Iterator<KeyVal> c = ci.iterator();

                  final KeyVal keyVal = c.next();
                  assertThat(keyVal).isNotNull();

                  env.close();
                  c.remove();
                }
              }
            })
        .isInstanceOf(Env.AlreadyClosedException.class);
  }

  public void hasNextWithClosedEnvTest() {
    Assertions.assertThatThrownBy(
            () -> {
              final Dbi db = getDb();
              try (Txn txn = env.txnRead()) {
                try (CursorIterable ci = db.iterate(txn, KeyRange.all())) {
                  final Iterator<KeyVal> c = ci.iterator();

                  env.close();
                  c.hasNext();
                }
              }
            })
        .isInstanceOf(Env.AlreadyClosedException.class);
  }

  public void forEachRemainingWithClosedEnvTest() {
    Assertions.assertThatThrownBy(
            () -> {
              final Dbi db = getDb();
              try (Txn txn = env.txnRead()) {
                try (CursorIterable ci = db.iterate(txn, KeyRange.all())) {
                  final Iterator<KeyVal> c = ci.iterator();

                  env.close();
                  c.forEachRemaining(keyVal -> {});
                }
              }
            })
        .isInstanceOf(Env.AlreadyClosedException.class);
  }

  private void verify(final KeyRange range, final int... expected) {
    // Verify using all comparator types
    final Dbi db = getDb();
    verify(range, db, expected);
  }

  private void verify(final Dbi dbi, final KeyRange range, final int... expected) {
    verify(range, dbi, expected);
  }

  private void verify(final KeyRange range, final Dbi dbi, final int... expected) {

    final List<Integer> results = new ArrayList<>();

    try (Txn txn = env.txnRead();
        CursorIterable c = dbi.iterate(txn, range)) {
      for (final KeyVal kv : c) {
        final int key = getNativeInt(kv.key());
        final int val = getInt(kv.val());
        results.add(key);
        assertThat(val).isEqualTo(key + 1);
      }
    }

    assertThat(results).hasSize(expected.length);
    for (int idx = 0; idx < results.size(); idx++) {
      assertThat(results.get(idx)).isEqualTo(expected[idx]);
    }
  }

  private Dbi getDb() {
    final Dbi dbi = dbiFactory.factory.apply(env);
    populateDatabase(dbi);
    return dbi;
  }

  private static class DbiFactory {
    private final String name;
    private final Function<Env, Dbi> factory;

    private DbiFactory(String name, Function<Env, Dbi> factory) {
      this.name = name;
      this.factory = factory;
    }

    @Override
    public String toString() {
      return name;
    }
  }

  static class MyArgumentProvider implements ArgumentsProvider {

    @Override
    public Stream<? extends Arguments> provideArguments(
        ParameterDeclarations parameters, ExtensionContext context) throws Exception {
      final DbiFactory defaultComparatorDb =
          new DbiFactory(
              "defaultComparator",
              env ->
                  env.createDbi()
                      .setDbName(DB_1)
                      .withDefaultComparator()
                      .setDbiFlags(DBI_FLAGS)
                      .open());
      final DbiFactory nativeComparatorDb =
          new DbiFactory(
              "nativeComparator",
              env ->
                  env.createDbi()
                      .setDbName(DB_2)
                      .withNativeComparator()
                      .setDbiFlags(DBI_FLAGS)
                      .open());
      final DbiFactory callbackComparatorDb =
          new DbiFactory(
              "callbackComparator",
              env ->
                  env.createDbi()
                      .setDbName(DB_3)
                      .withCallbackComparator(MyArgumentProvider::buildComparator)
                      .setDbiFlags(DBI_FLAGS)
                      .open());
      final DbiFactory iteratorComparatorDb =
          new DbiFactory(
              "iteratorComparator",
              env ->
                  env.createDbi()
                      .setDbName(DB_4)
                      .withIteratorComparator(MyArgumentProvider::buildComparator)
                      .setDbiFlags(DBI_FLAGS)
                      .open());
      return Stream.of(
              defaultComparatorDb, nativeComparatorDb, callbackComparatorDb, iteratorComparatorDb)
          .map(Arguments::of);
    }

    private static Comparator<MemorySegment> buildComparator(final DbiFlagSet dbiFlagSet) {
      final Comparator<MemorySegment> baseComparator = KeyComparators.getComparator(DBI_FLAGS);
      return (o1, o2) -> {
        if (o1.byteSize() != o2.byteSize()) {
          // Make sure LMDB is always giving us consistent key lengths.
          Assertions.fail(
              "o1: "
                  + o1
                  + " "
                  + getNativeIntOrLong(o1)
                  + ", o2: "
                  + o2
                  + " "
                  + getNativeIntOrLong(o2));
        }
        return baseComparator.compare(o1, o2);
      };
    }
  }
}
