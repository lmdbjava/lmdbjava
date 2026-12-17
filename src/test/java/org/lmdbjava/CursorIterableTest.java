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

import static java.util.Arrays.asList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.Env.builder;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.MemorySegmentKeyRange.all;
import static org.lmdbjava.MemorySegmentKeyRange.allBackward;
import static org.lmdbjava.MemorySegmentKeyRange.atLeast;
import static org.lmdbjava.MemorySegmentKeyRange.atLeastBackward;
import static org.lmdbjava.MemorySegmentKeyRange.atMost;
import static org.lmdbjava.MemorySegmentKeyRange.atMostBackward;
import static org.lmdbjava.MemorySegmentKeyRange.closed;
import static org.lmdbjava.MemorySegmentKeyRange.closedBackward;
import static org.lmdbjava.MemorySegmentKeyRange.closedOpen;
import static org.lmdbjava.MemorySegmentKeyRange.closedOpenBackward;
import static org.lmdbjava.MemorySegmentKeyRange.greaterThan;
import static org.lmdbjava.MemorySegmentKeyRange.greaterThanBackward;
import static org.lmdbjava.MemorySegmentKeyRange.lessThan;
import static org.lmdbjava.MemorySegmentKeyRange.lessThanBackward;
import static org.lmdbjava.MemorySegmentKeyRange.open;
import static org.lmdbjava.MemorySegmentKeyRange.openBackward;
import static org.lmdbjava.MemorySegmentKeyRange.openClosed;
import static org.lmdbjava.MemorySegmentKeyRange.openClosedBackward;
import static org.lmdbjava.PutFlags.MDB_NOOVERWRITE;
import static org.lmdbjava.TestUtils.DB_1;
import static org.lmdbjava.TestUtils.DB_2;
import static org.lmdbjava.TestUtils.DB_3;
import static org.lmdbjava.TestUtils.DB_4;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.getBytes;
import static org.lmdbjava.TestUtils.getInt;

import com.google.common.primitives.UnsignedBytes;
import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.function.Function;
import java.util.stream.Stream;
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

/** Test {@link MemorySegmentCursorIterable}. */
@ParameterizedClass(name = "{index}: dbi: {0}")
@ArgumentsSource(CursorIterableTest.MyArgumentProvider.class)
public final class CursorIterableTest {

  private static final DbiFlagSet DBI_FLAGS = MDB_CREATE;

  private TempDir tempDir;
  private Env env;
  private Deque<Integer> list;

  //  /**
  //   * Injected by {@link #data()} with appropriate runner.
  //   */
  //  @SuppressWarnings("ClassEscapesDefinedScope")
  @Parameter public DbiFactory dbiFactory;

  @BeforeEach
  void beforeEach() {
    tempDir = new TempDir();
    env =
        builder()
            .mapSize(256, ByteUnit.KIBIBYTES)
            .maxReaders(1)
            .maxDbs(3)
            .flags(MDB_NOSUBDIR)
            .open(tempDir.createTempFile());

    populateTestDataList();
  }

  @AfterEach
  void afterEach() {
    env.close();
    tempDir.cleanup();
  }

  private void populateTestDataList() {
    list = new LinkedList<>();
    list.addAll(asList(2, 3, 4, 5, 6, 7, 8, 9));
  }

  private void populateDatabase(final MemorySegmentDbi dbi) {
    try (Txn txn = env.txnWrite()) {
      final Cursor c = dbi.openCursor(txn);
      c.put(bb(2), bb(3), MDB_NOOVERWRITE);
      c.put(bb(4), bb(5));
      c.put(bb(6), bb(7));
      c.put(bb(8), bb(9));
      txn.commit();
    }
  }

  @Test
  void allBackwardTest() {
    verify(allBackward(), 8, 6, 4, 2);
  }

  @Test
  void allTest() {
    verify(all(), 2, 4, 6, 8);
  }

  @Test
  void atLeastBackwardTest() {
    verify(atLeastBackward(bb(5)), 4, 2);
    verify(atLeastBackward(bb(6)), 6, 4, 2);
    verify(atLeastBackward(bb(9)), 8, 6, 4, 2);
  }

  @Test
  void atLeastTest() {
    verify(atLeast(bb(5)), 6, 8);
    verify(atLeast(bb(6)), 6, 8);
  }

  @Test
  void atMostBackwardTest() {
    verify(atMostBackward(bb(5)), 8, 6);
    verify(atMostBackward(bb(6)), 8, 6);
  }

  @Test
  void atMostTest() {
    verify(atMost(bb(5)), 2, 4);
    verify(atMost(bb(6)), 2, 4, 6);
  }

  @Test
  void closedBackwardTest() {
    verify(closedBackward(bb(7), bb(3)), 6, 4);
    verify(closedBackward(bb(6), bb(2)), 6, 4, 2);
    verify(closedBackward(bb(9), bb(3)), 8, 6, 4);
  }

  @Test
  void closedOpenBackwardTest() {
    verify(closedOpenBackward(bb(8), bb(3)), 8, 6, 4);
    verify(closedOpenBackward(bb(7), bb(2)), 6, 4);
    verify(closedOpenBackward(bb(9), bb(3)), 8, 6, 4);
  }

  @Test
  void closedOpenTest() {
    verify(closedOpen(bb(3), bb(8)), 4, 6);
    verify(closedOpen(bb(2), bb(6)), 2, 4);
  }

  @Test
  void closedTest() {
    verify(closed(bb(3), bb(7)), 4, 6);
    verify(closed(bb(2), bb(6)), 2, 4, 6);
    verify(closed(bb(1), bb(7)), 2, 4, 6);
  }

  @Test
  void greaterThanBackwardTest() {
    verify(greaterThanBackward(bb(6)), 4, 2);
    verify(greaterThanBackward(bb(7)), 6, 4, 2);
    verify(greaterThanBackward(bb(9)), 8, 6, 4, 2);
  }

  @Test
  void greaterThanTest() {
    verify(greaterThan(bb(4)), 6, 8);
    verify(greaterThan(bb(3)), 4, 6, 8);
  }

  @Test
  void iterableOnlyReturnedOnce() {
    assertThatThrownBy(
            () -> {
              final MemorySegmentDbi db = getDb();
              try (Txn txn = env.txnRead();
                  MemorySegmentCursorIterable c = db.iterate(txn)) {
                c.iterator(); // ok
                c.iterator(); // fails
              }
            })
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void iterate() {
    final MemorySegmentDbi db = getDb();
    try (Txn txn = env.txnRead();
        MemorySegmentCursorIterable c = db.iterate(txn)) {

      for (final MemorySegmentKeyVal kv : c) {
        assertThat(getInt(kv.key())).isEqualTo(list.pollFirst());
        assertThat(getInt(kv.val())).isEqualTo(list.pollFirst());
      }
    }
  }

  @Test
  void iteratorOnlyReturnedOnce() {
    assertThatThrownBy(
            () -> {
              final MemorySegmentDbi db = getDb();
              try (Txn txn = env.txnRead();
                  MemorySegmentCursorIterable c = db.iterate(txn)) {
                c.iterator(); // ok
                c.iterator(); // fails
              }
            })
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void lessThanBackwardTest() {
    verify(lessThanBackward(bb(5)), 8, 6);
    verify(lessThanBackward(bb(2)), 8, 6, 4);
  }

  @Test
  void lessThanTest() {
    verify(lessThan(bb(5)), 2, 4);
    verify(lessThan(bb(8)), 2, 4, 6);
  }

  @Test
  void nextThrowsNoSuchElementExceptionIfNoMoreElements() {
    assertThatThrownBy(
            () -> {
              final MemorySegmentDbi db = getDb();
              populateTestDataList();
              try (Txn txn = env.txnRead();
                  MemorySegmentCursorIterable c = db.iterate(txn)) {
                final Iterator<MemorySegmentKeyVal> i = c.iterator();
                while (i.hasNext()) {
                  final MemorySegmentKeyVal kv = i.next();
                  assertThat(getInt(kv.key())).isEqualTo(list.pollFirst());
                  assertThat(getInt(kv.val())).isEqualTo(list.pollFirst());
                }
                assertThat(i.hasNext()).isFalse();
                i.next();
              }
            })
        .isInstanceOf(NoSuchElementException.class);
  }

  @Test
  void openBackwardTest() {
    verify(openBackward(bb(7), bb(2)), 6, 4);
    verify(openBackward(bb(8), bb(1)), 6, 4, 2);
    verify(openBackward(bb(9), bb(4)), 8, 6);
  }

  @Test
  void openClosedBackwardTest() {
    verify(openClosedBackward(bb(7), bb(2)), 6, 4, 2);
    verify(openClosedBackward(bb(8), bb(4)), 6, 4);
    verify(openClosedBackward(bb(9), bb(4)), 8, 6, 4);
  }

  @Test
  void openClosedBackwardTestWithGuava() {
    final Comparator<byte[]> guava = UnsignedBytes.lexicographicalComparator();
    final Comparator<MemorySegment> comparator =
        (bb1, bb2) -> guava.compare(getBytes(bb1), getBytes(bb2));
    final MemorySegmentDbi guavaDbi =
        env.dbiBuilder()
            .name(DB_1)
            .callbackComparator(ignored -> comparator)
            .flags(MDB_CREATE)
            .open();
    populateDatabase(guavaDbi);
    verify(openClosedBackward(bb(7), bb(2)), guavaDbi, 6, 4, 2);
    verify(openClosedBackward(bb(8), bb(4)), guavaDbi, 6, 4);
  }

  @Test
  void openClosedTest() {
    verify(openClosed(bb(3), bb(8)), 4, 6, 8);
    verify(openClosed(bb(2), bb(6)), 4, 6);
  }

  @Test
  void openTest() {
    verify(open(bb(3), bb(7)), 4, 6);
    verify(open(bb(2), bb(8)), 4, 6);
  }

  @Test
  void removeOddElements() {
    final MemorySegmentDbi db = getDb();
    verify(all(), 2, 4, 6, 8);
    int idx = -1;
    try (Txn txn = env.txnWrite()) {
      try (MemorySegmentCursorIterable ci = db.iterate(txn)) {
        final Iterator<MemorySegmentKeyVal> c = ci.iterator();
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

  @Test
  void nextWithClosedEnvTest() {
    assertThatThrownBy(
            () -> {
              final MemorySegmentDbi db = getDb();
              try (Txn txn = env.txnRead()) {
                try (MemorySegmentCursorIterable ci =
                    db.iterate(txn, MemorySegmentKeyRange.all())) {
                  final Iterator<MemorySegmentKeyVal> c = ci.iterator();

                  txn.abort();
                  env.close();
                  c.next();
                }
              }
            })
        .isInstanceOf(Env.AlreadyClosedException.class);
  }

  @Test
  void removeAfterHasNextRejected() {
    final MemorySegmentDbi db = getDb();
    try (Txn txn = env.txnWrite()) {
      try (MemorySegmentCursorIterable ci = db.iterate(txn)) {
        final Iterator<MemorySegmentKeyVal> c = ci.iterator();
        c.next();
        assertThat(c.hasNext()).isTrue();
        assertThatThrownBy(c::remove).isInstanceOf(IllegalStateException.class);
      }
      txn.commit();
    }
    verify(db, all(), 2, 4, 6, 8);
  }

  @Test
  void removeTwiceRejected() {
    final MemorySegmentDbi db = getDb();
    try (Txn txn = env.txnWrite()) {
      try (MemorySegmentCursorIterable ci = db.iterate(txn)) {
        final Iterator<MemorySegmentKeyVal> c = ci.iterator();
        assertThatThrownBy(c::remove).isInstanceOf(IllegalStateException.class);
        c.next();
        c.remove();
        assertThatThrownBy(c::remove).isInstanceOf(IllegalStateException.class);
      }
      txn.commit();
    }
    verify(db, all(), 4, 6, 8);
  }

  @Test
  void removeWithClosedEnvTest() {
    assertThatThrownBy(
            () -> {
              final MemorySegmentDbi db = getDb();
              try (Txn txn = env.txnWrite()) {
                try (MemorySegmentCursorIterable ci =
                    db.iterate(txn, MemorySegmentKeyRange.all())) {
                  final Iterator<MemorySegmentKeyVal> c = ci.iterator();

                  final MemorySegmentKeyVal keyVal = c.next();
                  assertThat(keyVal).isNotNull();

                  txn.abort();
                  env.close();
                  c.remove();
                }
              }
            })
        .isInstanceOf(Env.AlreadyClosedException.class);
  }

  @Test
  void hasNextWithClosedEnvTest() {
    assertThatThrownBy(
            () -> {
              final MemorySegmentDbi db = getDb();
              try (Txn txn = env.txnRead()) {
                try (MemorySegmentCursorIterable ci =
                    db.iterate(txn, MemorySegmentKeyRange.all())) {
                  final Iterator<MemorySegmentKeyVal> c = ci.iterator();

                  txn.abort();
                  env.close();
                  c.hasNext();
                }
              }
            })
        .isInstanceOf(Env.AlreadyClosedException.class);
  }

  @Test
  void forEachRemainingWithClosedEnvTest() {
    assertThatThrownBy(
            () -> {
              final MemorySegmentDbi db = getDb();
              try (Txn txn = env.txnRead()) {
                try (MemorySegmentCursorIterable ci =
                    db.iterate(txn, MemorySegmentKeyRange.all())) {
                  final Iterator<MemorySegmentKeyVal> c = ci.iterator();

                  txn.abort();
                  env.close();
                  c.forEachRemaining(keyVal -> {});
                }
              }
            })
        .isInstanceOf(Env.AlreadyClosedException.class);
  }

  //  @Test
  //  public void testSignedVsUnsigned() {
  //    final MemorySegment val1 = bb(1);
  //    final MemorySegment val2 = bb(2);
  //    final MemorySegment val110 = bb(110);
  //    final MemorySegment val111 = bb(111);
  //    final MemorySegment val150 = bb(150);
  //
  //    final Comparator<MemorySegment> unsignedComparator = bufferProxy.getUnsignedComparator();
  //    final Comparator<MemorySegment> signedComparator = bufferProxy.getSignedComparator();
  //
  //    // Compare the same
  //    assertThat(
  //        unsignedComparator.compare(val1, val2), Matchers.is(signedComparator.compare(val1,
  // val2)));
  //
  //    // Compare differently
  //    assertThat(
  //        unsignedComparator.compare(val110, val150),
  //        Matchers.not(signedComparator.compare(val110, val150)));
  //
  //    // Compare differently
  //    assertThat(
  //        unsignedComparator.compare(val111, val150),
  //        Matchers.not(signedComparator.compare(val111, val150)));
  //
  //    // This will fail if the db is using a signed comparator for the start/stop keys
  //    for (final MemorySegmentDbi db : dbs) {
  //      db.put(val110, val110);
  //      db.put(val150, val150);
  //
  //      final ByteBuffer startKeyBuf = val111;
  //      MemorySegmentKeyRange keyRange = MemorySegmentKeyRange.atLeastBackward(startKeyBuf);
  //
  //      try (Txn txn = env.txnRead();
  //          MemorySegmentCursorIterable c = db.iterate(txn, keyRange)) {
  //        for (final MemorySegmentKeyVal kv : c) {
  //          final int key = getInt(kv.key());
  //          final int val = getInt(kv.val());
  //          //          System.out.println("key: " + key + " val: " + val);
  //          assertThat(key, is(110));
  //          break;
  //        }
  //      }
  //    }
  //  }

  private void verify(final MemorySegmentKeyRange range, final int... expected) {
    final MemorySegmentDbi db = getDb();
    verify(range, db, expected);
  }

  private void verify(
      final MemorySegmentDbi dbi, final MemorySegmentKeyRange range, final int... expected) {
    verify(range, dbi, expected);
  }

  private void verify(
      final MemorySegmentKeyRange range, final MemorySegmentDbi dbi, final int... expected) {

    final List<Integer> results = new ArrayList<>();

    try (Txn txn = env.txnRead();
        MemorySegmentCursorIterable c = dbi.iterate(txn, range)) {
      for (final MemorySegmentKeyVal kv : c) {
        final int key = getInt(kv.key());
        final int val = getInt(kv.val());
        results.add(key);
        assertThat(val).isEqualTo(key + 1);
      }
    }

    assertThat(results.size()).isEqualTo(expected.length);
    for (int idx = 0; idx < results.size(); idx++) {
      assertThat(results.get(idx)).isEqualTo(expected[idx]);
    }

    // The same range read with next() alone, and with hasNext() called twice before each next()
    assertThat(keysByNextOnly(range, dbi)).isEqualTo(results);
    assertThat(keysWithRepeatedHasNext(range, dbi)).isEqualTo(results);
  }

  private List<Integer> keysByNextOnly(
      final MemorySegmentKeyRange range, final MemorySegmentDbi dbi) {
    final List<Integer> keys = new ArrayList<>();
    try (Txn txn = env.txnRead();
        MemorySegmentCursorIterable c = dbi.iterate(txn, range)) {
      final Iterator<MemorySegmentKeyVal> i = c.iterator();
      while (true) {
        try {
          keys.add(getInt(i.next().key()));
        } catch (final NoSuchElementException e) {
          break;
        }
      }
      assertThat(i.hasNext()).isFalse();
    }
    return keys;
  }

  private List<Integer> keysWithRepeatedHasNext(
      final MemorySegmentKeyRange range, final MemorySegmentDbi dbi) {
    final List<Integer> keys = new ArrayList<>();
    try (Txn txn = env.txnRead();
        MemorySegmentCursorIterable c = dbi.iterate(txn, range)) {
      final Iterator<MemorySegmentKeyVal> i = c.iterator();
      while (i.hasNext() && i.hasNext()) {
        keys.add(getInt(i.next().key()));
      }
    }
    return keys;
  }

  private MemorySegmentDbi getDb() {
    final MemorySegmentDbi dbi = dbiFactory.factory.apply(env);
    populateDatabase(dbi);
    return dbi;
  }

  private static class DbiFactory {
    private final String name;
    private final Function<Env, MemorySegmentDbi> factory;

    private DbiFactory(String name, Function<Env, MemorySegmentDbi> factory) {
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
              env -> env.dbiBuilder().name(DB_1).defaultComparator().flags(DBI_FLAGS).open());
      final DbiFactory nativeComparatorDb =
          new DbiFactory(
              "nativeComparator",
              env -> env.dbiBuilder().name(DB_2).nativeComparator().flags(DBI_FLAGS).open());
      final DbiFactory callbackComparatorDb =
          new DbiFactory(
              "callbackComparator",
              env ->
                  env.dbiBuilder()
                      .name(DB_3)
                      .callbackComparator(KeyComparators::forFlags)
                      .flags(DBI_FLAGS)
                      .open());
      final DbiFactory iteratorComparatorDb =
          new DbiFactory(
              "iteratorComparator",
              env ->
                  env.dbiBuilder()
                      .name(DB_4)
                      .iteratorComparator(KeyComparators::forFlags)
                      .flags(DBI_FLAGS)
                      .open());
      return Stream.of(
              defaultComparatorDb, nativeComparatorDb, callbackComparatorDb, iteratorComparatorDb)
          .map(Arguments::of);
    }
  }
}
