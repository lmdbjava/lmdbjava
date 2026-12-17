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
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.TestUtils.DB_1;
import static org.lmdbjava.TestUtils.DB_2;
import static org.lmdbjava.TestUtils.DB_3;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.bbNative;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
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

/**
 * Tests {@link MemorySegmentKeyRange} long bounds over {@link DbiFlags#MDB_INTEGERKEY} databases,
 * across every {@link DbiBuilder.Stage2} comparator setup: the fast unsigned-long path applies only
 * for {@code defaultComparator}/{@code nativeComparator}, and {@code callbackComparator}/{@code
 * iteratorComparator} must still produce the same order by materializing the bound.
 */
@ParameterizedClass(name = "{index}: dbi: {0}")
@ArgumentsSource(CursorIterableLongKeyRangeTest.MyArgumentProvider.class)
public final class CursorIterableLongKeyRangeTest {

  private static final DbiFlagSet DBI_FLAGS = DbiFlagSet.of(MDB_CREATE, MDB_INTEGERKEY);

  @Parameter public DbiFactory dbiFactory;

  private TempDir tempDir;
  private Env env;

  @BeforeEach
  public void before() throws IOException {
    tempDir = new TempDir();
    env =
        Env.builder()
            .mapSize(256, ByteUnit.KIBIBYTES)
            .maxReaders(1)
            .maxDbs(4)
            .flags(MDB_NOSUBDIR)
            .open(tempDir.createTempFile());
  }

  @AfterEach
  public void after() {
    env.close();
    tempDir.cleanup();
  }

  private MemorySegmentDbi getDb() {
    final MemorySegmentDbi dbi = dbiFactory.factory.apply(env);
    try (Txn txn = env.txnWrite()) {
      dbi.put(txn, 0L, bb("zero"));
      dbi.put(txn, 1L, bb("one"));
      dbi.put(txn, 10L, bb("ten"));
      dbi.put(txn, 100L, bb("hundred"));
      dbi.put(txn, -1L, bb("minus-one"));
      dbi.put(txn, Long.MIN_VALUE, bb("min"));
      dbi.put(txn, Long.MAX_VALUE, bb("max"));
      txn.commit();
    }
    return dbi;
  }

  private void verify(final MemorySegmentKeyRange range, final long... expected) {
    final MemorySegmentDbi dbi = getDb();
    final List<Long> results = new ArrayList<>();
    try (Txn txn = env.txnRead();
        MemorySegmentCursorIterable c = dbi.iterate(txn, range)) {
      for (final MemorySegmentKeyVal kv : c) {
        results.add(kv.keyAsLong());
      }
    }
    assertThat(results).containsExactly(box(expected));
  }

  private static Long[] box(final long... values) {
    final Long[] boxed = new Long[values.length];
    for (int i = 0; i < values.length; i++) {
      boxed[i] = values[i];
    }
    return boxed;
  }

  @Test
  public void allForward() {
    verify(
        MemorySegmentKeyRange.builder().build(),
        0L,
        1L,
        10L,
        100L,
        Long.MAX_VALUE,
        Long.MIN_VALUE,
        -1L);
  }

  @Test
  public void allBackward() {
    verify(
        MemorySegmentKeyRange.builder().reverse().build(),
        -1L,
        Long.MIN_VALUE,
        Long.MAX_VALUE,
        100L,
        10L,
        1L,
        0L);
  }

  @Test
  public void atLeastAcrossSignBoundary() {
    // Unsigned order: 0, 1, 10, 100, MAX_VALUE, MIN_VALUE, -1
    verify(
        MemorySegmentKeyRange.builder().startInclusive(100L).build(),
        100L,
        Long.MAX_VALUE,
        Long.MIN_VALUE,
        -1L);
    verify(
        MemorySegmentKeyRange.builder().startInclusive(Long.MIN_VALUE).build(),
        Long.MIN_VALUE,
        -1L);
  }

  @Test
  public void atLeastExclusive() {
    verify(
        MemorySegmentKeyRange.builder().startExclusive(100L).build(),
        Long.MAX_VALUE,
        Long.MIN_VALUE,
        -1L);
  }

  @Test
  public void atMost() {
    verify(MemorySegmentKeyRange.builder().stopInclusive(10L).build(), 0L, 1L, 10L);
    verify(MemorySegmentKeyRange.builder().stopExclusive(10L).build(), 0L, 1L);
  }

  @Test
  public void closedRange() {
    verify(
        MemorySegmentKeyRange.builder().startInclusive(1L).stopInclusive(100L).build(),
        1L,
        10L,
        100L);
    verify(MemorySegmentKeyRange.builder().startExclusive(1L).stopExclusive(100L).build(), 10L);
  }

  @Test
  public void closedRangeAcrossSignBoundary() {
    verify(
        MemorySegmentKeyRange.builder().startInclusive(100L).stopInclusive(-1L).build(),
        100L,
        Long.MAX_VALUE,
        Long.MIN_VALUE,
        -1L);
  }

  @Test
  public void backwardRange() {
    verify(
        MemorySegmentKeyRange.builder().reverse().startInclusive(-1L).stopInclusive(100L).build(),
        -1L,
        Long.MIN_VALUE,
        Long.MAX_VALUE,
        100L);
  }

  @Test
  public void keyAsLongMatchesSortedOrder() {
    final MemorySegmentDbi dbi = getDb();
    final List<Long> keys = new ArrayList<>();
    try (Txn txn = env.txnRead();
        MemorySegmentCursorIterable c = dbi.iterate(txn)) {
      for (final MemorySegmentKeyVal kv : c) {
        keys.add(kv.keyAsLong());
      }
    }
    assertThat(keys).hasSize(7);
    assertThat(keys.get(0)).isEqualTo(0L);
    assertThat(keys.get(keys.size() - 1)).isEqualTo(-1L);
  }

  @Test
  public void longRangeOverFourByteKeyDatabaseFailsLoudly() {
    final MemorySegmentDbi dbi =
        env.dbiBuilder().name(DB_1).defaultComparator().flags(DBI_FLAGS).open();
    try (Txn txn = env.txnWrite()) {
      dbi.put(txn, bbNative(1), bb("one"));
      txn.commit();
    }
    try (Txn txn = env.txnRead();
        MemorySegmentCursorIterable c =
            dbi.iterate(txn, MemorySegmentKeyRange.builder().startInclusive(0L).build())) {
      assertThatThrownBy(() -> c.iterator().next()).isInstanceOf(IllegalStateException.class);
    }
  }

  private static class DbiFactory {
    private final String name;
    private final Function<Env, MemorySegmentDbi> factory;

    private DbiFactory(final String name, final Function<Env, MemorySegmentDbi> factory) {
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
        final ParameterDeclarations parameters, final ExtensionContext context) {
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
                      .callbackComparator(MyArgumentProvider::buildComparator)
                      .flags(DBI_FLAGS)
                      .open());
      final DbiFactory iteratorComparatorDb =
          new DbiFactory(
              "iteratorComparator",
              env ->
                  env.dbiBuilder()
                      .name("test-db-4")
                      .iteratorComparator(MyArgumentProvider::buildComparator)
                      .flags(DBI_FLAGS)
                      .open());
      return Stream.of(
              defaultComparatorDb, nativeComparatorDb, callbackComparatorDb, iteratorComparatorDb)
          .map(Arguments::of);
    }

    private static Comparator<MemorySegment> buildComparator(final DbiFlagSet dbiFlagSet) {
      return KeyComparators.forFlags(DBI_FLAGS);
    }
  }
}
