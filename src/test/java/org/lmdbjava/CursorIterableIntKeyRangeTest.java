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
import static org.lmdbjava.TestUtils.DB_1;
import static org.lmdbjava.TestUtils.DB_2;
import static org.lmdbjava.TestUtils.bb;

import java.io.IOException;
import java.util.ArrayList;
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
 * Tests {@link IntKeyRange} bounds over an {@link IntDbi}, across both of its comparator setups:
 * {@code defaultComparator} (the fast unsigned-int path) and {@code nativeComparator} (defers to
 * LMDB's {@code mdb_cmp}). An {@link IntDbi} cannot be given a callback/iterator comparator, so
 * there is no materialized-bound variant to cover here.
 */
@ParameterizedClass(name = "{index}: dbi: {0}")
@ArgumentsSource(CursorIterableIntKeyRangeTest.MyArgumentProvider.class)
public final class CursorIterableIntKeyRangeTest {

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

  private IntDbi getDb() {
    final IntDbi dbi = dbiFactory.factory.apply(env);
    try (Txn txn = env.txnWrite()) {
      dbi.put(txn, 0, bb("zero"));
      dbi.put(txn, 1, bb("one"));
      dbi.put(txn, 10, bb("ten"));
      dbi.put(txn, 100, bb("hundred"));
      dbi.put(txn, Integer.MAX_VALUE, bb("max"));
      txn.commit();
    }
    return dbi;
  }

  private void verify(final IntKeyRange range, final int... expected) {
    final IntDbi dbi = getDb();
    final List<Integer> results = new ArrayList<>();
    try (Txn txn = env.txnRead();
        IntCursorIterable c = dbi.iterate(txn, range)) {
      for (final IntKeyVal kv : c) {
        results.add(kv.key());
      }
    }
    assertThat(results).containsExactly(box(expected));
  }

  private static Integer[] box(final int... values) {
    final Integer[] boxed = new Integer[values.length];
    for (int i = 0; i < values.length; i++) {
      boxed[i] = values[i];
    }
    return boxed;
  }

  @Test
  public void allForward() {
    verify(IntKeyRange.builder().build(), 0, 1, 10, 100, Integer.MAX_VALUE);
  }

  @Test
  public void allBackward() {
    verify(IntKeyRange.builder().reverse().build(), Integer.MAX_VALUE, 100, 10, 1, 0);
  }

  @Test
  public void atLeast() {
    verify(IntKeyRange.builder().startInclusive(100).build(), 100, Integer.MAX_VALUE);
    verify(IntKeyRange.builder().startInclusive(Integer.MAX_VALUE).build(), Integer.MAX_VALUE);
  }

  @Test
  public void atLeastExclusive() {
    verify(IntKeyRange.builder().startExclusive(100).build(), Integer.MAX_VALUE);
  }

  @Test
  public void atMost() {
    verify(IntKeyRange.builder().stopInclusive(10).build(), 0, 1, 10);
    verify(IntKeyRange.builder().stopExclusive(10).build(), 0, 1);
  }

  @Test
  public void closedRange() {
    verify(IntKeyRange.builder().startInclusive(1).stopInclusive(100).build(), 1, 10, 100);
    verify(IntKeyRange.builder().startExclusive(1).stopExclusive(100).build(), 10);
  }

  @Test
  public void backwardRange() {
    verify(
        IntKeyRange.builder().reverse().startInclusive(100).stopInclusive(1).build(), 100, 10, 1);
  }

  @Test
  public void keyMatchesSortedOrder() {
    final IntDbi dbi = getDb();
    final List<Integer> keys = new ArrayList<>();
    try (Txn txn = env.txnRead();
        IntCursorIterable c = dbi.iterate(txn)) {
      for (final IntKeyVal kv : c) {
        keys.add(kv.key());
      }
    }
    assertThat(keys).containsExactly(0, 1, 10, 100, Integer.MAX_VALUE);
  }

  private static class DbiFactory {
    private final String name;
    private final Function<Env, IntDbi> factory;

    private DbiFactory(final String name, final Function<Env, IntDbi> factory) {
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
              env ->
                  env.dbiBuilder()
                      .name(DB_1)
                      .intKeys()
                      .defaultComparator()
                      .flags(MDB_CREATE)
                      .open());
      final DbiFactory nativeComparatorDb =
          new DbiFactory(
              "nativeComparator",
              env ->
                  env.dbiBuilder()
                      .name(DB_2)
                      .intKeys()
                      .nativeComparator()
                      .flags(MDB_CREATE)
                      .open());
      return Stream.of(defaultComparatorDb, nativeComparatorDb).map(Arguments::of);
    }
  }
}
