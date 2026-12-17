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
 * Tests {@link LongKeyRange} bounds over a {@link LongDbi}, across both of its comparator setups:
 * {@code defaultComparator} (the fast unsigned-long path) and {@code nativeComparator} (defers to
 * LMDB's {@code mdb_cmp}). A {@link LongDbi} cannot be given a callback/iterator comparator, so
 * unlike the pre-split test, there is no materialized-bound variant to cover here.
 */
@ParameterizedClass(name = "{index}: dbi: {0}")
@ArgumentsSource(CursorIterableLongKeyRangeTest.MyArgumentProvider.class)
public final class CursorIterableLongKeyRangeTest {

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

  private LongDbi getDb() {
    final LongDbi dbi = dbiFactory.factory.apply(env);
    try (Txn txn = env.txnWrite()) {
      dbi.put(txn, 0L, bb("zero"));
      dbi.put(txn, 1L, bb("one"));
      dbi.put(txn, 10L, bb("ten"));
      dbi.put(txn, 100L, bb("hundred"));
      dbi.put(txn, Long.MAX_VALUE, bb("max"));
      txn.commit();
    }
    return dbi;
  }

  private void verify(final LongKeyRange range, final long... expected) {
    final LongDbi dbi = getDb();
    final List<Long> results = new ArrayList<>();
    try (Txn txn = env.txnRead();
        LongCursorIterable c = dbi.iterate(txn, range)) {
      for (final LongKeyVal kv : c) {
        results.add(kv.key());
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
    verify(LongKeyRange.builder().build(), 0L, 1L, 10L, 100L, Long.MAX_VALUE);
  }

  @Test
  public void allBackward() {
    verify(LongKeyRange.builder().reverse().build(), Long.MAX_VALUE, 100L, 10L, 1L, 0L);
  }

  @Test
  public void atLeast() {
    verify(LongKeyRange.builder().startInclusive(100L).build(), 100L, Long.MAX_VALUE);
    verify(LongKeyRange.builder().startInclusive(Long.MAX_VALUE).build(), Long.MAX_VALUE);
  }

  @Test
  public void atLeastExclusive() {
    verify(LongKeyRange.builder().startExclusive(100L).build(), Long.MAX_VALUE);
  }

  @Test
  public void atMost() {
    verify(LongKeyRange.builder().stopInclusive(10L).build(), 0L, 1L, 10L);
    verify(LongKeyRange.builder().stopExclusive(10L).build(), 0L, 1L);
  }

  @Test
  public void closedRange() {
    verify(LongKeyRange.builder().startInclusive(1L).stopInclusive(100L).build(), 1L, 10L, 100L);
    verify(LongKeyRange.builder().startExclusive(1L).stopExclusive(100L).build(), 10L);
  }

  @Test
  public void backwardRange() {
    verify(
        LongKeyRange.builder().reverse().startInclusive(100L).stopInclusive(1L).build(),
        100L,
        10L,
        1L);
  }

  @Test
  public void keyMatchesSortedOrder() {
    final LongDbi dbi = getDb();
    final List<Long> keys = new ArrayList<>();
    try (Txn txn = env.txnRead();
        LongCursorIterable c = dbi.iterate(txn)) {
      for (final LongKeyVal kv : c) {
        keys.add(kv.key());
      }
    }
    assertThat(keys).containsExactly(0L, 1L, 10L, 100L, Long.MAX_VALUE);
  }

  private static class DbiFactory {
    private final String name;
    private final Function<Env, LongDbi> factory;

    private DbiFactory(final String name, final Function<Env, LongDbi> factory) {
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
                      .longKeys()
                      .defaultComparator()
                      .flags(MDB_CREATE)
                      .open());
      final DbiFactory nativeComparatorDb =
          new DbiFactory(
              "nativeComparator",
              env ->
                  env.dbiBuilder()
                      .name(DB_2)
                      .longKeys()
                      .nativeComparator()
                      .flags(MDB_CREATE)
                      .open());
      return Stream.of(defaultComparatorDb, nativeComparatorDb).map(Arguments::of);
    }
  }
}
