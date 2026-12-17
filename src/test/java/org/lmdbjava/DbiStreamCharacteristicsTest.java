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
import static org.lmdbjava.TestUtils.bb;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Spliterator;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Verifies the {@link Spliterator} contract reported by {@link MemorySegmentDbi#stream(Txn,
 * MemorySegmentKeyRange)}.
 *
 * <p>The stream produces entries in the database's key order but does not expose a {@link
 * java.util.Comparator} over {@link MemorySegmentKeyVal}. It must therefore report {@code ORDERED}
 * but not {@code SORTED}, and {@link Spliterator#getComparator()} must throw as required by the
 * contract for a non-sorted spliterator.
 */
final class DbiStreamCharacteristicsTest {

  @Test
  void reportsOrderedNonNullButNotSortedOrDistinct() {
    withStreamSpliterator(
        spliterator -> {
          assertThat(spliterator.hasCharacteristics(Spliterator.ORDERED)).isTrue();
          assertThat(spliterator.hasCharacteristics(Spliterator.NONNULL)).isTrue();
          assertThat(spliterator.hasCharacteristics(Spliterator.SORTED)).isFalse();
          assertThat(spliterator.hasCharacteristics(Spliterator.DISTINCT)).isFalse();
        });
  }

  @Test
  void getComparatorThrowsBecauseNotSorted() {
    withStreamSpliterator(
        spliterator ->
            assertThatThrownBy(spliterator::getComparator)
                .isInstanceOf(IllegalStateException.class));
  }

  private void withStreamSpliterator(final Consumer<Spliterator<MemorySegmentKeyVal>> assertion) {
    try {
      final Path path = Files.createTempDirectory("lmdb");
      try (final Env env = Env.builder().mapSize(1, ByteUnit.MEBIBYTES).open(path)) {
        final MemorySegmentDbi dbi =
            env.dbiBuilder()
                .name("test".getBytes(StandardCharsets.UTF_8))
                .defaultComparator()
                .flags(DbiFlags.MDB_CREATE)
                .open();
        try (final Txn txn = env.txnWrite()) {
          final MemorySegment value = bb(new byte[0]);
          for (int i = 0; i < 5; i++) {
            dbi.put(txn, bb(i), value);
          }
          txn.commit();
        }
        try (final Txn txn = env.txnRead()) {
          try (final Stream<MemorySegmentKeyVal> stream =
              dbi.stream(txn, MemorySegmentKeyRange.all())) {
            assertion.accept(stream.spliterator());
          }
        }
      }
      FileUtil.deleteDir(path);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
