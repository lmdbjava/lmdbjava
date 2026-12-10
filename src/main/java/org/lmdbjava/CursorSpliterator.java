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

import java.util.Iterator;
import java.util.Spliterator;
import java.util.function.Consumer;

/**
 * {@link Spliterator} over a {@link CursorIterable}'s iterator, used by {@link Dbi#stream(Txn,
 * KeyRange)}.
 *
 * <p>It never splits: every entry is the same reused {@link CursorIterable.KeyVal} holder, so
 * entries cannot be buffered or handed to another thread. It is {@code ORDERED} (key order, or
 * reverse key order for a backward range) but not {@code SORTED}, as there is no comparator over
 * the holders.
 *
 * @param <T> buffer type
 */
final class CursorSpliterator<T> implements Spliterator<CursorIterable.KeyVal<T>> {

  private final Iterator<CursorIterable.KeyVal<T>> iterator;

  CursorSpliterator(final Iterator<CursorIterable.KeyVal<T>> iterator) {
    this.iterator = iterator;
  }

  @Override
  public boolean tryAdvance(final Consumer<? super CursorIterable.KeyVal<T>> action) {
    if (iterator.hasNext()) {
      action.accept(iterator.next());
      return true;
    }
    return false;
  }

  @Override
  public void forEachRemaining(final Consumer<? super CursorIterable.KeyVal<T>> action) {
    while (iterator.hasNext()) {
      action.accept(iterator.next());
    }
  }

  @Override
  public Spliterator<CursorIterable.KeyVal<T>> trySplit() {
    return null;
  }

  @Override
  public long estimateSize() {
    return Long.MAX_VALUE;
  }

  @Override
  public int characteristics() {
    return ORDERED | NONNULL;
  }
}
