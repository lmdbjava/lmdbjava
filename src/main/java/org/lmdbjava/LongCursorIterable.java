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

import java.lang.foreign.MemorySegment;
import java.util.Comparator;
import java.util.Iterator;

/** A {@link CursorIterable} whose entries are {@link LongKeyVal}s. */
public final class LongCursorIterable extends AbstractCursorIterable
    implements Iterable<LongKeyVal> {

  LongCursorIterable(
      final Txn txn,
      final LongDbi dbi,
      final LongKeyRange range,
      final Comparator<MemorySegment> comparator) {
    super(txn, dbi, range, comparator);
  }

  @Override
  AbstractKeyVal newEntry(final Txn txn, final Cursor cursor) {
    return new LongKeyVal(txn, cursor);
  }

  @Override
  @SuppressWarnings("unchecked")
  public Iterator<LongKeyVal> iterator() {
    return (Iterator<LongKeyVal>) newIterator();
  }
}
