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

import static org.lmdbjava.Env.SHOULD_CHECK;

import java.lang.foreign.MemorySegment;

/** A {@link KeyVal} whose key is a {@link MemorySegment}, for {@link Dbi}. */
public final class MemorySegmentKeyVal extends AbstractKeyVal {

  MemorySegmentKeyVal(final Txn txn, final Cursor cursor) {
    super(txn, cursor);
  }

  /**
   * The key.
   *
   * @return key
   */
  public MemorySegment key() {
    if (SHOULD_CHECK) {
      cursor.checkNotClosed();
    }
    return Segments.out(ptrKey, txn.scope());
  }

  /**
   * The key, as a native-order long, as {@link Cursor#keyAsLong()}.
   *
   * @return key
   * @throws IllegalStateException if the database was not opened with {@link
   *     DbiFlags#MDB_INTEGERKEY}, or if the key is not exactly {@link Long#BYTES} long
   */
  public long keyAsLong() {
    if (SHOULD_CHECK) {
      cursor.checkNotClosed();
    }
    return cursor.keyAsLong();
  }
}
