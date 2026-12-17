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

/** Shared state and {@link #val()} behaviour for every {@link KeyVal} implementation. */
abstract sealed class AbstractKeyVal implements KeyVal
    permits MemorySegmentKeyVal, LongKeyVal, IntKeyVal {

  final Cursor cursor;
  final MemorySegment ptrKey;
  final MemorySegment ptrVal;
  final Txn txn;

  AbstractKeyVal(final Txn txn, final Cursor cursor) {
    this.cursor = cursor;
    this.ptrKey = cursor.keyVal().pointerKey();
    this.ptrVal = cursor.keyVal().pointerVal();
    this.txn = txn;
  }

  @Override
  public final MemorySegment val() {
    if (SHOULD_CHECK) {
      cursor.checkNotClosed();
    }
    return Segments.out(ptrVal, txn.scope());
  }
}
