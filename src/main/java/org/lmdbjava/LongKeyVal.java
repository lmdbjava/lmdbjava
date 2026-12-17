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

/** A {@link KeyVal} whose key is a native-order {@code long}, for a {@link LongDbi}. */
public final class LongKeyVal extends AbstractKeyVal {

  LongKeyVal(final Txn txn, final Cursor cursor) {
    super(txn, cursor);
  }

  /**
   * The key.
   *
   * @return key
   */
  public long key() {
    if (SHOULD_CHECK) {
      cursor.checkNotClosed();
    }
    return cursor.keyAsLong();
  }
}
