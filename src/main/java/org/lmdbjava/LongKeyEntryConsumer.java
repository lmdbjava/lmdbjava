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

/**
 * Receives each entry of a {@link Dbi} iteration, such as {@link Dbi#forEachLongKey(Txn,
 * LongKeyEntryConsumer)}, as a primitive {@code long} key and a value.
 *
 * <p>Only for a {@link DbiFlags#MDB_INTEGERKEY} database whose keys are 8 bytes.
 *
 * <p>The value buffer is reused for every entry and points into LMDB-owned memory, so it is only
 * valid during the call to {@link #accept(long, Object)}. Copy it if it is needed afterwards. The
 * key is a primitive, so it has no such restriction.
 *
 * @param <T> buffer type
 */
@FunctionalInterface
public interface LongKeyEntryConsumer<T> {

  /**
   * Receives one entry.
   *
   * @param key the entry's key
   * @param val the entry's value, valid only during this call
   */
  void accept(long key, T val);
}
