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
package org.lmdbjava2;

import java.util.function.Consumer;

/**
 * Receives each entry of a {@link Dbi} iteration, such as {@link Dbi#forEach(Txn, EntryConsumer)}.
 *
 * <p>The same {@link Entry} is passed for every entry, updated each time, and what it reads lies in
 * LMDB's memory, so it is valid only during the call to {@link #accept(Entry)}: copy a key or value
 * needed afterwards. Reading through the {@link Entry} methods such as {@link
 * Entry#val(java.lang.foreign.ValueLayout.OfLong, long)} creates nothing, even when the call is not
 * inlined; {@link Entry#key()} and {@link Entry#val()} create a segment each time.
 */
@FunctionalInterface
public interface EntryConsumer extends Consumer<Entry> {

  /**
   * Receives one entry.
   *
   * @param entry the entry, valid only during this call
   */
  @Override
  void accept(Entry entry);
}
