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
import java.util.function.BiConsumer;

/**
 * Receives each entry of a {@link Dbi} iteration, such as {@link MemorySegmentDbi#forEach(Txn,
 * EntryConsumer)}, as a key and a value.
 *
 * <p>The key and value buffers are reused for every entry and point into LMDB-owned memory, so they
 * are only valid during the call to {@link #accept(MemorySegment, MemorySegment)}. Copy them if
 * they are needed afterwards.
 *
 * <p>The key and value are new segments for each entry. They cost nothing while the JIT inlines the
 * consumer, but once one call site sees several consumers they are allocated per entry; {@link
 * MemorySegmentDbi#forEach(Txn, MemorySegmentKeyRange, java.util.function.Consumer)} avoids this.
 */
@FunctionalInterface
public interface EntryConsumer extends BiConsumer<MemorySegment, MemorySegment> {

  /**
   * Receives one entry.
   *
   * @param key the entry's key, valid only during this call
   * @param val the entry's value, valid only during this call
   */
  @Override
  void accept(MemorySegment key, MemorySegment val);
}
