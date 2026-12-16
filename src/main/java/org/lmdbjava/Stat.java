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

import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

import java.lang.foreign.MemorySegment;

/**
 * Statistics, as returned by {@link Env#stat()} and {@link Dbi#stat(org.lmdbjava.Txn)}.
 *
 * @param branchPages number of internal (non-leaf) pages
 * @param depth depth (height) of the B-tree
 * @param entries number of data items
 * @param leafPages number of leaf pages
 * @param overflowPages number of overflow pages
 * @param pageSize size of a database page, currently the same for all databases
 */
public record Stat(
    long branchPages, int depth, long entries, long leafPages, long overflowPages, int pageSize) {

  static Stat of(final MemorySegment stat) {
    return new Stat(
        stat.get(JAVA_LONG, 8),
        stat.get(JAVA_INT, 4),
        stat.get(JAVA_LONG, 32),
        stat.get(JAVA_LONG, 16),
        stat.get(JAVA_LONG, 24),
        stat.get(JAVA_INT, 0));
  }
}
