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

/**
 * Lightning Memory-Mapped Database (LMDB) for Java, on the Foreign Function and Memory API. Keys
 * and values are {@link java.lang.foreign.MemorySegment}s; an {@link org.lmdbjava2.Env} is created
 * with the {@link java.lang.foreign.Arena} that holds its native memory.
 *
 * <h2>Reading without allocation</h2>
 *
 * <p>Keys and values that LMDB returns lie in its memory map. A segment over one cannot be pointed
 * at the next, so each {@code key()} or {@code val()} call creates a new segment. The JIT removes
 * that allocation only when the segment does not escape: when it is not stored in a field,
 * returned, or passed to code that is not inlined, such as a callback called with several lambdas,
 * a benchmark {@code Blackhole} or {@link java.lang.foreign.MemorySegment#asByteBuffer()}.
 *
 * <p>In hot loops, read through {@link org.lmdbjava2.Entry} instead. A {@link
 * org.lmdbjava2.Cursor}, each entry of a {@link org.lmdbjava2.CursorIterable} and what {@link
 * org.lmdbjava2.Dbi#find} finds are entries, and their reads create nothing:
 *
 * <pre>{@code
 * static final ValueLayout.OfLong BE_LONG = JAVA_LONG_UNALIGNED.withOrder(BIG_ENDIAN);
 *
 * // A scan, keeping a copy of the last value
 * long sum = 0;
 * byte[] last = null;
 * try (CursorIterable it = db.iterate(txn)) {
 *   for (CursorIterable.KeyVal kv : it) {
 *     sum += kv.val(BE_LONG, 0);
 *     last = new byte[(int) kv.valSize()];
 *     kv.copyVal(last, 0); // bytes that must outlive the entry
 *   }
 * }
 *
 * // A callback, which may not be inlined
 * LongAdder total = new LongAdder();
 * db.forEach(txn, e -> total.add(e.val(BE_LONG, 0)));
 *
 * // A lookup
 * Entry found = db.find(txn, key);
 * if (found != null) {
 *   sum += found.val(BE_LONG, 0);
 * }
 * }</pre>
 *
 * <p>Use segments where the Foreign Function and Memory API is wanted, as for {@link
 * java.lang.foreign.MemorySegment#mismatch} or slicing, and the cost of one object per call does
 * not matter. Whichever way they are read, keys and values are valid only as their source
 * documents, and reading one after that may crash the JVM.
 */
package org.lmdbjava2;
