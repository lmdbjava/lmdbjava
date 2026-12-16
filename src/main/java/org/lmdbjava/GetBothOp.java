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
 * Operations for {@link Cursor#get(java.lang.foreign.MemorySegment,
 * java.lang.foreign.MemorySegment, GetBothOp)}, which position at a key and value. Only for {@link
 * DbiFlags#MDB_DUPSORT}.
 *
 * <p>Unlike most other LMDB enums, this enum is not bit masked.
 */
public enum GetBothOp {

  /** Position at key/data pair. */
  MDB_GET_BOTH(2),
  /** Position at key, nearest data. */
  MDB_GET_BOTH_RANGE(3);

  private final int code;

  GetBothOp(final int code) {
    this.code = code;
  }

  int getCode() {
    return code;
  }
}
