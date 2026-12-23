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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

/// Tests the default comparator [CursorIterable] uses for range bounds.
final class DefaultComparatorTest {

  private TempDir tempDir;
  private Env env;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    env = Env.builder().mapSize(1, ByteUnit.MEBIBYTES).maxDbs(1).open(tempDir.createTempDir());
  }

  @AfterEach
  void after() {
    env.close();
    tempDir.cleanup();
  }
}
