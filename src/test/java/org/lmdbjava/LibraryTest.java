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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.lmdbjava.TestUtils.invokePrivateConstructor;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

/** Test {@link Library}. */
public final class LibraryTest {

  @Test
  void coverPrivateConstructors() {
    invokePrivateConstructor(Library.class);
  }

  @Test
  void extractWithoutContextClassLoader() throws IOException {
    assumeFalse(TargetName.IS_EXTERNAL);
    final Thread thread = Thread.currentThread();
    final ClassLoader context = thread.getContextClassLoader();
    thread.setContextClassLoader(null);
    try {
      final Path extracted = Library.extract(TargetName.RESOLVED_FILENAME);
      assertThat(extracted).isNotEmptyFile();
      assertThat(Files.deleteIfExists(extracted)).isTrue();
    } finally {
      thread.setContextClassLoader(context);
    }
  }

  @Test
  void structureLayouts() {
    assertThat(Library.MDB_VAL.byteSize()).isEqualTo(16L);
    assertThat(Library.MDB_ENVINFO.byteSize()).isEqualTo(40L);
    assertThat(Library.MDB_STAT.byteSize()).isEqualTo(40L);
  }
}
