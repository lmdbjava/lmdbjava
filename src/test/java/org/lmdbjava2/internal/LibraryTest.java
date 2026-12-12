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
package org.lmdbjava2.internal;

import static java.lang.foreign.MemoryLayout.PathElement.groupElement;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.lmdbjava2.TestUtils.invokePrivateConstructor;

import java.io.File;
import org.junit.jupiter.api.Test;
import org.lmdbjava2.TargetName;

/** Test {@link Library}. */
public final class LibraryTest {

  @Test
  void coverPrivateConstructors() {
    invokePrivateConstructor(Library.class);
  }

  @Test
  void extractWithoutContextClassLoader() {
    assumeFalse(TargetName.IS_EXTERNAL);
    final Thread thread = Thread.currentThread();
    final ClassLoader context = thread.getContextClassLoader();
    thread.setContextClassLoader(null);
    try {
      final File extracted = new File(Library.extract(TargetName.RESOLVED_FILENAME));
      assertThat(extracted).isNotEmpty();
      assertThat(extracted.delete()).isTrue();
    } finally {
      thread.setContextClassLoader(context);
    }
  }

  @Test
  void structureFieldOrder() {
    assertThat(Library.MDB_ENVINFO.byteOffset(groupElement("me_mapaddr"))).isZero();
    assertThat(Library.MDB_ENVINFO.byteOffset(groupElement("me_mapsize"))).isEqualTo(Long.BYTES);
  }
}
