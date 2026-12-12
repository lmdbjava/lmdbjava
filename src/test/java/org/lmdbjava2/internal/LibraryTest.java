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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.lmdbjava2.TestUtils.invokePrivateConstructor;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.lmdbjava2.LmdbException;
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

  @Test
  void extractRejectsAMissingResourceWithoutLeavingAFile() throws Exception {
    final Path dir = Path.of(Library.EXTRACT_DIR);
    final long before = countExtracted(dir);
    // No dot in the name, so there is no file name extension either
    assertThatThrownBy(() -> Library.extract("org/lmdbjava/native/custom"))
        .isInstanceOf(LmdbException.class)
        .hasMessageContaining("org/lmdbjava/native/custom");
    assertThat(countExtracted(dir)).isEqualTo(before);
  }

  private static long countExtracted(final Path dir) throws Exception {
    try (Stream<Path> files = Files.list(dir)) {
      return files
          .filter(p -> p.getFileName().toString().startsWith("lmdbjava2-native-library-"))
          .count();
    }
  }

  @Test
  void bareNamesAreSearchedOnTheSystemLibraryPath() {
    assertThat(Library.systemName("lmdb")).isEqualTo(System.mapLibraryName("lmdb"));
    assertThat(Library.systemName("liblmdb.so.0")).isEqualTo("liblmdb.so.0");
    assertThat(Library.systemName("lmdb.dll")).isEqualTo("lmdb.dll");
  }

  @Test
  void aFileNameWithADotIsFoundOnTheSystemLibraryPath() {
    // glibc's soname is found by the dynamic linker's search, not in the working directory
    final boolean glibcLinux =
        System.getProperty("os.name").startsWith("Linux")
            && TargetName.RESOLVED_FILENAME.contains("-gnu.");
    assumeTrue(glibcLinux, "Linux with glibc");
    assertThat(Library.lookup("libc.so.6").find("strlen")).isPresent();
  }

  @Test
  void aPathIsLoadedAsAPath() {
    assumeFalse(TargetName.IS_EXTERNAL);
    final File extracted = new File(Library.extract(TargetName.RESOLVED_FILENAME));
    try {
      assertThat(Library.lookup(extracted.getAbsolutePath()).find("mdb_env_create")).isPresent();
    } finally {
      extracted.delete();
    }
  }

  @Test
  void errorMessagesMatchMdbStrerror() {
    for (final int rc : new int[] {0, 2, 22, -30_798, -30_780}) {
      assertThat(Library.strerror(rc))
          .as("code %d", rc)
          .isEqualTo(Library.string(Library.mdb_strerror(rc)));
    }
  }

  @Test
  void windowsSystemMessagesAreReadFromOwnMemory() {
    assumeTrue(Library.WINDOWS, "Windows");
    // ERROR_BAD_EXE_FORMAT: formatted on mdb_strerror's own stack, and contains a %
    assertThat(Library.strerror(193)).startsWith("%1 is not a valid Win32 application");
    assertThat(Library.strerror(-30_798)).contains("MDB_NOTFOUND");
    assertThat(Library.isCrtCode(2)).isTrue();
    assertThat(Library.isCrtCode(193)).isFalse();
  }
}
