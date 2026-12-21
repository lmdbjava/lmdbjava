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

import static java.lang.Long.BYTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.lmdbjava.Library.RUNTIME;
import static org.lmdbjava.Library.nativePath;
import static org.lmdbjava.Library.pathCharset;
import static org.lmdbjava.TestUtils.invokePrivateConstructor;

import java.io.File;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import org.junit.jupiter.api.Test;
import org.lmdbjava.Library.MDB_envinfo;

/** Test {@link Library}. */
public final class LibraryTest {

  @Test
  void pathsAreUtf8OnWindowsAndInTheFileNameEncodingElsewhere() {
    assertThat(pathCharset(true, "ISO-8859-1")).isEqualTo(StandardCharsets.UTF_8);
    assertThat(pathCharset(false, "ISO-8859-1")).isEqualTo(StandardCharsets.ISO_8859_1);
    assertThat(pathCharset(false, null)).isEqualTo(Charset.defaultCharset());
    assertThat(pathCharset(false, "no-such-charset")).isEqualTo(Charset.defaultCharset());
  }

  @Test
  void nativePathIsAbsoluteAndNulTerminated() {
    final Path path = Paths.get("env");
    final Charset charset =
        pathCharset(TargetName.IS_WINDOWS, System.getProperty("sun.jnu.encoding"));
    final byte[] bytes = nativePath(path);
    assertThat(bytes[bytes.length - 1]).isZero();
    assertThat(new String(bytes, 0, bytes.length - 1, charset))
        .isEqualTo(path.toAbsolutePath().toString());
  }

  @Test
  void coverPrivateConstructors() {
    invokePrivateConstructor(Library.class);
    invokePrivateConstructor(UnsafeAccess.class);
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
    final MDB_envinfo v = new MDB_envinfo(RUNTIME);
    assertThat(v.f0_me_mapaddr.offset()).isEqualTo(0L);
    assertThat(v.f1_me_mapsize.offset()).isEqualTo(BYTES);
  }
}
