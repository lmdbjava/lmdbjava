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

import java.util.Map;
import org.junit.jupiter.api.Test;

final class SystemPropertiesTest {

  private static String problem(final Map<String, String> properties) {
    return SystemProperties.problem(properties::get);
  }

  @Test
  void acceptsCurrentProperties() {
    assertThat(problem(Map.of())).isNull();
    assertThat(problem(Map.of(SystemProperties.CHECKS, "all"))).isNull();
    assertThat(problem(Map.of(SystemProperties.CHECKS, "none"))).isNull();
    assertThat(problem(Map.of(SystemProperties.LIBRARY_PATH, "lmdb", "lmdbjava.bench.dir", "/x")))
        .isNull();
  }

  @Test
  void rejectsRetiredProperties() {
    assertThat(problem(Map.of("lmdbjava.disable.checks", "true")))
        .isEqualTo("lmdbjava.disable.checks is no longer read: set lmdbjava.checks=none instead");
    assertThat(problem(Map.of("lmdbjava.native.lib", "lmdb")))
        .isEqualTo("lmdbjava.native.lib is no longer read: set lmdbjava.library.path instead");
    assertThat(problem(Map.of("lmdbjava.disable.unsafe", "true")))
        .isEqualTo("lmdbjava.disable.unsafe is no longer read: LmdbJava no longer uses Unsafe");
    for (final String retired :
        new String[] {
          "lmdbjava.embedded.lib", "lmdbjava.extract.dir", "lmdbjava.range.address.threshold"
        }) {
      assertThat(problem(Map.of(retired, "x"))).startsWith(retired + " is no longer read");
    }
  }

  @Test
  void rejectsInvalidChecks() {
    assertThat(problem(Map.of(SystemProperties.CHECKS, "off")))
        .isEqualTo("lmdbjava.checks must be all or none: off");
  }

  @Test
  void checksByDefault() {
    assertThat(System.getProperty(SystemProperties.CHECKS)).isNull();
    assertThat(Env.SHOULD_CHECK).isTrue();
  }
}
