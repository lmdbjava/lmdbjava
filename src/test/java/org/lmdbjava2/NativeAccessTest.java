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
package org.lmdbjava2;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Checks the native access the bindings need, in a child JVM. */
public final class NativeAccessTest {

  private static final String RESTRICTED = "restricted method";

  /** Loads the bindings and calls into LMDB, for the child JVM. */
  public static final class Child {

    private Child() {}

    /**
     * Prints the LMDB version.
     *
     * @param args unused
     */
    public static void main(final String[] args) {
      final Meta.Version v = Meta.version();
      System.out.println("LMDB " + v.major + "." + v.minor + "." + v.patch);
    }
  }

  @Test
  void noWarningWhenNativeAccessIsEnabled() throws Exception {
    final Result r = run("--enable-native-access=ALL-UNNAMED");
    assertThat(r.exit).as(r.output).isZero();
    assertThat(r.output).startsWith("LMDB ").doesNotContain(RESTRICTED);
  }

  @Test
  void warnsOrRefusesWithoutNativeAccess() throws Exception {
    // Java 22 to 25 warn; a later release may refuse instead
    final Result r = run();
    assertThat(r.exit != 0 || r.output.contains(RESTRICTED)).as(r.output).isTrue();
  }

  private record Result(int exit, String output) {}

  private static Result run(final String... jvmArgs) throws IOException, InterruptedException {
    final List<String> cmd = new ArrayList<>();
    cmd.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    cmd.addAll(List.of(jvmArgs));
    for (final String p : new String[] {"lmdbjava.native.lib", "lmdbjava.embedded.lib"}) {
      final String value = System.getProperty(p);
      if (value != null) {
        cmd.add("-D" + p + "=" + value);
      }
    }
    cmd.add("-cp");
    cmd.add(System.getProperty("java.class.path"));
    cmd.add(Child.class.getName());
    final Process process = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    final String output = new String(process.getInputStream().readAllBytes(), UTF_8);
    if (!process.waitFor(60, SECONDS)) {
      process.destroyForcibly();
      throw new IllegalStateException("Child JVM timed out: " + output);
    }
    return new Result(process.exitValue(), output);
  }
}
