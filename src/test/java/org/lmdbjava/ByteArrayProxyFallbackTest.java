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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.lmdbjava.ByteArrayProxy.PROXY_BA;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;

import java.io.File;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * {@link ByteArrayProxy} copies with jnr-ffi when Unsafe cannot be used. This is decided once per
 * class load, so each case runs in a new JVM.
 */
public final class ByteArrayProxyFallbackTest {

  private static final String OK = "fallback-ok";

  @TempDir Path tmp;

  @Test
  void fallsBackWhenUnsafeIsDisabled() throws Exception {
    assertThat(runChild("-D" + UnsafeAccess.DISABLE_UNSAFE_PROP + "=true")).contains(OK);
  }

  @Test
  void fallsBackWhenUnsafeMemoryAccessIsDenied() throws Exception {
    assumeThat(javaFeatureVersion())
        .as("--sun-misc-unsafe-memory-access needs Java 23+")
        .isGreaterThanOrEqualTo(23);
    assertThat(runChild("--sun-misc-unsafe-memory-access=deny")).contains(OK);
  }

  private String runChild(final String option) throws IOException, InterruptedException {
    final List<String> cmd = new ArrayList<>();
    cmd.add(System.getProperty("java.home") + File.separator + "bin" + File.separator + "java");
    if (javaFeatureVersion() >= 9) {
      cmd.addAll(
          Arrays.asList(
              "--add-opens", "java.base/java.nio=ALL-UNNAMED",
              "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED"));
    }
    // The coverage agent, if any, so the child's run of the fallback counts towards coverage
    for (final String arg : ManagementFactory.getRuntimeMXBean().getInputArguments()) {
      if (arg.startsWith("-javaagent:") && arg.contains("jacoco")) {
        cmd.add(arg);
      }
    }
    cmd.add(option);
    cmd.add("-cp");
    cmd.add(System.getProperty("java.class.path"));
    cmd.add(Child.class.getName());
    cmd.add(tmp.resolve("db").toString());
    final File log = tmp.resolve("child.log").toFile();
    final Process process =
        new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(log).start();
    try {
      final boolean exited = process.waitFor(60, TimeUnit.SECONDS);
      final String output = new String(Files.readAllBytes(log.toPath()), UTF_8);
      assertThat(exited).as("child timed out: " + output).isTrue();
      assertThat(process.exitValue()).as(output).isZero();
      return output;
    } finally {
      process.destroyForcibly();
    }
  }

  private static int javaFeatureVersion() {
    final String spec = System.getProperty("java.specification.version");
    return spec.startsWith("1.") ? Integer.parseInt(spec.substring(2)) : Integer.parseInt(spec);
  }

  /** Runs in the child JVM: checks the fallback, then writes and reads values through it. */
  public static final class Child {

    private Child() {}

    public static void main(final String[] args) throws ReflectiveOperationException {
      final Field unsafeCopy = ByteArrayProxy.class.getDeclaredField("UNSAFE_COPY");
      unsafeCopy.setAccessible(true);
      if (unsafeCopy.getBoolean(null)) {
        throw new IllegalStateException("ByteArrayProxy did not fall back from Unsafe");
      }
      try (Env<byte[]> env =
          Env.create(PROXY_BA).setMapSize(4 * 1024 * 1024).open(new File(args[0]), MDB_NOSUBDIR)) {
        final Dbi<byte[]> db = env.openDbi("db", MDB_CREATE);
        final int[] sizes = {0, 1, 256, 257, 8193, 100_000, 3};
        try (Txn<byte[]> txn = env.txnWrite()) {
          for (int i = 0; i < sizes.length; i++) {
            db.put(txn, key(i), value(sizes[i], i));
          }
          txn.commit();
        }
        try (Txn<byte[]> txn = env.txnRead()) {
          for (int i = 0; i < sizes.length; i++) {
            final byte[] found = db.get(txn, key(i));
            if (!Arrays.equals(found, value(sizes[i], i))) {
              throw new IllegalStateException("round trip failed for size " + sizes[i]);
            }
          }
        }
      }
      System.out.println(OK);
    }

    private static byte[] key(final int n) {
      final byte[] key = new byte[300];
      key[0] = (byte) n;
      return key;
    }

    private static byte[] value(final int size, final int seed) {
      final byte[] b = new byte[size];
      for (int i = 0; i < size; i++) {
        b[i] = (byte) (seed + i);
      }
      return b;
    }
  }
}
