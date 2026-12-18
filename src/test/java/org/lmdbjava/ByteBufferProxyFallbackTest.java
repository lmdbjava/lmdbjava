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

import static java.nio.ByteBuffer.allocateDirect;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * {@link ByteBufferProxy#PROXY_OPTIMAL} falls back to {@link ByteBufferProxy#PROXY_SAFE} when
 * Unsafe cannot be used. The proxy is chosen once per class load, so each case runs in a new JVM.
 */
public final class ByteBufferProxyFallbackTest {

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

  /** Runs in the child JVM: checks the fallback, then writes and reads a value through it. */
  public static final class Child {

    private Child() {}

    public static void main(final String[] args) {
      if (ByteBufferProxy.PROXY_OPTIMAL != ByteBufferProxy.PROXY_SAFE) {
        throw new IllegalStateException("PROXY_OPTIMAL did not fall back to PROXY_SAFE");
      }
      try (Env<ByteBuffer> env =
          Env.builder(ByteBufferProxy.PROXY_OPTIMAL)
              .mapSize(1024 * 1024)
              .open(new File(args[0]), MDB_NOSUBDIR)) {
        final Dbi<ByteBuffer> db = env.openDbi("db", MDB_CREATE);
        final ByteBuffer key = allocateDirect(8).putLong(0, 42);
        final ByteBuffer val = allocateDirect(8).putLong(0, 4242);
        db.put(key, val);
        try (Txn<ByteBuffer> txn = env.txnRead()) {
          final ByteBuffer found = db.get(txn, key);
          if (found == null || found.getLong(0) != 4242) {
            throw new IllegalStateException("round trip failed: " + found);
          }
        }
        // Long enough to pass the range's address threshold, so its end is found by address
        for (long i = 0; i < 200; i++) {
          db.put(allocateDirect(8).putLong(0, i), allocateDirect(8).putLong(0, i));
        }
        final KeyRange<ByteBuffer> range =
            KeyRange.builder()
                .startInclusive(allocateDirect(8).putLong(0, 10))
                .stopExclusive(allocateDirect(8).putLong(0, 150))
                .build();
        long expected = 10;
        try (Txn<ByteBuffer> txn = env.txnRead();
            CursorIterable<ByteBuffer> it = db.iterate(txn, range)) {
          for (final CursorIterable.KeyVal<ByteBuffer> kv : it) {
            if (kv.key().getLong(0) != expected++) {
              throw new IllegalStateException("range out of order at " + (expected - 1));
            }
          }
        }
        if (expected != 150) {
          throw new IllegalStateException("range ended at " + expected);
        }
      }
      System.out.println(OK);
    }
  }
}
