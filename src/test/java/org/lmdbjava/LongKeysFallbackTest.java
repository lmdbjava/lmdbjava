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
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_INTEGERKEY;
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
 * The long key path uses direct memory stores where it can and jnr-ffi pointers otherwise. The
 * strategy is chosen once per class load, so the fallback is exercised in a new JVM.
 */
public final class LongKeysFallbackTest {

  private static final String OK = "long-keys-fallback-ok";

  @TempDir Path tmp;

  @Test
  void longKeysWorkWhenUnsafeIsDisabled() throws Exception {
    assertThat(runChild("-D" + UnsafeAccess.DISABLE_UNSAFE_PROP + "=true")).contains(OK);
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

  /** Runs in the child JVM: round trips long keys through the non-Unsafe strategy. */
  public static final class Child {

    private Child() {}

    public static void main(final String[] args) {
      try (Env<ByteBuffer> env =
          Env.create(ByteBufferProxy.PROXY_OPTIMAL)
              .setMapSize(1024 * 1024)
              .setMaxDbs(1)
              .open(new File(args[0]), MDB_NOSUBDIR)) {
        final Dbi<ByteBuffer> db =
            env.createDbi()
                .setDbName("db")
                .withDefaultComparator()
                .setDbiFlags(MDB_CREATE, MDB_INTEGERKEY)
                .open();
        final ByteBuffer val = allocateDirect(8).putLong(0, 4242);
        db.put(42L, val);

        try (Txn<ByteBuffer> txn = env.txnRead()) {
          final ByteBuffer found = db.get(txn, 42L);
          if (found == null || found.getLong(0) != 4242) {
            throw new IllegalStateException("round trip failed: " + found);
          }
        }
        // The jnr path must encode identically to the buffer path, or ordering would differ
        try (Txn<ByteBuffer> txn = env.txnRead();
            Cursor<ByteBuffer> cursor = db.openCursor(txn)) {
          if (!cursor.get(42L, GetOp.MDB_SET_KEY) || cursor.keyAsLong() != 42L) {
            throw new IllegalStateException("cursor round trip failed");
          }
        }
      }
      System.out.println(OK);
    }
  }
}
