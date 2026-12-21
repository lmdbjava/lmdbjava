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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.abort;
import static org.lmdbjava.CopyFlags.MDB_CP_COMPACT;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.Env.Builder.MAX_READERS_DEFAULT;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava.EnvFlags.MDB_NOSYNC;
import static org.lmdbjava.EnvFlags.MDB_NOTLS;
import static org.lmdbjava.EnvFlags.MDB_RDONLY_ENV;
import static org.lmdbjava.TestUtils.DB_1;
import static org.lmdbjava.TestUtils.LMDB_1;
import static org.lmdbjava.TestUtils.bb;
import static org.lmdbjava.TestUtils.getInt;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.lmdbjava.Env.AlreadyClosedException;
import org.lmdbjava.Env.AlreadyOpenException;
import org.lmdbjava.Env.Builder;
import org.lmdbjava.Env.EnvInUseException;
import org.lmdbjava.Env.FileInvalidException;
import org.lmdbjava.Env.InvalidCopyDestinationException;
import org.lmdbjava.Env.MapFullException;
import org.lmdbjava.Txn.BadReaderLockException;

/// Test [Env].
public final class EnvTest {

  private TempDir tempDir;

  @BeforeEach
  void beforeEach() {
    tempDir = new TempDir();
  }

  @AfterEach
  void afterEach() {
    tempDir.cleanup();
  }

  @Test
  void byteUnit() {
    final Path file = tempDir.createTempFile();
    try (Env env =
        Env.builder().maxReaders(1).mapSize(1, ByteUnit.MEBIBYTES).flags(MDB_NOSUBDIR).open(file)) {
      final EnvInfo info = env.info();
      assertThat(info.mapSize()).isEqualTo(ByteUnit.MEBIBYTES.toBytes(1));
    }
  }

  @Test
  void invalidFileNamesTheOtherFileFormat() throws IOException {
    final Path file = tempDir.createTempFile();
    final byte[] notLmdb = new byte[16_384];
    Arrays.fill(notLmdb, (byte) 0x55);
    Files.write(file, notLmdb);
    assertThatThrownBy(() -> Env.builder().flags(MDB_NOSUBDIR).open(file).close())
        .isInstanceOf(FileInvalidException.class)
        .hasMessageContaining(LMDB_1 ? "LMDB 1.x cannot open it" : "LMDB 0.9 cannot open it")
        .hasMessageContaining(LMDB_1 ? "mdb_load" : "1.x release of org.lmdbjava:native");
  }

  @Test
  void cannotChangeMapSizeAfterOpen() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Builder builder = Env.builder().maxReaders(1).flags(MDB_NOSUBDIR);
              try (Env ignored = builder.flags(MDB_NOSUBDIR).open(file)) {
                builder.mapSize(1);
              }
            })
        .isInstanceOf(AlreadyOpenException.class);
  }

  @Test
  void cannotChangePermissionsAfterOpen() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              //noinspection OctalInteger
              final Builder builder = Env.builder().filePermissions(0_666).flags(MDB_NOSUBDIR);
              try (Env ignored = builder.flags(MDB_NOSUBDIR).open(file)) {
                //noinspection OctalInteger
                builder.filePermissions(0_664);
              }
            })
        .isInstanceOf(AlreadyOpenException.class);
  }

  @Test
  void cannotChangeMaxDbsAfterOpen() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Builder builder = Env.builder().maxReaders(1).flags(MDB_NOSUBDIR);
              try (Env ignored = builder.flags(MDB_NOSUBDIR).open(file)) {
                builder.maxDbs(1);
              }
            })
        .isInstanceOf(AlreadyOpenException.class);
  }

  @Test
  void cannotChangeMaxReadersAfterOpen() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Builder builder = Env.builder().maxReaders(1).flags(MDB_NOSUBDIR);
              try (Env ignored = builder.flags(MDB_NOSUBDIR).open(file)) {
                builder.maxReaders(1);
              }
            })
        .isInstanceOf(AlreadyOpenException.class);
  }

  @Test
  void cannotCopyOnceClosed() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Env env = Env.builder().maxReaders(1).flags(MDB_NOSUBDIR).open(file);
              env.close();
              env.copy(file.resolveSibling(file.getFileName() + ".copy"));
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void cannotInfoOnceClosed() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Env env = Env.builder().maxReaders(1).flags(MDB_NOSUBDIR).open(file);
              env.close();
              env.info();
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void builderOpensAfterFailedOpen() throws IOException {
    final Path dir = tempDir.createTempFile();
    final Builder builder = Env.builder().maxReaders(1);
    assertThatThrownBy(() -> builder.open(dir)).isInstanceOf(LmdbNativeException.class);
    Files.createDirectory(dir);
    try (Env env = builder.open(dir)) {
      assertThat(env.isClosed()).isFalse();
    }
  }

  @Test
  void cannotOpenTwice() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Builder builder = Env.builder().maxReaders(1).flags(MDB_NOSUBDIR);
              builder.open(file).close();
              //noinspection resource // This will fail to open
              builder.open(file);
            })
        .isInstanceOf(AlreadyOpenException.class);
  }

  @Test
  void cannotOverflowMapSize() {
    assertThatThrownBy(
            () -> {
              final Builder builder = Env.builder().maxReaders(1);
              final int mb = 1_024 * 1_024;
              //noinspection NumericOverflow // Intentional overflow
              final int size = mb * 2_048; // as per issue 18
              builder.mapSize(size);
            })
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void negativeMapSize() {
    assertThatThrownBy(
            () -> {
              final Builder builder = Env.builder().maxReaders(1);
              builder.mapSize(-1);
            })
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void negativeMapSize2() {
    assertThatThrownBy(
            () -> {
              final Builder builder = Env.builder().maxReaders(1);
              builder.mapSize(-1, ByteUnit.MEBIBYTES);
            })
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void cannotReaderCheckOnceClosed() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Env env = Env.builder().maxReaders(1).flags(MDB_NOSUBDIR).open(file);
              env.close();
              env.readerCheck();
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void cannotSetMapSizeOnceClosed() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Env env = Env.builder().maxReaders(1).flags(MDB_NOSUBDIR).open(file);
              env.close();
              env.setMapSize(256, ByteUnit.KIBIBYTES);
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void cannotStatOnceClosed() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Env env = Env.builder().maxReaders(1).flags(MDB_NOSUBDIR).open(file);
              env.close();
              env.stat();
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void cannotSyncOnceClosed() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Env env = Env.builder().maxReaders(1).flags(MDB_NOSUBDIR).open(file);
              env.close();
              env.sync(false);
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void copyDirectoryBased() {
    final Path dest = tempDir.createTempDir();
    assertThat(Files.exists(dest)).isTrue();
    assertThat(Files.isDirectory(dest)).isTrue();
    assertThat(FileUtil.count(dest)).isEqualTo(0);
    final Path src = tempDir.createTempDir();
    try (Env env = Env.builder().maxReaders(1).open(src)) {
      env.copy(dest, MDB_CP_COMPACT);
      assertThat(FileUtil.count(dest)).isEqualTo(1);
    }
  }

  @Test
  void copyDirectoryBased_noFlags() {
    final Path dest = tempDir.createTempDir();
    assertThat(Files.exists(dest)).isTrue();
    assertThat(Files.isDirectory(dest)).isTrue();
    assertThat(FileUtil.count(dest)).isEqualTo(0);
    final Path src = tempDir.createTempDir();
    try (Env env = Env.builder().maxReaders(1).open(src)) {
      env.copy(dest);
      assertThat(FileUtil.count(dest)).isEqualTo(1);
    }
  }

  @Test
  void opensAndCopiesNonAsciiPaths() {
    final Path src = nonAsciiDir("src");
    final Path dest = nonAsciiDir("dest");
    try (Env env = Env.builder().maxReaders(1).open(src)) {
      env.copy(dest);
    }
    assertThat(src.resolve("data.mdb")).exists();
    assertThat(dest.resolve("data.mdb")).exists();
  }

  private Path nonAsciiDir(final String prefix) {
    final Path parent = tempDir.createTempDir();
    try {
      return Files.createDirectory(parent.resolve(prefix + "-\u00fc"));
    } catch (final InvalidPathException e) {
      return abort("The platform encoding cannot name a non-ASCII file");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Test
  void copyDirectoryRejectsFileDestination() {
    assertThatThrownBy(
            () -> {
              final Path dest = tempDir.createTempDir();
              FileUtil.deleteDir(dest);
              final Path src = tempDir.createTempDir();
              try (Env env = Env.builder().maxReaders(1).open(src)) {
                env.copy(dest, MDB_CP_COMPACT);
              }
            })
        .isInstanceOf(InvalidCopyDestinationException.class);
  }

  @Test
  void copyDirectoryRejectsMissingDestination() {
    assertThatThrownBy(
            () -> {
              final Path dest = tempDir.createTempDir();
              try {
                Files.delete(dest);
                final Path src = tempDir.createTempDir();
                try (Env env = Env.builder().maxReaders(1).open(src)) {
                  env.copy(dest, MDB_CP_COMPACT);
                }
              } catch (final IOException e) {
                throw new UncheckedIOException(e);
              }
            })
        .isInstanceOf(InvalidCopyDestinationException.class);
  }

  @Test
  void copyDirectoryRejectsNonEmptyDestination() {
    assertThatThrownBy(
            () -> {
              final Path dest = tempDir.createTempDir();
              try {
                final Path subDir = dest.resolve("hello");
                Files.createDirectory(subDir);
                assertThat(Files.isDirectory(subDir)).isTrue();
                final Path src = tempDir.createTempDir();
                try (Env env = Env.builder().maxReaders(1).open(src)) {
                  env.copy(dest, MDB_CP_COMPACT);
                }
              } catch (final IOException e) {
                throw new UncheckedIOException(e);
              }
            })
        .isInstanceOf(InvalidCopyDestinationException.class);
  }

  @Test
  void copyFileBased() {
    final Path dest = tempDir.createTempFile();
    assertThat(Files.exists(dest)).isFalse();
    final Path src = tempDir.createTempFile();
    try (Env env = Env.builder().maxReaders(1).flags(MDB_NOSUBDIR).open(src)) {
      env.copy(dest, MDB_CP_COMPACT);
    }
    assertThat(FileUtil.size(dest)).isGreaterThan(0L);
  }

  @Test
  void copyFileRejectsExistingDestination() {
    assertThatThrownBy(
            () -> {
              final Path dest = tempDir.createTempFile();
              Files.createFile(dest);
              assertThat(Files.exists(dest)).isTrue();
              final Path src = tempDir.createTempFile();
              try (Env env = Env.builder().maxReaders(1).flags(MDB_NOSUBDIR).open(src)) {
                env.copy(dest, MDB_CP_COMPACT);
              }
            })
        .isInstanceOf(InvalidCopyDestinationException.class);
  }

  @Test
  void createAsDirectory() {
    final Path dest = tempDir.createTempDir();
    final Env env = Env.builder().maxReaders(1).open(dest);
    assertThat(Files.isDirectory(dest)).isTrue();
    env.sync(false);
    env.close();
    assertThat(env.isClosed()).isTrue();
    env.close(); // safe to repeat
  }

  @Test
  void createAsFile() {
    final Path file = tempDir.createTempFile();
    try (Env env =
        Env.builder()
            .mapSize(1, ByteUnit.MEBIBYTES)
            .maxDbs(1)
            .maxReaders(1)
            .flags(MDB_NOSUBDIR)
            .open(file)) {
      env.sync(true);
      assertThat(Files.isRegularFile(file)).isTrue();
    }
  }

  @Test
  void detectTransactionThreadViolation() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              try (Env env = Env.builder().maxReaders(1).flags(MDB_NOSUBDIR).open(file);
                  Txn first = env.txnRead()) {
                env.txnRead();
              }
            })
        .isInstanceOf(BadReaderLockException.class);
  }

  @Test
  void info() {
    final Path file = tempDir.createTempFile();
    try (Env env =
        Env.builder()
            .maxReaders(4)
            .mapSize(123_456)
            .flags(MDB_NOSUBDIR)
            .flags(MDB_NOSUBDIR)
            .open(file)) {
      final EnvInfo info = env.info();
      assertThat(info).isNotNull();
      assertThat(info.lastPageNumber()).isEqualTo(1L);
      assertThat(info.lastTransactionId()).isEqualTo(0L);
      if (LMDB_1) {
        assertThat(info.mapAddress()).isNotZero();
      } else {
        assertThat(info.mapAddress()).isZero();
      }
      assertThat(info.mapSize()).isEqualTo(123_456L);
      assertThat(info.maxReaders()).isEqualTo(4);
      assertThat(info.numReaders()).isEqualTo(0);
      assertThat(info.toString()).contains("maxReaders=");
      if (LMDB_1) {
        assertThat(env.maxKeySize()).isGreaterThan(511);
      } else {
        assertThat(env.maxKeySize()).isEqualTo(511);
      }
    }
  }

  @Test
  void mapFull() {
    assertThatThrownBy(
            () -> {
              final Path dir = tempDir.createTempDir();
              final byte[] k = new byte[500];
              final MemorySegment key = Arena.ofAuto().allocate(500);
              final MemorySegment val = Arena.ofAuto().allocate(1_024);
              final Random rnd = new Random();
              try (Env env =
                  Env.builder().maxReaders(1).mapSize(8, ByteUnit.MEBIBYTES).maxDbs(1).open(dir)) {
                final Dbi db =
                    env.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();
                //noinspection InfiniteLoopStatement // Needs infinite loop to fill the env
                for (; ; ) {
                  rnd.nextBytes(k);
                  MemorySegment.copy(k, 0, key, JAVA_BYTE, 0, k.length);
                  db.put(key, val);
                }
              }
            })
        .isInstanceOf(MapFullException.class);
  }

  @Test
  void readOnlySupported() {
    final Path dir = tempDir.createTempDir();
    try (Env rwEnv = Env.builder().maxReaders(1).open(dir)) {
      final Dbi rwDb = rwEnv.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();
      rwDb.put(bb(1), bb(42));
    }
    try (Env roEnv = Env.builder().maxReaders(1).flags(MDB_RDONLY_ENV).open(dir)) {
      final Dbi roDb =
          roEnv.dbiBuilder().name(DB_1).defaultComparator().flags(DbiFlagSet.empty()).open();
      try (Txn roTxn = roEnv.txnRead()) {
        assertThat(roDb.get(roTxn, bb(1))).isNotNull();
      }
    }
  }

  @Test
  void setMapSizeDeniedWithOpenTxn() {
    try (Env env = Env.builder().mapSize(256, ByteUnit.KIBIBYTES).open(tempDir.createTempDir())) {
      try (Txn txn = env.txnRead()) {
        assertThatThrownBy(() -> env.setMapSize(512, ByteUnit.KIBIBYTES))
            .isInstanceOf(EnvInUseException.class);
      }
      env.setMapSize(512, ByteUnit.KIBIBYTES);
      assertThat(env.info().mapSize()).isEqualTo(512 * 1_024L);
    }
  }

  @Test
  void setMapSize() {
    final Path dir = tempDir.createTempDir();
    final byte[] k = new byte[500];
    final MemorySegment key = Arena.ofAuto().allocate(500);
    final MemorySegment val = Arena.ofAuto().allocate(1_024);
    final Random rnd = new Random();
    try (Env env =
        Env.builder().maxReaders(1).mapSize(256, ByteUnit.KIBIBYTES).maxDbs(1).open(dir)) {
      final Dbi db = env.dbiBuilder().name(DB_1).defaultComparator().flags(MDB_CREATE).open();

      db.put(bb(1), bb(42));
      boolean mapFullExThrown = false;
      try {
        for (int i = 0; i < 70; i++) {
          rnd.nextBytes(k);
          MemorySegment.copy(k, 0, key, JAVA_BYTE, 0, k.length);
          db.put(key, val);
        }
      } catch (final MapFullException mfE) {
        mapFullExThrown = true;
      }
      assertThat(mapFullExThrown).isTrue();

      assertThatThrownBy(
              () -> {
                env.setMapSize(-1, ByteUnit.KIBIBYTES);
              })
          .isInstanceOf(IllegalArgumentException.class);

      assertThatThrownBy(
              () -> {
                env.setMapSize(-1);
              })
          .isInstanceOf(IllegalArgumentException.class);

      env.setMapSize(1024, ByteUnit.KIBIBYTES);

      try (Txn roTxn = env.txnRead()) {
        final MemorySegment segment = db.get(roTxn, bb(1));
        assertThat(segment).isNotNull();
        assertThat(getInt(segment)).isEqualTo(42);
      }

      mapFullExThrown = false;
      try {
        for (int i = 0; i < 70; i++) {
          rnd.nextBytes(k);
          MemorySegment.copy(k, 0, key, JAVA_BYTE, 0, k.length);
          db.put(key, val);
        }
      } catch (final MapFullException mfE) {
        mapFullExThrown = true;
      }
      assertThat(mapFullExThrown).isFalse();
    }
  }

  @Test
  void stats() {
    final Path file = tempDir.createTempFile();
    try (Env env = Env.builder().maxReaders(1).flags(MDB_NOSUBDIR).open(file)) {
      final Stat stat = env.stat();
      assertThat(stat).isNotNull();
      assertThat(stat.branchPages()).isEqualTo(0L);
      assertThat(stat.depth()).isEqualTo(0);
      assertThat(stat.entries()).isEqualTo(0L);
      assertThat(stat.leafPages()).isEqualTo(0L);
      assertThat(stat.overflowPages()).isEqualTo(0L);
      assertThat(stat.pageSize() % 4_096).isEqualTo(0);
      assertThat(stat.toString()).contains("pageSize=");
    }
  }

  @Test
  void testDefaultOpen() {
    final Path dir = tempDir.createTempDir();
    try (Env env = Env.builder().mapSize(10, ByteUnit.MEBIBYTES).open(dir)) {
      final EnvInfo info = env.info();
      assertThat(info.maxReaders()).isEqualTo(MAX_READERS_DEFAULT);
      final Dbi db = env.dbiBuilder().name("test").defaultComparator().flags(MDB_CREATE).open();
      db.put(Arena.ofAuto().allocate(1), Arena.ofAuto().allocate(1));
    }
  }

  @Test
  void testDefaultOpenNoName1() {
    final Path dir = tempDir.createTempDir();
    try (Env env = Env.builder().mapSize(10, ByteUnit.MEBIBYTES).open(dir)) {
      final EnvInfo info = env.info();
      assertThat(info.maxReaders()).isEqualTo(MAX_READERS_DEFAULT);
      final Dbi db =
          env.dbiBuilder().name((String) null).defaultComparator().flags(MDB_CREATE).open();
      db.put(bb("abc"), Arena.ofAuto().allocate(1));
      db.put(bb("def"), Arena.ofAuto().allocate(1));

      // As this is the unnamed database it returns all keys in the unnamed db
      final List<byte[]> dbiNamesBytes = env.dbiNames();
      assertThat(dbiNamesBytes).hasSize(2);
      assertThat(dbiNamesBytes.get(0)).isEqualTo("abc".getBytes(Env.DEFAULT_NAME_CHARSET));
      assertThat(dbiNamesBytes.get(1)).isEqualTo("def".getBytes(Env.DEFAULT_NAME_CHARSET));

      final List<String> dbiNames = env.dbiNames(Env.DEFAULT_NAME_CHARSET);
      assertThat(dbiNames).hasSize(2);
      assertThat(dbiNames.get(0)).isEqualTo("abc");
      assertThat(dbiNames.get(1)).isEqualTo("def");
    }
  }

  @Test
  void testDefaultOpenNoName2() {
    final Path dir = tempDir.createTempDir();
    try (Env env = Env.builder().mapSize(10, ByteUnit.MEBIBYTES).open(dir)) {
      final EnvInfo info = env.info();
      assertThat(info.maxReaders()).isEqualTo(MAX_READERS_DEFAULT);
      final Dbi db =
          env.dbiBuilder().name((byte[]) null).defaultComparator().flags(MDB_CREATE).open();
      db.put(bb("abc"), Arena.ofAuto().allocate(1));
      db.put(bb("def"), Arena.ofAuto().allocate(1));

      // As this is the unnamed database it returns all keys in the unnamed db
      final List<byte[]> dbiNames = env.dbiNames();
      assertThat(dbiNames).hasSize(2);
      assertThat(dbiNames.get(0)).isEqualTo("abc".getBytes(Env.DEFAULT_NAME_CHARSET));
      assertThat(dbiNames.get(1)).isEqualTo("def".getBytes(Env.DEFAULT_NAME_CHARSET));
    }
  }

  @Test
  void flags() {
    final Path file = tempDir.createTempFile();
    try (Env env =
        Env.builder()
            .mapSize(1, ByteUnit.MEBIBYTES)
            .maxDbs(1)
            .maxReaders(1)
            .flags((EnvFlagSet) null) // No-op
            .flags((EnvFlags) null) // No-op
            .flags((EnvFlags[]) null) // No-op
            .flags(MDB_NOSYNC) // Will be overwritten
            .flags(EnvFlagSet.of(Arrays.asList(MDB_NOSUBDIR, MDB_NOTLS)))
            .open(file)) {
      env.sync(true);
      assertThat(Files.isRegularFile(file)).isTrue();
      assertThat(env.getEnvFlagSet().flags())
          .containsExactlyInAnyOrderElementsOf(EnvFlagSet.of(MDB_NOSUBDIR, MDB_NOTLS).flags());
    }
  }

  @Test
  void setEnvFlags2() {
    final Path dir = tempDir.createTempDir();
    try (Env env =
        Env.builder()
            .mapSize(1, ByteUnit.MEBIBYTES)
            .maxDbs(1)
            .maxReaders(1)
            .flags(MDB_NOSUBDIR, MDB_NOTLS)
            .flags(EnvFlagSet.of(Collections.emptySet())) // Clears them
            .open(dir)) {
      env.sync(true);
      assertThat(env.getEnvFlagSet().flags()).isEmpty();
      assertThat(Files.isDirectory(dir));
    }
  }

  @Test
  void setEnvFlags_null1() {
    final Path file = tempDir.createTempFile();
    // MDB_NOSUBDIR is cleared out so it will error as file is a file not a dir
    Assertions.assertThatThrownBy(
            () -> {
              try (Env env =
                  Env.builder()
                      .mapSize(1, ByteUnit.MEBIBYTES)
                      .maxDbs(1)
                      .maxReaders(1)
                      .flags(MDB_NOSUBDIR)
                      .flags((EnvFlags[]) null) // Clears the flags
                      .open(file)) {}
            })
        .isInstanceOf(LmdbNativeException.class);
  }

  @Test
  void setEnvFlags_null2() {
    final Path file = tempDir.createTempFile();
    // MDB_NOSUBDIR is cleared out so it will error as file is a file not a dir
    Assertions.assertThatThrownBy(
            () -> {
              try (Env env =
                  Env.builder()
                      .mapSize(1, ByteUnit.MEBIBYTES)
                      .maxDbs(1)
                      .maxReaders(1)
                      .flags(MDB_NOSUBDIR)
                      .flags((EnvFlags) null) // Clears the flags
                      .open(file)) {}
            })
        .isInstanceOf(LmdbNativeException.class);
  }

  @Test
  void setEnvFlags_null3() {
    final Path file = tempDir.createTempFile();
    // MDB_NOSUBDIR is cleared out so it will error as file is a file not a dir
    Assertions.assertThatThrownBy(
            () -> {
              try (Env env =
                  Env.builder()
                      .mapSize(1, ByteUnit.MEBIBYTES)
                      .maxDbs(1)
                      .maxReaders(1)
                      .flags(MDB_NOSUBDIR)
                      .flags((EnvFlagSet) null) // Clears the flags
                      .open(file)) {}
            })
        .isInstanceOf(LmdbNativeException.class);
  }
}
