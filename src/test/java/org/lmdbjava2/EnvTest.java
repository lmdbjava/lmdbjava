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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava2.CopyFlags.MDB_CP_COMPACT;
import static org.lmdbjava2.DbiFlags.MDB_CREATE;
import static org.lmdbjava2.Env.Builder.MAX_READERS_DEFAULT;
import static org.lmdbjava2.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava2.EnvFlags.MDB_NOSYNC;
import static org.lmdbjava2.EnvFlags.MDB_NOTLS;
import static org.lmdbjava2.EnvFlags.MDB_RDONLY_ENV;
import static org.lmdbjava2.TestUtils.ARENA;
import static org.lmdbjava2.TestUtils.DB_1;
import static org.lmdbjava2.TestUtils.LMDB_1;
import static org.lmdbjava2.TestUtils.bb;
import static org.lmdbjava2.TestUtils.getInt;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.MemorySegment;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.lmdbjava2.Env.AlreadyClosedException;
import org.lmdbjava2.Env.AlreadyOpenException;
import org.lmdbjava2.Env.Builder;
import org.lmdbjava2.Env.InvalidCopyDestination;
import org.lmdbjava2.Env.MapFullException;
import org.lmdbjava2.Txn.BadReaderLockException;

/** Test {@link Env}. */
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
        Env.create(ARENA)
            .setMaxReaders(1)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setEnvFlags(MDB_NOSUBDIR)
            .open(file)) {
      final EnvInfo info = env.info();
      assertThat(info.mapSize).isEqualTo(ByteUnit.MEBIBYTES.toBytes(1));
    }
  }

  @Test
  void cannotChangeMapSizeAfterOpen() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Builder builder = Env.create(ARENA).setMaxReaders(1).setEnvFlags(MDB_NOSUBDIR);
              try (Env ignored = builder.setEnvFlags(MDB_NOSUBDIR).open(file)) {
                builder.setMapSize(1);
              }
            })
        .isInstanceOf(AlreadyOpenException.class);
  }

  @Test
  void cannotChangePermissionsAfterOpen() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Builder builder =
                  Env.create(ARENA).setFilePermissions(0666).setEnvFlags(MDB_NOSUBDIR);
              try (Env ignored = builder.setEnvFlags(MDB_NOSUBDIR).open(file)) {
                builder.setFilePermissions(0664);
              }
            })
        .isInstanceOf(AlreadyOpenException.class);
  }

  @Test
  void cannotChangeMaxDbsAfterOpen() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Builder builder = Env.create(ARENA).setMaxReaders(1).setEnvFlags(MDB_NOSUBDIR);
              try (Env ignored = builder.setEnvFlags(MDB_NOSUBDIR).open(file)) {
                builder.setMaxDbs(1);
              }
            })
        .isInstanceOf(AlreadyOpenException.class);
  }

  @Test
  void cannotChangeMaxReadersAfterOpen() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Builder builder = Env.create(ARENA).setMaxReaders(1).setEnvFlags(MDB_NOSUBDIR);
              try (Env ignored = builder.setEnvFlags(MDB_NOSUBDIR).open(file)) {
                builder.setMaxReaders(1);
              }
            })
        .isInstanceOf(AlreadyOpenException.class);
  }

  @Test
  void cannotCopyOnceClosed() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Env env =
                  Env.create(ARENA).setMaxReaders(1).setEnvFlags(MDB_NOSUBDIR).open(file);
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
              final Env env =
                  Env.create(ARENA).setMaxReaders(1).setEnvFlags(MDB_NOSUBDIR).open(file);
              env.close();
              env.info();
            })
        .isInstanceOf(AlreadyClosedException.class);
  }

  @Test
  void cannotOpenTwice() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Builder builder = Env.create(ARENA).setMaxReaders(1).setEnvFlags(MDB_NOSUBDIR);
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
              final Builder builder = Env.create(ARENA).setMaxReaders(1);
              final int mb = 1_024 * 1_024;
              //noinspection NumericOverflow // Intentional overflow
              final int size = mb * 2_048; // as per issue 18
              builder.setMapSize(size);
            })
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void negativeMapSize() {
    assertThatThrownBy(
            () -> {
              final Builder builder = Env.create(ARENA).setMaxReaders(1);
              builder.setMapSize(-1);
            })
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void negativeMapSize2() {
    assertThatThrownBy(
            () -> {
              final Builder builder = Env.create(ARENA).setMaxReaders(1);
              builder.setMapSize(-1, ByteUnit.MEBIBYTES);
            })
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void cannotReaderCheckOnceClosed() {
    assertThatThrownBy(
            () -> {
              final Path file = tempDir.createTempFile();
              final Env env =
                  Env.create(ARENA).setMaxReaders(1).setEnvFlags(MDB_NOSUBDIR).open(file);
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
              final Env env =
                  Env.create(ARENA).setMaxReaders(1).setEnvFlags(MDB_NOSUBDIR).open(file);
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
              final Env env =
                  Env.create(ARENA).setMaxReaders(1).setEnvFlags(MDB_NOSUBDIR).open(file);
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
              final Env env =
                  Env.create(ARENA).setMaxReaders(1).setEnvFlags(MDB_NOSUBDIR).open(file);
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
    try (Env env = Env.create(ARENA).setMaxReaders(1).open(src)) {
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
    try (Env env = Env.create(ARENA).setMaxReaders(1).open(src)) {
      env.copy(dest);
      assertThat(FileUtil.count(dest)).isEqualTo(1);
    }
  }

  @Test
  void copyDirectoryRejectsFileDestination() {
    assertThatThrownBy(
            () -> {
              final Path dest = tempDir.createTempDir();
              FileUtil.deleteDir(dest);
              final Path src = tempDir.createTempDir();
              try (Env env = Env.create(ARENA).setMaxReaders(1).open(src)) {
                env.copy(dest, MDB_CP_COMPACT);
              }
            })
        .isInstanceOf(InvalidCopyDestination.class);
  }

  @Test
  void copyDirectoryRejectsMissingDestination() {
    assertThatThrownBy(
            () -> {
              final Path dest = tempDir.createTempDir();
              try {
                Files.delete(dest);
                final Path src = tempDir.createTempDir();
                try (Env env = Env.create(ARENA).setMaxReaders(1).open(src)) {
                  env.copy(dest, MDB_CP_COMPACT);
                }
              } catch (final IOException e) {
                throw new UncheckedIOException(e);
              }
            })
        .isInstanceOf(InvalidCopyDestination.class);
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
                try (Env env = Env.create(ARENA).setMaxReaders(1).open(src)) {
                  env.copy(dest, MDB_CP_COMPACT);
                }
              } catch (final IOException e) {
                throw new UncheckedIOException(e);
              }
            })
        .isInstanceOf(InvalidCopyDestination.class);
  }

  @Test
  void copyFileBased() {
    final Path dest = tempDir.createTempFile();
    assertThat(Files.exists(dest)).isFalse();
    final Path src = tempDir.createTempFile();
    try (Env env = Env.create(ARENA).setMaxReaders(1).setEnvFlags(MDB_NOSUBDIR).open(src)) {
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
              try (Env env =
                  Env.create(ARENA).setMaxReaders(1).setEnvFlags(MDB_NOSUBDIR).open(src)) {
                env.copy(dest, MDB_CP_COMPACT);
              }
            })
        .isInstanceOf(InvalidCopyDestination.class);
  }

  @Test
  void createAsDirectory() {
    final Path dest = tempDir.createTempDir();
    final Env env = Env.create(ARENA).setMaxReaders(1).open(dest);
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
        Env.create(ARENA)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .setMaxReaders(1)
            .setEnvFlags(MDB_NOSUBDIR)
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
              try (Env env =
                  Env.create(ARENA).setMaxReaders(1).setEnvFlags(MDB_NOSUBDIR).open(file)) {
                env.txnRead();
                env.txnRead();
              }
            })
        .isInstanceOf(BadReaderLockException.class);
  }

  @Test
  void info() {
    final Path file = tempDir.createTempFile();
    try (Env env =
        Env.create(ARENA)
            .setMaxReaders(4)
            .setMapSize(123_456)
            .setEnvFlags(MDB_NOSUBDIR)
            .setEnvFlags(MDB_NOSUBDIR)
            .open(file)) {
      final EnvInfo info = env.info();
      assertThat(info).isNotNull();
      assertThat(info.lastPageNumber).isEqualTo(1L);
      assertThat(info.lastTransactionId).isEqualTo(0L);
      if (LMDB_1) {
        assertThat(info.mapAddress).isNotZero();
      } else {
        assertThat(info.mapAddress).isZero();
      }
      assertThat(info.mapSize).isEqualTo(123_456L);
      assertThat(info.maxReaders).isEqualTo(4);
      assertThat(info.numReaders).isEqualTo(0);
      assertThat(info.toString()).contains("maxReaders=");
      if (LMDB_1) {
        assertThat(env.getMaxKeySize()).isGreaterThan(511);
      } else {
        assertThat(env.getMaxKeySize()).isEqualTo(511);
      }
    }
  }

  @Test
  void mapFull() {
    assertThatThrownBy(
            () -> {
              final Path dir = tempDir.createTempDir();
              final byte[] k = new byte[500];
              final MemorySegment key = ARENA.allocate(500);
              final MemorySegment val = ARENA.allocate(1_024);
              final Random rnd = new Random();
              try (Env env =
                  Env.create(ARENA)
                      .setMaxReaders(1)
                      .setMapSize(8, ByteUnit.MEBIBYTES)
                      .setMaxDbs(1)
                      .open(dir)) {
                final Dbi db =
                    env.createDbi()
                        .setDbName(DB_1)
                        .withDefaultComparator()
                        .setDbiFlags(MDB_CREATE)
                        .open();
                //noinspection InfiniteLoopStatement // Needs infinite loop to fill the env
                for (; ; ) {
                  rnd.nextBytes(k);
                  MemorySegment.copy(k, 0, key, JAVA_BYTE, 0, k.length);
                  TestUtils.put(db, key, val);
                }
              }
            })
        .isInstanceOf(MapFullException.class);
  }

  @Test
  void readOnlySupported() {
    final Path dir = tempDir.createTempDir();
    try (Env rwEnv = Env.create(ARENA).setMaxReaders(1).open(dir)) {
      final Dbi rwDb =
          rwEnv.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();
      TestUtils.put(rwDb, bb(1), bb(42));
    }
    try (Env roEnv = Env.create(ARENA).setMaxReaders(1).setEnvFlags(MDB_RDONLY_ENV).open(dir)) {
      final Dbi roDb =
          roEnv
              .createDbi()
              .setDbName(DB_1)
              .withDefaultComparator()
              .setDbiFlags(DbiFlagSet.EMPTY)
              .open();
      try (Txn roTxn = roEnv.txnRead()) {
        assertThat(TestUtils.get(roDb, roTxn, bb(1))).isNotNull();
      }
    }
  }

  @Test
  void setMapSize() {
    final Path dir = tempDir.createTempDir();
    final byte[] k = new byte[500];
    final MemorySegment key = ARENA.allocate(500);
    final MemorySegment val = ARENA.allocate(1_024);
    final Random rnd = new Random();
    try (Env env =
        Env.create(ARENA)
            .setMaxReaders(1)
            .setMapSize(256, ByteUnit.KIBIBYTES)
            .setMaxDbs(1)
            .open(dir)) {
      final Dbi db =
          env.createDbi().setDbName(DB_1).withDefaultComparator().setDbiFlags(MDB_CREATE).open();

      TestUtils.put(db, bb(1), bb(42));
      boolean mapFullExThrown = false;
      try {
        for (int i = 0; i < 70; i++) {
          rnd.nextBytes(k);
          MemorySegment.copy(k, 0, key, JAVA_BYTE, 0, k.length);
          TestUtils.put(db, key, val);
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
        final MemorySegment byteBuffer = TestUtils.get(db, roTxn, bb(1));
        assertThat(byteBuffer).isNotNull();
        assertThat(getInt(byteBuffer)).isEqualTo(42);
      }

      mapFullExThrown = false;
      try {
        for (int i = 0; i < 70; i++) {
          rnd.nextBytes(k);
          MemorySegment.copy(k, 0, key, JAVA_BYTE, 0, k.length);
          TestUtils.put(db, key, val);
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
    try (Env env = Env.create(ARENA).setMaxReaders(1).setEnvFlags(MDB_NOSUBDIR).open(file)) {
      final Stat stat = env.stat();
      assertThat(stat).isNotNull();
      assertThat(stat.branchPages).isEqualTo(0L);
      assertThat(stat.depth).isEqualTo(0);
      assertThat(stat.entries).isEqualTo(0L);
      assertThat(stat.leafPages).isEqualTo(0L);
      assertThat(stat.overflowPages).isEqualTo(0L);
      assertThat(stat.pageSize % 4_096).isEqualTo(0);
      assertThat(stat.toString()).contains("pageSize=");
    }
  }

  @Test
  void testDefaultOpen() {
    final Path dir = tempDir.createTempDir();
    try (Env env = Env.create(ARENA).setMapSize(10, ByteUnit.MEBIBYTES).open(dir)) {
      final EnvInfo info = env.info();
      assertThat(info.maxReaders).isEqualTo(MAX_READERS_DEFAULT);
      final Dbi db =
          env.createDbi().setDbName("test").withDefaultComparator().setDbiFlags(MDB_CREATE).open();
      TestUtils.put(db, ARENA.allocate(1), ARENA.allocate(1));
    }
  }

  @Test
  void testDefaultOpenNoName1() {
    final Path dir = tempDir.createTempDir();
    try (Env env = Env.create(ARENA).setMapSize(10, ByteUnit.MEBIBYTES).open(dir)) {
      final EnvInfo info = env.info();
      assertThat(info.maxReaders).isEqualTo(MAX_READERS_DEFAULT);
      final Dbi db =
          env.createDbi()
              .setDbName((String) null)
              .withDefaultComparator()
              .setDbiFlags(MDB_CREATE)
              .open();
      TestUtils.put(db, bb("abc"), ARENA.allocate(1));
      TestUtils.put(db, bb("def"), ARENA.allocate(1));

      // As this is the unnamed database it returns all keys in the unnamed db
      final List<byte[]> dbiNamesBytes = env.getDbiNames();
      assertThat(dbiNamesBytes).hasSize(2);
      assertThat(dbiNamesBytes.get(0)).isEqualTo("abc".getBytes(Env.DEFAULT_NAME_CHARSET));
      assertThat(dbiNamesBytes.get(1)).isEqualTo("def".getBytes(Env.DEFAULT_NAME_CHARSET));

      final List<String> dbiNames = env.getDbiNames(Env.DEFAULT_NAME_CHARSET);
      assertThat(dbiNames).hasSize(2);
      assertThat(dbiNames.get(0)).isEqualTo("abc");
      assertThat(dbiNames.get(1)).isEqualTo("def");
    }
  }

  @Test
  void testDefaultOpenNoName2() {
    final Path dir = tempDir.createTempDir();
    try (Env env = Env.create(ARENA).setMapSize(10, ByteUnit.MEBIBYTES).open(dir)) {
      final EnvInfo info = env.info();
      assertThat(info.maxReaders).isEqualTo(MAX_READERS_DEFAULT);
      final Dbi db =
          env.createDbi()
              .setDbName((byte[]) null)
              .withDefaultComparator()
              .setDbiFlags(MDB_CREATE)
              .open();
      TestUtils.put(db, bb("abc"), ARENA.allocate(1));
      TestUtils.put(db, bb("def"), ARENA.allocate(1));

      // As this is the unnamed database it returns all keys in the unnamed db
      final List<byte[]> dbiNames = env.getDbiNames();
      assertThat(dbiNames).hasSize(2);
      assertThat(dbiNames.get(0)).isEqualTo("abc".getBytes(Env.DEFAULT_NAME_CHARSET));
      assertThat(dbiNames.get(1)).isEqualTo("def".getBytes(Env.DEFAULT_NAME_CHARSET));
    }
  }

  @Test
  void addEnvFlag() {
    final Path file = tempDir.createTempFile();
    try (Env env =
        Env.create(ARENA)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .setMaxReaders(1)
            .addEnvFlag(MDB_NOSUBDIR)
            .addEnvFlag(MDB_NOTLS) // Should not overwrite the existing one
            .open(file)) {
      env.sync(true);
      assertThat(Files.isRegularFile(file)).isTrue();
      assertThat(env.getEnvFlagSet().getFlags())
          .containsExactlyInAnyOrderElementsOf(EnvFlagSet.of(MDB_NOSUBDIR, MDB_NOTLS).getFlags());
    }
  }

  @Test
  void addEnvFlags() {
    final Path file = tempDir.createTempFile();
    try (Env env =
        Env.create(ARENA)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .setMaxReaders(1)
            .addEnvFlags(EnvFlagSet.of(MDB_NOSUBDIR, MDB_NOTLS))
            .addEnvFlag(MDB_NOTLS) // Should not overwrite the existing one
            .addEnvFlag(null) // no-op
            .addEnvFlags((EnvFlagSet) null) // no-op
            .addEnvFlags((Collection<EnvFlags>) null) // no-op
            .open(file)) {
      env.sync(true);
      assertThat(env.getEnvFlagSet().getFlags())
          .containsExactlyInAnyOrderElementsOf(EnvFlagSet.of(MDB_NOSUBDIR, MDB_NOTLS).getFlags());
      assertThat(Files.isRegularFile(file)).isTrue();
    }
  }

  @Test
  void addEnvFlags2() {
    final Path file = tempDir.createTempFile();
    try (Env env =
        Env.create(ARENA)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .setMaxReaders(1)
            .addEnvFlags(Arrays.asList(MDB_NOSUBDIR, MDB_NOTLS))
            .addEnvFlags(Collections.singleton(MDB_NOSYNC))
            .open(file)) {
      env.sync(true);
      assertThat(env.getEnvFlagSet().getFlags())
          .containsExactlyInAnyOrderElementsOf(
              EnvFlagSet.of(MDB_NOSUBDIR, MDB_NOTLS, MDB_NOSYNC).getFlags());
      assertThat(Files.isRegularFile(file)).isTrue();
    }
  }

  @Test
  void setEnvFlags() {
    final Path file = tempDir.createTempFile();
    try (Env env =
        Env.create(ARENA)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .setMaxReaders(1)
            .setEnvFlags((EnvFlagSet) null) // No-op
            .setEnvFlags((EnvFlags) null) // No-op
            .setEnvFlags((EnvFlags[]) null) // No-op
            .setEnvFlags((Collection<EnvFlags>) null) // No-op
            .setEnvFlags(MDB_NOSYNC) // Will be overwritten
            .setEnvFlags(Arrays.asList(MDB_NOSUBDIR, MDB_NOTLS))
            .open(file)) {
      env.sync(true);
      assertThat(Files.isRegularFile(file)).isTrue();
      assertThat(env.getEnvFlagSet().getFlags())
          .containsExactlyInAnyOrderElementsOf(EnvFlagSet.of(MDB_NOSUBDIR, MDB_NOTLS).getFlags());
    }
  }

  @Test
  void setEnvFlags2() {
    final Path dir = tempDir.createTempDir();
    try (Env env =
        Env.create(ARENA)
            .setMapSize(1, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .setMaxReaders(1)
            .setEnvFlags(MDB_NOSUBDIR, MDB_NOTLS)
            .setEnvFlags(Collections.emptySet()) // Clears them
            .open(dir)) {
      env.sync(true);
      assertThat(env.getEnvFlagSet().getFlags()).isEmpty();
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
                  Env.create(ARENA)
                      .setMapSize(1, ByteUnit.MEBIBYTES)
                      .setMaxDbs(1)
                      .setMaxReaders(1)
                      .addEnvFlag(MDB_NOSUBDIR)
                      .setEnvFlags((Collection<EnvFlags>) null) // Clears the flags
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
                  Env.create(ARENA)
                      .setMapSize(1, ByteUnit.MEBIBYTES)
                      .setMaxDbs(1)
                      .setMaxReaders(1)
                      .addEnvFlag(MDB_NOSUBDIR)
                      .setEnvFlags((EnvFlags) null) // Clears the flags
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
                  Env.create(ARENA)
                      .setMapSize(1, ByteUnit.MEBIBYTES)
                      .setMaxDbs(1)
                      .setMaxReaders(1)
                      .addEnvFlag(MDB_NOSUBDIR)
                      .setEnvFlags((EnvFlagSet) null) // Clears the flags
                      .open(file)) {}
            })
        .isInstanceOf(LmdbNativeException.class);
  }

  @Test
  void confinedArenaRejected() {
    try (java.lang.foreign.Arena confined = java.lang.foreign.Arena.ofConfined()) {
      final Env.Builder builder = Env.create(confined).setMaxReaders(1);
      final Path dir = tempDir.createTempDir();
      assertThatThrownBy(() -> builder.open(dir))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("shared");
    }
  }

  @Test
  void sharedGlobalAndAutomaticArenasAccepted() {
    try (java.lang.foreign.Arena shared = java.lang.foreign.Arena.ofShared()) {
      for (final java.lang.foreign.Arena arena :
          new java.lang.foreign.Arena[] {
            shared, java.lang.foreign.Arena.global(), java.lang.foreign.Arena.ofAuto()
          }) {
        try (Env env = Env.create(arena).setMaxReaders(1).open(tempDir.createTempDir())) {
          assertThat(env.isClosed()).isFalse();
        }
      }
    }
  }
}
