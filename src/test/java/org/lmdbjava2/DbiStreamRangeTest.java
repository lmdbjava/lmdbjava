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

import static java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED;
import static java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava2.DbiFlags.*;
import static org.lmdbjava2.Env.create;
import static org.lmdbjava2.EnvFlags.MDB_NOSUBDIR;
import static org.lmdbjava2.TestUtils.*;
import static org.lmdbjava2.TestUtils.ARENA;
import static org.lmdbjava2.TestUtils.getLong;

import java.io.*;
import java.lang.foreign.MemorySegment;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.function.BiConsumer;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvFileSource;
import org.lmdbjava2.CursorIterable.KeyVal;

/** Test {@link Dbi#stream(Txn, KeyRange)} against the {@code CursorIterableRangeTest} cases. */
public final class DbiStreamRangeTest {

  @ParameterizedTest(name = "{index} => {0}: ({1}, {2})")
  @CsvFileSource(resources = "/CursorIterableRangeTest/testSignedComparator.csv")
  void testSignedComparator(
      final String keyType, final String startKey, final String stopKey, final String expectedKV) {
    testCSV(
        TestUtils::compareSigned,
        true,
        createBasicDBPopulator(),
        EnumSet.of(MDB_CREATE),
        keyType,
        startKey,
        stopKey,
        expectedKV);
  }

  @ParameterizedTest(name = "{index} => {0}: ({1}, {2})")
  @CsvFileSource(resources = "/CursorIterableRangeTest/testUnsignedComparator.csv")
  void testUnsignedComparator(
      final String keyType, final String startKey, final String stopKey, final String expectedKV) {
    testCSV(
        KeyComparators::compareLexicographically,
        false,
        createBasicDBPopulator(),
        EnumSet.of(MDB_CREATE),
        keyType,
        startKey,
        stopKey,
        expectedKV);
  }

  @ParameterizedTest(name = "{index} => {0}: ({1}, {2})")
  @CsvFileSource(resources = "/CursorIterableRangeTest/testSignedComparatorDupsort.csv")
  void testSignedComparatorDupsort(
      final String keyType, final String startKey, final String stopKey, final String expectedKV) {
    testCSV(
        TestUtils::compareSigned,
        true,
        createMultiDBPopulator(2),
        EnumSet.of(MDB_CREATE, MDB_DUPSORT),
        keyType,
        startKey,
        stopKey,
        expectedKV);
  }

  @ParameterizedTest(name = "{index} => {0}: ({1}, {2})")
  @CsvFileSource(resources = "/CursorIterableRangeTest/testUnsignedComparatorDupsort.csv")
  void testUnsignedComparatorDupsort(
      final String keyType, final String startKey, final String stopKey, final String expectedKV) {
    testCSV(
        KeyComparators::compareLexicographically,
        false,
        createMultiDBPopulator(2),
        EnumSet.of(MDB_CREATE, MDB_DUPSORT),
        keyType,
        startKey,
        stopKey,
        expectedKV);
  }

  @ParameterizedTest(name = "{index} => {0}: ({1}, {2})")
  @CsvFileSource(resources = "/CursorIterableRangeTest/testIntegerKey.csv")
  void testIntegerKey(
      final String keyType, final String startKey, final String stopKey, final String expectedKV) {
    testCSV(
        KeyComparators::compareAsIntegerKeys,
        false,
        createIntegerDBPopulator(),
        EnumSet.of(MDB_CREATE, MDB_INTEGERKEY),
        keyType,
        startKey,
        stopKey,
        expectedKV,
        Integer.BYTES,
        ByteOrder.LITTLE_ENDIAN);
  }

  @ParameterizedTest(name = "{index} => {0}: ({1}, {2})")
  @CsvFileSource(resources = "/CursorIterableRangeTest/testLongKey.csv")
  void testLongKey(
      final String keyType, final String startKey, final String stopKey, final String expectedKV) {
    testCSV(
        KeyComparators::compareAsIntegerKeys,
        false,
        createLongDBPopulator(),
        EnumSet.of(MDB_CREATE, MDB_INTEGERKEY),
        keyType,
        startKey,
        stopKey,
        expectedKV,
        Long.BYTES,
        ByteOrder.LITTLE_ENDIAN);
  }

  private void testCSV(
      final Comparator<MemorySegment> comparator,
      final boolean nativeCb,
      final BiConsumer<Env, Dbi> dbPopulator,
      final EnumSet<DbiFlags> flags,
      final String keyType,
      final String startKey,
      final String stopKey,
      final String expectedKV) {
    testCSV(
        comparator,
        nativeCb,
        dbPopulator,
        flags,
        keyType,
        startKey,
        stopKey,
        expectedKV,
        Integer.BYTES,
        ByteOrder.BIG_ENDIAN);
  }

  private void testCSV(
      final Comparator<MemorySegment> comparator,
      final boolean nativeCb,
      final BiConsumer<Env, Dbi> dbPopulator,
      final EnumSet<DbiFlags> flags,
      final String keyType,
      final String startKey,
      final String stopKey,
      final String expectedKV,
      final int keyLen,
      final ByteOrder byteOrder) {
    try (final TempDir tempDir = new TempDir()) {
      final Path file = tempDir.createTempFile();
      try (final Env env =
          create(ARENA)
              .setMapSize(256, ByteUnit.KIBIBYTES)
              .setMaxReaders(1)
              .setMaxDbs(1)
              .setEnvFlags(MDB_NOSUBDIR)
              .open(file)) {
        final DbiBuilder.Stage2 stage2 = env.createDbi().setDbName(DB_1);
        final Dbi dbi =
            (nativeCb
                    ? stage2.withCallbackComparator(ignored -> comparator)
                    : stage2.withIteratorComparator(ignored -> comparator))
                .setDbiFlags(flags)
                .open();
        dbPopulator.accept(env, dbi);
        try (final Writer writer = new StringWriter()) {
          final KeyRangeType keyRangeType = KeyRangeType.valueOf(keyType.trim());
          MemorySegment start = parseKey(startKey, keyLen, byteOrder);
          MemorySegment stop = parseKey(stopKey, keyLen, byteOrder);

          final KeyRange keyRange = new KeyRange(keyRangeType, start, stop);
          try (Txn txn = env.txnRead();
              Stream<KeyVal> stream = dbi.stream(txn, keyRange)) {
            stream.forEach(
                kv -> {
                  try {
                    final long key = getLong(kv.key(), byteOrder);
                    final long val = getLong(kv.val(), ByteOrder.BIG_ENDIAN);
                    writer.append("[");
                    writer.append(String.valueOf(key));
                    writer.append(" ");
                    writer.append(String.valueOf(val));
                    writer.append("]");
                  } catch (final IOException e) {
                    throw new UncheckedIOException(e);
                  }
                });
          }
          assertThat(writer.toString()).isEqualTo(expectedKV == null ? "" : expectedKV);
        } catch (final IOException e) {
          throw new UncheckedIOException(e);
        }
      }
    }
  }

  private MemorySegment parseKey(final String key, final int keyLen, final ByteOrder byteOrder) {
    if (key != null) {
      if (ByteOrder.LITTLE_ENDIAN.equals(byteOrder)) {
        if (keyLen == Integer.BYTES) {
          return bbLeInt(Integer.parseInt(key.trim()));
        } else {
          return bbLeLong(Long.parseLong(key.trim()));
        }
      } else {
        if (keyLen == Integer.BYTES) {
          return bb(Integer.parseInt(key.trim()));
        } else {
          return bb(Long.parseLong(key.trim()));
        }
      }
    }
    return null;
  }

  private long getLong(final MemorySegment byteBuffer, final ByteOrder byteOrder) {
    final boolean nativeOrder = ByteOrder.nativeOrder().equals(byteOrder);
    if (byteBuffer.byteSize() == Integer.BYTES) {
      return nativeOrder ? TestUtils.getNativeInt(byteBuffer) : TestUtils.getInt(byteBuffer);
    } else {
      return nativeOrder ? TestUtils.getNativeLong(byteBuffer) : TestUtils.getLong(byteBuffer);
    }
  }

  private BiConsumer<Env, Dbi> createBasicDBPopulator() {
    return (env, dbi) -> {
      try (Txn txn = env.txnWrite()) {
        final Cursor c = dbi.openCursor(txn);
        c.put(bb(0), bb(1));
        c.put(bb(2), bb(3));
        c.put(bb(4), bb(5));
        c.put(bb(6), bb(7));
        c.put(bb(8), bb(9));
        c.put(bb(-2), bb(-1));
        txn.commit();
      }
    };
  }

  private BiConsumer<Env, Dbi> createMultiDBPopulator(final int copies) {
    return (env, dbi) -> {
      try (Txn txn = env.txnWrite()) {
        final Cursor c = dbi.openCursor(txn);
        for (int i = 0; i < copies; i++) {
          c.put(bb(0), bb(1 + i));
          c.put(bb(2), bb(3 + i));
          c.put(bb(4), bb(5 + i));
          c.put(bb(6), bb(7 + i));
          c.put(bb(8), bb(9 + i));
          c.put(bb(-2), bb(-1 + i));
        }
        txn.commit();
      }
    };
  }

  private BiConsumer<Env, Dbi> createIntegerDBPopulator() {
    return (env, dbi) -> {
      try (Txn txn = env.txnWrite()) {
        final Cursor c = dbi.openCursor(txn);
        c.put(bbLeInt(0), bb(1));
        c.put(bbLeInt(1000), bb(2));
        c.put(bbLeInt(1000000), bb(3));
        c.put(bbLeInt(-1000000), bb(4));
        c.put(bbLeInt(-1000), bb(5));
        txn.commit();
      }
    };
  }

  private BiConsumer<Env, Dbi> createLongDBPopulator() {
    return (env, dbi) -> {
      try (Txn txn = env.txnWrite()) {
        final Cursor c = dbi.openCursor(txn);
        c.put(bbLeLong(0), bb(1));
        c.put(bbLeLong(1000), bb(2));
        c.put(bbLeLong(1000000), bb(3));
        c.put(bbLeLong(-1000000), bb(4));
        c.put(bbLeLong(-1000), bb(5));
        txn.commit();
      }
    };
  }

  private void populateDatabase(final Env env, final Dbi dbi, final int copies) {
    try (Txn txn = env.txnWrite()) {
      final Cursor c = dbi.openCursor(txn);
      for (int i = 0; i < copies; i++) {
        c.put(bb(0), bb(1 + i));
        c.put(bb(2), bb(3 + i));
        c.put(bb(4), bb(5 + i));
        c.put(bb(6), bb(7 + i));
        c.put(bb(8), bb(9 + i));
        c.put(bb(-2), bb(-1 + i));
      }
      txn.commit();
    }
  }

  private String readFile(final File file) throws IOException {
    final StringBuilder result = new StringBuilder();
    try (final Reader reader = new FileReader(file)) {
      final char[] cbuf = new char[4096];
      int nread;
      while ((nread = reader.read(cbuf, 0, cbuf.length)) != -1) {
        result.append(cbuf, 0, nread);
      }
    }
    return result.toString();
  }

  static MemorySegment bbLeInt(final int value) {
    final MemorySegment bb = ARENA.allocate(Integer.BYTES);
    bb.set(JAVA_INT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN), 0, value);
    return bb;
  }

  static MemorySegment bbLeLong(final long value) {
    final MemorySegment bb = ARENA.allocate(Long.BYTES);
    bb.set(JAVA_LONG_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN), 0, value);
    return bb;
  }
}
