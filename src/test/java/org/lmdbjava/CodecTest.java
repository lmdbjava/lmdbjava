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
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava.Codec.BE_DOUBLE;
import static org.lmdbjava.Codec.BE_FLOAT;
import static org.lmdbjava.Codec.BE_INT;
import static org.lmdbjava.Codec.BE_LONG;
import static org.lmdbjava.Codec.BE_SHORT;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.EnvFlags.MDB_NOSUBDIR;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Test {@link Codec}. */
final class CodecTest {

  /** ASCII, two-, three- and four-byte characters, an unpaired surrogate each way, and a zero. */
  private static final String[] STRINGS = {
    "",
    "apples",
    "caf\u00e9",
    "\u65e5\u672c\u8a9e",
    "emoji \uD83D\uDE00 pair",
    "lone high \uD83D end",
    "\uDE00 lone low",
    "trailing high \uD83D",
    "embedded \0 zero"
  };

  private TempDir tempDir;
  private Env env;
  private Arena arena;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
    env =
        Env.create()
            .setMapSize(16, ByteUnit.MEBIBYTES)
            .setMaxDbs(1)
            .setEnvFlags(MDB_NOSUBDIR)
            .open(tempDir.createTempFile());
    arena = Arena.ofConfined();
  }

  @AfterEach
  void after() {
    arena.close();
    env.close();
    tempDir.cleanup();
  }

  @Test
  void utf8MatchesStringGetBytes() {
    for (final String s : STRINGS) {
      final byte[] expected = s.getBytes(UTF_8);
      assertThat(Codec.utf8Length(s)).as(s).isEqualTo(expected.length);
      assertThat(Codec.utf8(arena, s).toArray(JAVA_BYTE)).as(s).isEqualTo(expected);

      final MemorySegment buffer = arena.allocate(64);
      final int length = Codec.writeUtf8(buffer, 3, s);
      assertThat(length).as(s).isEqualTo(expected.length);
      assertThat(buffer.asSlice(3, length).toArray(JAVA_BYTE)).as(s).isEqualTo(expected);
      assertThat(Codec.utf8(buffer.asSlice(3, length)))
          .as(s)
          .isEqualTo(new String(expected, UTF_8));
    }
  }

  @Test
  void utf8HasNoTerminatingZero() {
    assertThat(Codec.utf8(arena, "apples").byteSize()).isEqualTo(6);
    assertThat(arena.allocateFrom("apples").byteSize()).isEqualTo(7);
  }

  @Test
  void writeUtf8WritesNothingWhenItDoesNotFit() {
    final MemorySegment buffer = arena.allocate(4);
    assertThatThrownBy(() -> Codec.writeUtf8(buffer, 0, "apples"))
        .isInstanceOf(IndexOutOfBoundsException.class);
    assertThat(buffer.toArray(JAVA_BYTE)).containsOnly(0);
  }

  @Test
  void layoutsMatchAByteBuffer() {
    final ByteBuffer bb = ByteBuffer.allocate(64);
    bb.put((byte) 9).putShort((short) -2).putInt(123_456_789).putLong(-42L);
    bb.putFloat(1.5f).putDouble(-2.25);
    final MemorySegment seg = arena.allocate(64);
    MemorySegment.copy(MemorySegment.ofArray(bb.array()), 0, seg, 0, 64);
    // Odd offsets: the layouts must not require alignment
    assertThat(seg.get(BE_SHORT, 1)).isEqualTo((short) -2);
    assertThat(seg.get(BE_INT, 3)).isEqualTo(123_456_789);
    assertThat(seg.get(BE_LONG, 7)).isEqualTo(-42L);
    assertThat(seg.get(BE_FLOAT, 15)).isEqualTo(1.5f);
    assertThat(seg.get(BE_DOUBLE, 19)).isEqualTo(-2.25);
  }

  @Test
  void stringKeysAndValuesRoundTripThroughLmdb() {
    final Dbi db =
        env.createDbi().withoutDbName().withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    final MemorySegment keyBuffer = arena.allocate(env.getMaxKeySize());
    try (Txn txn = env.txnWrite()) {
      // What LmdbJava 0.9 stores for the string "apples": its bytes, no terminating zero
      db.put(
          txn, arena.allocateFrom(JAVA_BYTE, "apples".getBytes(UTF_8)), Codec.utf8(arena, "red"));
      txn.commit();
    }
    try (Txn txn = env.txnRead()) {
      final int length = Codec.writeUtf8(keyBuffer, 0, "apples");
      final MemorySegment found = db.get(txn, keyBuffer.asSlice(0, length));
      assertThat(found).isNotNull();
      assertThat(Codec.utf8(found)).isEqualTo("red");
      // The C string form is a different, longer key
      assertThat(db.get(txn, arena.allocateFrom("apples"))).isNull();
    }
  }

  @Test
  void bigEndianLongsSortAsNumbers() {
    final Dbi db =
        env.createDbi().withoutDbName().withDefaultComparator().setDbiFlags(MDB_CREATE).open();
    final long[] keys = {256L, 1L, 65_536L, 0L, Long.MAX_VALUE, 255L};
    try (Txn txn = env.txnWrite()) {
      for (final long k : keys) {
        final MemorySegment key = arena.allocate(BE_LONG);
        key.set(BE_LONG, 0, k);
        db.put(txn, key, Codec.utf8(arena, Long.toString(k)));
      }
      txn.commit();
    }
    final List<Long> order = new ArrayList<>();
    try (Txn txn = env.txnRead();
        CursorIterable it = db.iterate(txn)) {
      for (final CursorIterable.KeyVal kv : it) {
        order.add(kv.key().get(BE_LONG, 0));
      }
    }
    assertThat(order).containsExactly(0L, 1L, 255L, 256L, 65_536L, Long.MAX_VALUE);
  }
}
