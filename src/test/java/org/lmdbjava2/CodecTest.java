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
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.lmdbjava2.Codec.BE_DOUBLE;
import static org.lmdbjava2.Codec.BE_FLOAT;
import static org.lmdbjava2.Codec.BE_INT;
import static org.lmdbjava2.Codec.BE_LONG;
import static org.lmdbjava2.Codec.BE_SHORT;
import static org.lmdbjava2.EnvFlags.MDB_NOSUBDIR;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CodecTest {

  /** ASCII, two-, three- and four-byte characters, an unpaired surrogate each way, and a zero. */
  private static final String[] STRINGS = {
    "",
    "apples",
    "café",
    "日本語",
    "emoji 😀 pair",
    "lone high \uD83D end",
    "\uDE00 lone low",
    "trailing high \uD83D",
    "embedded \0 zero"
  };

  private TempDir tempDir;
  private Env env;
  private Arena arena;

  @BeforeEach
  public void before() {
    tempDir = new TempDir();
    env =
        Env.builder()
            .mapSize(16, ByteUnit.MEBIBYTES)
            .maxDbs(1)
            .flags(MDB_NOSUBDIR)
            .open(tempDir.createTempFile());
    arena = Arena.ofConfined();
  }

  @AfterEach
  public void after() {
    arena.close();
    env.close();
    tempDir.cleanup();
  }

  @Test
  public void utf8MatchesStringGetBytes() {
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
  public void utf8HasNoTerminatingZero() {
    assertThat(Codec.utf8(arena, "apples").byteSize()).isEqualTo(6);
    assertThat(arena.allocateFrom("apples").byteSize()).isEqualTo(7);
  }

  @Test
  public void writeUtf8WritesNothingWhenItDoesNotFit() {
    final MemorySegment buffer = arena.allocate(4);
    assertThatThrownBy(() -> Codec.writeUtf8(buffer, 0, "apples"))
        .isInstanceOf(IndexOutOfBoundsException.class);
    assertThat(buffer.toArray(JAVA_BYTE)).containsOnly(0);
  }

  @Test
  public void layoutsMatchAByteBuffer() {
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
  public void stringKeysAndValuesRoundTripThroughLmdb() {
    final Dbi db = env.dbiBuilder().unnamed().defaultComparator().flags(DbiFlags.MDB_CREATE).open();
    final MemorySegment keyBuffer = arena.allocate(env.getMaxKeySize());
    try (Txn txn = env.txnWrite()) {
      // What LmdbJava stores for the string "apples": its bytes, no terminating zero
      db.put(
          txn, arena.allocateFrom(JAVA_BYTE, "apples".getBytes(UTF_8)), Codec.utf8(arena, "red"));
      txn.commit();
    }
    try (Txn txn = env.txnRead()) {
      final int length = Codec.writeUtf8(keyBuffer, 0, "apples");
      final Entry found = db.find(txn, keyBuffer.asSlice(0, length));
      assertThat(found).isNotNull();
      assertThat(found.keyUtf8()).isEqualTo("apples");
      assertThat(found.valUtf8()).isEqualTo("red");
      // The C string form is a different, longer key
      assertThat(db.find(txn, arena.allocateFrom("apples"))).isNull();
    }
  }

  @Test
  public void entryReadsEveryByteIncludingZeros() {
    final Dbi db = env.dbiBuilder().unnamed().defaultComparator().flags(DbiFlags.MDB_CREATE).open();
    final String s = "embedded \0 zero";
    try (Txn txn = env.txnWrite()) {
      db.put(txn, Codec.utf8(arena, s), Codec.utf8(arena, s));
      final Entry found = db.find(txn, Codec.utf8(arena, s));
      assertThat(found.keyUtf8()).isEqualTo(s);
      assertThat(found.valUtf8()).isEqualTo(s);
    }
  }
}
