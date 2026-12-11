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
import static org.assertj.core.api.Assertions.assertThat;
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava.GetOp.MDB_SET_RANGE;
import static org.lmdbjava.PutFlags.MDB_CURRENT;
import static org.lmdbjava.PutFlags.MDB_NODUPDATA;
import static org.lmdbjava.PutFlags.MDB_NOOVERWRITE;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Applies random operations to a database and to a sorted map that models it, and checks every read
 * against the model. Keys and values cross the API only through {@link #in(byte[])} and {@link
 * #out(ByteBuffer)}, so the test moves to another buffer type by changing those two.
 */
final class DbiModelTest {

  private static final Comparator<byte[]> ORDER = DbiModelTest::compareUnsigned;

  /** Bytes chosen for signedness, the 0xFF carry and short keys that are prefixes of others. */
  private static final byte[] ALPHABET = {0x00, 0x01, 0x7F, (byte) 0x80, (byte) 0xFF};

  private static final int TRANSACTIONS = 60;
  private static final int MAX_OPS_PER_TXN = 60;

  // Over a page, so a plain database stores it on overflow pages
  private static final int LARGE_VALUE = 5_000;

  private TempDir tempDir;
  private Env<ByteBuffer> env;
  private Dbi<ByteBuffer> dbi;
  private Random random;
  private boolean dupsort;
  private NavigableMap<byte[], NavigableSet<byte[]>> model;

  @BeforeEach
  void before() {
    tempDir = new TempDir();
  }

  @AfterEach
  void after() {
    if (env != null) {
      env.close();
    }
    tempDir.cleanup();
  }

  private static int compareUnsigned(final byte[] a, final byte[] b) {
    for (int i = 0; i < Math.min(a.length, b.length); i++) {
      final int c = Integer.compare(a[i] & 0xFF, b[i] & 0xFF);
      if (c != 0) {
        return c;
      }
    }
    return Integer.compare(a.length, b.length);
  }

  private static ByteBuffer in(final byte[] bytes) {
    final ByteBuffer buffer = allocateDirect(bytes.length);
    buffer.put(bytes).flip();
    return buffer;
  }

  private static byte[] out(final ByteBuffer buffer) {
    final byte[] bytes = new byte[buffer.remaining()];
    buffer.duplicate().get(bytes);
    return bytes;
  }

  @ParameterizedTest(name = "dupsort={0}, native={1}, seed={2}")
  @CsvSource({
    "false,false,1", "false,true,2", "false,false,3",
    "true,false,1", "true,true,2", "true,false,3"
  })
  void agreesWithTheModel(final boolean dupsort, final boolean nativeComparator, final long seed) {
    this.dupsort = dupsort;
    random = new Random(seed);
    model = new TreeMap<>(ORDER);
    env =
        Env.create().setMapSize(64, ByteUnit.MEBIBYTES).setMaxDbs(1).open(tempDir.createTempDir());
    final DbiBuilder.Stage2<ByteBuffer> named = env.createDbi().setDbName("model");
    final DbiBuilder.Stage3<ByteBuffer> compared =
        nativeComparator ? named.withNativeComparator() : named.withDefaultComparator();
    dbi =
        (dupsort ? compared.setDbiFlags(MDB_CREATE, MDB_DUPSORT) : compared.setDbiFlags(MDB_CREATE))
            .open();

    for (int t = 0; t < TRANSACTIONS; t++) {
      final NavigableMap<byte[], NavigableSet<byte[]>> before = copy(model);
      final boolean commit = random.nextInt(5) != 0;
      try (Txn<ByteBuffer> txn = env.txnWrite()) {
        final int ops = 1 + random.nextInt(MAX_OPS_PER_TXN);
        for (int i = 0; i < ops; i++) {
          step(txn, t + "." + i);
        }
        if (commit) {
          txn.commit();
        }
      }
      if (!commit) {
        model = before;
      }
      try (Txn<ByteBuffer> txn = env.txnRead()) {
        assertThat(entries(txn, KeyRange.all())).as("after txn %d", t).isEqualTo(modelEntries());
        assertThat(dbi.stat(txn).entries).isEqualTo(modelEntries().size());
        checkRange(txn, "read " + t);
        checkReturnedKeysAsInput(txn);
      }
    }
  }

  private void step(final Txn<ByteBuffer> txn, final String at) {
    final byte[] key = key();
    final byte[] val = val();
    switch (random.nextInt(dupsort ? 9 : 10)) {
      case 0:
      case 1:
      case 2:
        assertThat(dbi.put(txn, in(key), in(val))).as(at).isTrue();
        modelPut(key, val);
        break;
      case 3:
        final boolean absent = !model.containsKey(key);
        assertThat(dbi.put(txn, in(key), in(val), MDB_NOOVERWRITE)).as(at).isEqualTo(absent);
        if (absent) {
          modelPut(key, val);
        }
        break;
      case 4:
        final boolean existed = model.remove(key) != null;
        assertThat(dbi.delete(txn, in(key))).as(at).isEqualTo(existed);
        break;
      case 5:
        checkGet(txn, key, at);
        break;
      case 6:
        checkRange(txn, at);
        break;
      case 7:
        walk(txn, key, at);
        break;
      case 8:
        if (dupsort) {
          putOrDeleteDuplicate(txn, key, val, at);
        } else {
          reserveLarge(txn, key);
        }
        break;
      default:
        replaceAtCursor(txn, key, val, at);
    }
  }

  private void checkGet(final Txn<ByteBuffer> txn, final byte[] key, final String at) {
    final NavigableSet<byte[]> vals = model.get(key);
    final ByteBuffer found = dbi.get(txn, in(key));
    if (vals == null) {
      assertThat(found).as(at).isNull();
    } else {
      assertThat(out(found)).as(at).isEqualTo(vals.first());
    }
  }

  private void putOrDeleteDuplicate(
      final Txn<ByteBuffer> txn, final byte[] key, final byte[] val, final String at) {
    final NavigableSet<byte[]> vals = model.get(key);
    final boolean exists = vals != null && vals.contains(val);
    if (random.nextBoolean()) {
      assertThat(dbi.put(txn, in(key), in(val), MDB_NODUPDATA)).as(at).isEqualTo(!exists);
      modelPut(key, val);
    } else {
      assertThat(dbi.delete(txn, in(key), in(val))).as(at).isEqualTo(exists);
      if (exists) {
        vals.remove(val);
        if (vals.isEmpty()) {
          model.remove(key);
        }
      }
    }
  }

  /** Reserves space for a value larger than a page and writes it in place. */
  private void reserveLarge(final Txn<ByteBuffer> txn, final byte[] key) {
    final byte[] large = new byte[LARGE_VALUE];
    random.nextBytes(large);
    final ByteBuffer reserved = dbi.reserve(txn, in(key), large.length);
    reserved.put(large);
    modelPut(key, large);
  }

  /** Seeks to the first key at or after {@code key} and steps in both directions. */
  private void walk(final Txn<ByteBuffer> txn, final byte[] key, final String at) {
    final List<byte[][]> all = modelEntries();
    int index = 0;
    while (index < all.size() && ORDER.compare(all.get(index)[0], key) < 0) {
      index++;
    }
    try (Cursor<ByteBuffer> cursor = dbi.openCursor(txn)) {
      boolean found = cursor.get(in(key), MDB_SET_RANGE);
      for (int s = 0; s < 8; s++) {
        assertThat(found).as("%s step %d", at, s).isEqualTo(index >= 0 && index < all.size());
        if (!found) {
          return;
        }
        assertThat(out(cursor.key())).as(at).isEqualTo(all.get(index)[0]);
        assertThat(out(cursor.val())).as(at).isEqualTo(all.get(index)[1]);
        if (random.nextInt(3) == 0) {
          found = cursor.prev();
          index--;
        } else {
          found = cursor.next();
          index++;
        }
      }
    }
  }

  /** Overwrites the value at a cursor positioned on an existing key of a plain database. */
  private void replaceAtCursor(
      final Txn<ByteBuffer> txn, final byte[] key, final byte[] val, final String at) {
    final Map.Entry<byte[], NavigableSet<byte[]>> entry = model.ceilingEntry(key);
    if (entry == null) {
      return;
    }
    try (Cursor<ByteBuffer> cursor = dbi.openCursor(txn)) {
      assertThat(cursor.get(in(entry.getKey()), GetOp.MDB_SET_KEY)).as(at).isTrue();
      if (random.nextBoolean()) {
        assertThat(cursor.put(in(entry.getKey()), in(val), MDB_CURRENT)).as(at).isTrue();
        model.put(entry.getKey(), single(val));
      } else {
        cursor.delete();
        model.remove(entry.getKey());
      }
    }
  }

  /** Iterates a random range and compares it with the model's entries in that range. */
  private void checkRange(final Txn<ByteBuffer> txn, final String at) {
    final KeyRangeType type = KeyRangeType.values()[random.nextInt(KeyRangeType.values().length)];
    final byte[] start = key();
    final byte[] stop = key();
    final KeyRange<ByteBuffer> range =
        new KeyRange<>(
            type,
            type.isStartKeyRequired() ? in(start) : null,
            type.isStopKeyRequired() ? in(stop) : null);
    final List<byte[][]> expected = new ArrayList<>();
    for (final byte[][] entry : modelEntries()) {
      if (within(type, entry[0], start, stop)) {
        expected.add(entry);
      }
    }
    if (!type.isDirectionForward()) {
      Collections.reverse(expected);
    }
    assertThat(entries(txn, range)).as("%s %s", at, type).isEqualTo(expected);
  }

  private static boolean within(
      final KeyRangeType type, final byte[] key, final byte[] start, final byte[] stop) {
    if (type.isPrefix()) {
      return key.length >= start.length
          && compareUnsigned(Arrays.copyOf(key, start.length), start) == 0;
    }
    final boolean forward = type.isDirectionForward();
    if (type.isStartKeyRequired()) {
      final int c = forward ? ORDER.compare(key, start) : ORDER.compare(start, key);
      if (c < 0 || c == 0 && !type.isStartKeyInclusive()) {
        return false;
      }
    }
    if (type.isStopKeyRequired()) {
      final int c = forward ? ORDER.compare(key, stop) : ORDER.compare(stop, key);
      if (c > 0 || c == 0 && !type.isStopKeyInclusive()) {
        return false;
      }
    }
    return true;
  }

  /** Reads each key the database returns back in as the key of a lookup, without copying it. */
  private void checkReturnedKeysAsInput(final Txn<ByteBuffer> txn) {
    try (CursorIterable<ByteBuffer> iterable = dbi.iterate(txn)) {
      for (final CursorIterable.KeyVal<ByteBuffer> kv : iterable) {
        final byte[] key = out(kv.key());
        assertThat(out(dbi.get(txn, kv.key()))).isEqualTo(model.get(key).first());
      }
    }
  }

  private List<byte[][]> entries(final Txn<ByteBuffer> txn, final KeyRange<ByteBuffer> range) {
    final List<byte[][]> result = new ArrayList<>();
    try (CursorIterable<ByteBuffer> iterable = dbi.iterate(txn, range)) {
      for (final CursorIterable.KeyVal<ByteBuffer> kv : iterable) {
        result.add(new byte[][] {out(kv.key()), out(kv.val())});
      }
    }
    return new ByteArrays(result);
  }

  private List<byte[][]> modelEntries() {
    final List<byte[][]> result = new ArrayList<>();
    for (final Map.Entry<byte[], NavigableSet<byte[]>> e : model.entrySet()) {
      for (final byte[] v : e.getValue()) {
        result.add(new byte[][] {e.getKey(), v});
      }
    }
    return new ByteArrays(result);
  }

  private void modelPut(final byte[] key, final byte[] val) {
    if (dupsort) {
      model.computeIfAbsent(key, k -> new TreeSet<>(ORDER)).add(val);
    } else {
      model.put(key, single(val));
    }
  }

  private static NavigableSet<byte[]> single(final byte[] val) {
    final NavigableSet<byte[]> vals = new TreeSet<>(ORDER);
    vals.add(val);
    return vals;
  }

  private static NavigableMap<byte[], NavigableSet<byte[]>> copy(
      final NavigableMap<byte[], NavigableSet<byte[]>> source) {
    final NavigableMap<byte[], NavigableSet<byte[]>> result = new TreeMap<>(ORDER);
    source.forEach((k, v) -> result.put(k, new TreeSet<>(v)));
    return result;
  }

  /** One to four bytes from {@link #ALPHABET}, so keys often repeat or prefix each other. */
  private byte[] key() {
    final byte[] key = new byte[1 + random.nextInt(4)];
    for (int i = 0; i < key.length; i++) {
      key[i] = ALPHABET[random.nextInt(ALPHABET.length)];
    }
    return key;
  }

  /** Up to three bytes, empty only in a plain database. */
  private byte[] val() {
    final byte[] val = new byte[(dupsort ? 1 : 0) + random.nextInt(dupsort ? 3 : 4)];
    for (int i = 0; i < val.length; i++) {
      val[i] = ALPHABET[random.nextInt(ALPHABET.length)];
    }
    return val;
  }

  /** A list of key and value pairs that compares by content, for readable assertion failures. */
  private static final class ByteArrays extends ArrayList<byte[][]> {

    private static final long serialVersionUID = 1L;

    ByteArrays(final List<byte[][]> entries) {
      super(entries);
    }

    @Override
    public boolean equals(final Object o) {
      if (!(o instanceof List) || ((List<?>) o).size() != size()) {
        return false;
      }
      final List<?> other = (List<?>) o;
      for (int i = 0; i < size(); i++) {
        if (!(other.get(i) instanceof byte[][])
            || !Arrays.deepEquals(get(i), (byte[][]) other.get(i))) {
          return false;
        }
      }
      return true;
    }

    @Override
    public int hashCode() {
      int h = 1;
      for (final byte[][] pair : this) {
        h = 31 * h + Arrays.deepHashCode(pair);
      }
      return h;
    }

    @Override
    public String toString() {
      final StringBuilder sb = new StringBuilder("[");
      for (final byte[][] pair : this) {
        sb.append(Arrays.toString(pair[0]))
            .append('=')
            .append(Arrays.toString(pair[1]))
            .append(' ');
      }
      return sb.append(']').toString();
    }
  }
}
