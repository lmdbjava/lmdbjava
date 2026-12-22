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
import static org.lmdbjava.DbiFlags.MDB_CREATE;
import static org.lmdbjava.DbiFlags.MDB_DUPSORT;
import static org.lmdbjava.DbiFlags.MDB_INTEGERKEY;
import static org.lmdbjava.DbiFlags.MDB_REVERSEKEY;
import static org.lmdbjava.GetOp.MDB_SET_RANGE;
import static org.lmdbjava.PutFlags.MDB_CURRENT;
import static org.lmdbjava.PutFlags.MDB_NODUPDATA;
import static org.lmdbjava.PutFlags.MDB_NOOVERWRITE;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/// Applies random operations to a database and to a sorted map that models it, and checks every
/// read against the model. Keys and values cross the API only through [#in(byte[])], which gives
/// heap and native segments at random, and [#out(MemorySegment)].
///
/// Each run is one [Config] and one seed, so a failure replays exactly. The build runs a few fixed
/// seeds. Longer runs set `modelSeed` (the first seed), `modelRuns` (seeds per config) and
/// optionally `modelConfig` (one config, such as `integerkey-dupsort`), for example `mvn test
/// -Dtest=DbiModelTest -DmodelSeed=1000 -DmodelRuns=50`. A failure reports the command that replays
/// it.
final class DbiModelTest {

  /// The model's orders are written here rather than taken from [KeyComparators], so the test does
  /// not check LmdbJava's comparators against themselves.
  private static final Comparator<byte[]> UNSIGNED = DbiModelTest::compareUnsigned;

  private static final Comparator<byte[]> SIGNED = Arrays::compare;

  private static final Comparator<byte[]> REVERSED =
      (a, b) -> compareUnsigned(reverse(a), reverse(b));

  private static final Comparator<byte[]> INTEGER =
      (a, b) -> Long.compareUnsigned(nativeLong(a), nativeLong(b));

  /// Bytes chosen for signedness, the 0xFF carry and short keys that are prefixes of others.
  private static final byte[] ALPHABET = {0x00, 0x01, 0x7F, (byte) 0x80, (byte) 0xFF};

  /// Integer keys around the byte, sign and word boundaries, so they often repeat.
  private static final long[] INTEGER_KEYS = {
    0, 1, 2, 0x7F, 0x80, 0xFF, 0x100, 0x7FFF_FFFFL, 0x8000_0000L, Long.MAX_VALUE, Long.MIN_VALUE, -1
  };

  private static final int FIXED_SEEDS = 3;
  private static final int TRANSACTIONS = 60;
  private static final int MAX_OPS_PER_TXN = 60;

  // Over a page, so a plain database stores it on overflow pages
  private static final int LARGE_VALUE = 5_000;

  /// How the database orders its keys: the comparator chosen on the builder, or a key flag.
  enum Order {
    DEFAULT(UNSIGNED),
    NATIVE(UNSIGNED),
    CALLBACK(SIGNED),
    ITERATOR(UNSIGNED),
    REVERSEKEY(REVERSED),
    INTEGERKEY(INTEGER);

    private final Comparator<byte[]> keys;

    Order(final Comparator<byte[]> keys) {
      this.keys = keys;
    }

    /// Prefix ranges need LMDB's default key order.
    boolean supportsPrefix() {
      return this == DEFAULT || this == NATIVE || this == ITERATOR;
    }
  }

  /// A database setup the model is checked against.
  record Config(Order order, boolean dupsort) {

    static Config parse(final String name) {
      final boolean dupsort = name.endsWith("-dupsort");
      final String order = dupsort ? name.substring(0, name.length() - 8) : name;
      return new Config(Order.valueOf(order.toUpperCase(Locale.ROOT)), dupsort);
    }

    @Override
    public String toString() {
      return order.name().toLowerCase(Locale.ROOT) + (dupsort ? "-dupsort" : "");
    }
  }

  private TempDir tempDir;
  private Path path;
  private Env env;
  private Dbi dbi;
  private Random random;
  private Config config;
  private boolean dupsort;
  private Comparator<byte[]> keyOrder;
  private NavigableMap<byte[], NavigableSet<byte[]>> model;
  private String position;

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

  private static byte[] reverse(final byte[] bytes) {
    final byte[] result = new byte[bytes.length];
    for (int i = 0; i < bytes.length; i++) {
      result[i] = bytes[bytes.length - 1 - i];
    }
    return result;
  }

  private static long nativeLong(final byte[] bytes) {
    return ByteBuffer.wrap(bytes).order(ByteOrder.nativeOrder()).getLong();
  }

  private MemorySegment in(final byte[] bytes) {
    if (random.nextBoolean()) {
      return MemorySegment.ofArray(bytes.clone());
    }
    final MemorySegment segment = Arena.ofAuto().allocate(Math.max(1, bytes.length));
    MemorySegment.copy(bytes, 0, segment, JAVA_BYTE, 0, bytes.length);
    return segment.asSlice(0, bytes.length);
  }

  private static byte[] out(final MemorySegment segment) {
    return segment.toArray(JAVA_BYTE);
  }

  static Stream<Arguments> runs() {
    final Long seed = Long.getLong("modelSeed");
    final int runs = Integer.getInteger("modelRuns", seed == null ? FIXED_SEEDS : 1);
    final long first = seed == null ? 1 : seed;
    final String only = System.getProperty("modelConfig");
    final List<Config> configs = new ArrayList<>();
    if (only == null) {
      for (final Order order : Order.values()) {
        configs.add(new Config(order, false));
        configs.add(new Config(order, true));
      }
    } else {
      configs.add(Config.parse(only));
    }
    final List<Arguments> result = new ArrayList<>();
    for (final Config c : configs) {
      for (int i = 0; i < runs; i++) {
        result.add(Arguments.of(c, first + i));
      }
    }
    return result.stream();
  }

  @ParameterizedTest(name = "{0}, seed={1}")
  @MethodSource("runs")
  void agreesWithTheModel(final Config config, final long seed) {
    position = "setup";
    try {
      run(config, seed);
    } catch (final AssertionError | RuntimeException e) {
      final Meta.Version v = Meta.version();
      throw new AssertionError(
          String.format(
              "Failed at %s on LMDB %d.%d.%d. Replay with: mvn test -Dtest=DbiModelTest"
                  + " -DmodelConfig=%s -DmodelSeed=%d",
              position, v.major(), v.minor(), v.patch(), config, seed),
          e);
    }
  }

  private void run(final Config config, final long seed) {
    this.config = config;
    dupsort = config.dupsort();
    keyOrder = config.order().keys;
    random = new Random(seed);
    model = new TreeMap<>(keyOrder);
    path = tempDir.createTempDir();
    open();

    for (int t = 0; t < TRANSACTIONS; t++) {
      final NavigableMap<byte[], NavigableSet<byte[]>> before = copy(model);
      final boolean commit = random.nextInt(5) != 0;
      try (Txn txn = env.txnWrite()) {
        final int ops = 1 + random.nextInt(MAX_OPS_PER_TXN);
        for (int i = 0; i < ops; i++) {
          position = "txn " + t + " op " + i;
          step(txn, position);
        }
        if (commit) {
          txn.commit();
        }
      }
      if (!commit) {
        model = before;
      }
      if (random.nextInt(12) == 0) {
        position = "reopen after txn " + t;
        env.close();
        open();
      }
      position = "read after txn " + t;
      try (Txn txn = env.txnRead()) {
        assertThat(entries(txn, KeyRange.all())).as(position).isEqualTo(modelEntries());
        assertThat(dbi.stat(txn).entries()).as(position).isEqualTo(modelEntries().size());
        checkRange(txn, position);
        checkReturnedKeysAsInput(txn);
      }
    }
  }

  private void open() {
    env = Env.builder().mapSize(64, ByteUnit.MEBIBYTES).maxDbs(1).open(path);
    final DbiBuilder.Stage2 named = env.dbiBuilder().name("model");
    final DbiBuilder.Stage3 compared =
        switch (config.order()) {
          case NATIVE -> named.nativeComparator();
          case CALLBACK -> named.callbackComparator(flags -> DbiModelTest::compareSigned);
          case ITERATOR -> named.iteratorComparator(flags -> DbiModelTest::compareUnsigned);
          default -> named.defaultComparator();
        };
    final List<DbiFlags> flags = new ArrayList<>(List.of(MDB_CREATE));
    if (dupsort) {
      flags.add(MDB_DUPSORT);
    }
    if (config.order() == Order.REVERSEKEY) {
      flags.add(MDB_REVERSEKEY);
    } else if (config.order() == Order.INTEGERKEY) {
      flags.add(MDB_INTEGERKEY);
    }
    dbi = compared.flags(DbiFlagSet.of(flags)).open();
  }

  private static int compareSigned(final MemorySegment a, final MemorySegment b) {
    return SIGNED.compare(out(a), out(b));
  }

  private static int compareUnsigned(final MemorySegment a, final MemorySegment b) {
    return compareUnsigned(out(a), out(b));
  }

  private void step(final Txn txn, final String at) {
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

  private void checkGet(final Txn txn, final byte[] key, final String at) {
    final NavigableSet<byte[]> vals = model.get(key);
    final MemorySegment found = dbi.get(txn, in(key));
    if (vals == null) {
      assertThat(found).as(at).isNull();
    } else {
      assertThat(out(found)).as(at).isEqualTo(vals.first());
    }
  }

  private void putOrDeleteDuplicate(
      final Txn txn, final byte[] key, final byte[] val, final String at) {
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

  /// Reserves space for a value larger than a page and writes it in place.
  private void reserveLarge(final Txn txn, final byte[] key) {
    final byte[] large = new byte[LARGE_VALUE];
    random.nextBytes(large);
    final MemorySegment reserved = dbi.reserve(txn, in(key), large.length);
    MemorySegment.copy(large, 0, reserved, JAVA_BYTE, 0, large.length);
    modelPut(key, large);
  }

  /// Seeks to the first key at or after `key` and steps in both directions.
  private void walk(final Txn txn, final byte[] key, final String at) {
    final List<byte[][]> all = modelEntries();
    int index = 0;
    while (index < all.size() && keyOrder.compare(all.get(index)[0], key) < 0) {
      index++;
    }
    try (Cursor cursor = dbi.openCursor(txn)) {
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

  /// Overwrites the value at a cursor positioned on an existing key of a plain database.
  private void replaceAtCursor(final Txn txn, final byte[] key, final byte[] val, final String at) {
    final Map.Entry<byte[], NavigableSet<byte[]>> entry = model.ceilingEntry(key);
    if (entry == null) {
      return;
    }
    try (Cursor cursor = dbi.openCursor(txn)) {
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

  /// Iterates a random range and compares it with the model's entries in that range.
  private void checkRange(final Txn txn, final String at) {
    final KeyRangeType type = KeyRangeType.values()[random.nextInt(KeyRangeType.values().length)];
    final byte[] start = key();
    final byte[] stop = key();
    final KeyRange range =
        new KeyRange(
            type,
            type.isStartKeyRequired() ? in(start) : null,
            type.isStopKeyRequired() ? in(stop) : null);
    if (type.isPrefix() && !config.order().supportsPrefix()) {
      assertThatThrownBy(() -> dbi.iterate(txn, range))
          .as("%s %s", at, type)
          .isInstanceOf(IllegalArgumentException.class);
      return;
    }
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

  private boolean within(
      final KeyRangeType type, final byte[] key, final byte[] start, final byte[] stop) {
    if (type.isPrefix()) {
      return key.length >= start.length
          && compareUnsigned(Arrays.copyOf(key, start.length), start) == 0;
    }
    final boolean forward = type.isDirectionForward();
    if (type.isStartKeyRequired()) {
      final int c = forward ? keyOrder.compare(key, start) : keyOrder.compare(start, key);
      if (c < 0 || c == 0 && !type.isStartKeyInclusive()) {
        return false;
      }
    }
    if (type.isStopKeyRequired()) {
      final int c = forward ? keyOrder.compare(key, stop) : keyOrder.compare(stop, key);
      if (c > 0 || c == 0 && !type.isStopKeyInclusive()) {
        return false;
      }
    }
    return true;
  }

  /// Reads each key the database returns back in as the key of a lookup, without copying it.
  private void checkReturnedKeysAsInput(final Txn txn) {
    try (CursorIterable iterable = dbi.iterate(txn)) {
      for (final CursorIterable.KeyVal kv : iterable) {
        final byte[] key = out(kv.key());
        assertThat(out(dbi.get(txn, kv.key()))).isEqualTo(model.get(key).first());
      }
    }
  }

  private List<byte[][]> entries(final Txn txn, final KeyRange range) {
    final List<byte[][]> result = new ArrayList<>();
    try (CursorIterable iterable = dbi.iterate(txn, range)) {
      for (final CursorIterable.KeyVal kv : iterable) {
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
      model.computeIfAbsent(key, k -> new TreeSet<>(UNSIGNED)).add(val);
    } else {
      model.put(key, single(val));
    }
  }

  private static NavigableSet<byte[]> single(final byte[] val) {
    final NavigableSet<byte[]> vals = new TreeSet<>(UNSIGNED);
    vals.add(val);
    return vals;
  }

  private NavigableMap<byte[], NavigableSet<byte[]>> copy(
      final NavigableMap<byte[], NavigableSet<byte[]>> source) {
    final NavigableMap<byte[], NavigableSet<byte[]>> result = new TreeMap<>(keyOrder);
    source.forEach((k, v) -> result.put(k, new TreeSet<>(v)));
    return result;
  }

  /// One to four bytes from [#ALPHABET], so keys often repeat or prefix each other, or for
  /// [DbiFlags#MDB_INTEGERKEY] an eight byte native order integer from [#INTEGER_KEYS].
  private byte[] key() {
    if (config.order() == Order.INTEGERKEY) {
      return ByteBuffer.allocate(Long.BYTES)
          .order(ByteOrder.nativeOrder())
          .putLong(INTEGER_KEYS[random.nextInt(INTEGER_KEYS.length)])
          .array();
    }
    final byte[] key = new byte[1 + random.nextInt(4)];
    for (int i = 0; i < key.length; i++) {
      key[i] = ALPHABET[random.nextInt(ALPHABET.length)];
    }
    return key;
  }

  /// Up to three bytes, empty only in a plain database.
  private byte[] val() {
    final byte[] val = new byte[(dupsort ? 1 : 0) + random.nextInt(dupsort ? 3 : 4)];
    for (int i = 0; i < val.length; i++) {
      val[i] = ALPHABET[random.nextInt(ALPHABET.length)];
    }
    return val;
  }

  /// A list of key and value pairs that compares by content, for readable assertion failures.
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
