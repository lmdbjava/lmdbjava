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

import static org.lmdbjava.DbiFlags.MDB_REVERSEKEY;

import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Objects;

/// Staged builder for building a [Dbi]
public final class DbiBuilder {

  private final Env env;
  private final boolean readOnly;

  DbiBuilder(final Env env, final boolean readOnly) {
    this.env = Objects.requireNonNull(env);
    this.readOnly = readOnly;
  }

  /// The comparators used by [Stage2#defaultComparator()]: the Java comparator for the database's
  /// stored flags, or none for [DbiFlags#MDB_REVERSEKEY].
  static ComparatorFactory defaultComparatorFactory() {
    // LmdbJava has no Java comparator for MDB_REVERSEKEY order, so LMDB compares those keys
    return flags -> flags.isSet(MDB_REVERSEKEY) ? null : KeyComparators.forFlags(flags);
  }

  /// Create the [Dbi] with the passed name.
  ///
  /// The name will be converted into bytes using [StandardCharsets#UTF_8].
  ///
  /// @param name The name of the database or null for the unnamed database (see also
  ///   [DbiBuilder#unnamed()])
  /// @return The next builder stage.
  public Stage2 name(final String name) {
    // Null name is allowed so no null check
    final byte[] nameBytes = name == null ? null : name.getBytes(Env.DEFAULT_NAME_CHARSET);
    return name(nameBytes);
  }

  /// Create the [Dbi] with the passed name in byte[] form.
  ///
  /// @param name The name of the database in byte form.
  /// @return The next builder stage.
  public Stage2 name(final byte[] name) {
    // Null name is allowed so no null check
    return new Stage2(this, name);
  }

  /// Create the [Dbi] without a name.
  ///
  /// Equivalent to passing null to [DbiBuilder#name(String)] or [DbiBuilder#name(byte[])].
  ///
  /// Note: The 'unnamed database' is used by LMDB to store the names of named databases, with the
  /// database name being the key. Use of the unnamed database is intended for simple applications
  /// with only one database.
  ///
  /// @return The next builder stage.
  public Stage2 unnamed() {
    return name((byte[]) null);
  }

  /// Intermediate builder stage for constructing a [Dbi].
  public static final class Stage2 {

    private final DbiBuilder dbiBuilder;
    private final byte[] name;

    private Stage2(final DbiBuilder dbiBuilder, final byte[] name) {
      this.dbiBuilder = dbiBuilder;
      this.name = name;
    }

    /// This is the <strong>default</strong> choice when it comes to choosing a comparator. If you
    /// are not sure of the implications of the other methods then use this one as it is likely what
    /// you want and also probably the most performant.
    ///
    /// With this option, [CursorIterable] will make use of the LmdbJava's default Java-side
    /// comparators when comparing iteration keys to the start/stop keys. LMDB will use its own
    /// comparator for controlling insertion order in the database. The two comparators are
    /// functionally identical.
    ///
    /// This option may be slightly more performant than when using [Stage2#nativeComparator()]
    /// which calls down to LMDB for ALL comparison operations.
    ///
    /// If you do not intend to use [CursorIterable] then it doesn't matter whether you choose
    /// [Stage2#nativeComparator()], [Stage2#defaultComparator()] or
    /// [Stage2#iteratorComparator(ComparatorFactory)] as these comparators will never be used.
    ///
    /// @return The next builder stage.
    public Stage3 defaultComparator() {
      return new Stage3(this, ComparatorType.DEFAULT, null);
    }

    /// With this option, [CursorIterable] will call down to LMDB's `mdb_cmp` method when comparing
    /// iteration keys to start/stop keys. This ensures LmdbJava is comparing start/stop keys using
    /// the same comparator that is used for insertion order into the db.
    ///
    /// This option may be slightly less performant than when using [Stage2#defaultComparator()] as
    /// it needs to call down to LMDB to perform the comparisons, however it guarantees that
    /// [CursorIterable] key comparison matches LMDB key comparison.
    ///
    /// If you do not intend to use [CursorIterable] then it doesn't matter whether you choose
    /// [Stage2#nativeComparator()], [Stage2#defaultComparator()] or
    /// [Stage2#iteratorComparator(ComparatorFactory)] as these comparators will never be used.
    ///
    /// @return The next builder stage.
    public Stage3 nativeComparator() {
      return new Stage3(this, ComparatorType.NATIVE, null);
    }

    /// Provide a java-side [Comparator] that LMDB will call back to for <strong>all</strong>
    /// comparison operations. Therefore, it will be called by LMDB to manage database
    /// insertion/iteration order. It will also be used for [CursorIterable] start/stop key
    /// comparisons.
    ///
    /// It can be useful if you need to sort your database using some other method, e.g. signed keys
    /// or case-insensitive order. Note, if you need keys stored in reverse order, see
    /// [DbiFlags#MDB_REVERSEKEY] and [DbiFlags#MDB_REVERSEDUP].
    ///
    /// As this requires LMDB to call back to java, this will be less performant than using LMDB's
    /// default comparators, but allows for total control over the order in which entries are stored
    /// in the database.
    ///
    /// An exception cannot pass back through LMDB. If the comparator throws, LMDB is given 0 and
    /// the transaction ends with a [Dbi.ComparatorException]: it is aborted rather than committed,
    /// as the comparisons it made can no longer be trusted. The failure is kept for the thread the
    /// comparator ran on, so end the transaction on the thread that last used it.
    ///
    /// @param comparatorFactory A factory to create a comparator.
    ///   [ComparatorFactory#create(DbiFlagSet)] will be called once during the initialisation of
    ///   the [Dbi]. It must not return null.
    /// @return The next builder stage.
    public Stage3 callbackComparator(final ComparatorFactory comparatorFactory) {
      return new Stage3(this, ComparatorType.CALLBACK, Objects.requireNonNull(comparatorFactory));
    }

    /// <strong>WARNING</strong>: Only use this if you fully understand the risks and implications.
    /// <hr>
    ///
    /// With this option, [CursorIterable] will make use of the passed comparator for comparing
    /// iteration keys to start/stop keys. It has <strong>NO</strong> bearing on the
    /// insert/iteration order of the database (which is controlled by LMDB's own comparators).
    ///
    /// It is <strong>vital</strong> that this comparator is functionally identical to the one used
    /// internally in LMDB for insertion/iteration order, else you will see unexpected behaviour
    /// when using [CursorIterable].
    ///
    /// If you do not intend to use [CursorIterable] then it doesn't matter whether you choose
    /// [Stage2#nativeComparator()], [Stage2#defaultComparator()] or
    /// [Stage2#iteratorComparator(ComparatorFactory)] as these comparators will never be used.
    ///
    /// @param comparatorFactory The comparator to use with [CursorIterable].
    ///   [ComparatorFactory#create(DbiFlagSet)] will be called once during the initialisation of
    ///   the [Dbi]. It must not return null.
    /// @return The next builder stage.
    public Stage3 iteratorComparator(final ComparatorFactory comparatorFactory) {
      return new Stage3(this, ComparatorType.ITERATOR, Objects.requireNonNull(comparatorFactory));
    }
  }

  /// Final stage builder for constructing a [Dbi].
  public static final class Stage3 {

    private final DbiBuilder dbiBuilder;
    private final byte[] name;
    private final ComparatorType comparatorType;
    private final ComparatorFactory comparatorFactory;
    private final AbstractFlagSet.Builder<DbiFlags, DbiFlagSet> flagSetBuilder =
        DbiFlagSetImpl.builder();
    private Txn txn = null;

    private Stage3(
        final Stage2 stage2,
        final ComparatorType comparatorType,
        final ComparatorFactory comparatorFactory) {
      this.dbiBuilder = stage2.dbiBuilder;
      this.name = stage2.name;
      this.comparatorType = comparatorType;
      this.comparatorFactory = comparatorFactory;
    }

    /// Sets the flags used to open the database, replacing any set before.
    ///
    /// If the database is named and the database already exists, then these flags **must** match
    /// those already persisted in the database (except for [DbiFlags#MDB_CREATE] which is not
    /// persisted), else a [org.lmdbjava.Dbi.FlagMismatchException] is thrown.
    ///
    /// If the database is unnamed, these flags will be **added** to any existing flags on the
    /// database as long as these flags are a superset of the existing flags and the database is
    /// empty, else an [org.lmdbjava.Dbi.FlagMismatchException] is thrown on [#open()].
    ///
    /// @param dbiFlags the flags to open the database with. A null array clears them, and null
    ///   items are ignored.
    /// @return this builder instance.
    public Stage3 flags(final DbiFlags... dbiFlags) {
      flagSetBuilder.clear();
      if (dbiFlags != null) {
        Arrays.stream(dbiFlags).filter(Objects::nonNull).forEach(this.flagSetBuilder::addFlag);
      }
      return this;
    }

    /// Sets the flags used to open the database, replacing any set before. Flags chosen
    /// conditionally can be collected and passed as [DbiFlagSet#of(java.util.Collection)].
    ///
    /// If the database is named and the database already exists, then these flags **must** match
    /// those already persisted in the database (except for [DbiFlags#MDB_CREATE] which is not
    /// persisted), else a [org.lmdbjava.Dbi.FlagMismatchException] is thrown.
    ///
    /// If the database is unnamed, these flags will be **added** to any existing flags on the
    /// database as long as these flags are a superset of the existing flags and the database is
    /// empty, else an [org.lmdbjava.Dbi.FlagMismatchException] is thrown on [#open()].
    ///
    /// @param dbiFlagSet the flags to open the database with. A null value clears them.
    /// @return this builder instance.
    public Stage3 flags(final DbiFlagSet dbiFlagSet) {
      flagSetBuilder.clear();
      if (dbiFlagSet != null) {
        this.flagSetBuilder.setFlags(dbiFlagSet.flags());
      }
      return this;
    }

    /// Use the supplied transaction to open the [Dbi].
    ///
    /// The caller MUST commit the transaction after calling [Stage3#open()], in order to retain the
    /// `Dbi` in the `Env`. The caller is also responsible for closing the transaction.
    ///
    /// If you don't call this method to supply a [Txn], a [Txn] will be opened for the purpose of
    /// creating and opening the [Dbi], then closed. Therefore, if you already have a transaction
    /// open, you should supply that to avoid one blocking the other.
    ///
    /// @param txn transaction to use (required; not closed). If the [Env] was opened with the
    ///   [EnvFlags#MDB_RDONLY_ENV] flag, the [Txn] can be read-only, else it needs to be a
    ///   read/write [Txn].
    /// @return this builder instance.
    public Stage3 txn(final Txn txn) {
      this.txn = Objects.requireNonNull(txn);
      return this;
    }

    /// Construct and open the [Dbi].
    ///
    /// If a [Txn] was supplied to the builder, it is the callers responsibility to commit and close
    /// the txn upon return from this method, else the created DB won't be retained.
    ///
    /// @throws org.lmdbjava.Dbi.FlagMismatchException When the Dbi already exists, is a named Dbi
    ///   and the flags are different to those already persisted in the Dbi. Or, when the Dbi
    ///   already exists, is empty, is unnamed and the flags are not a superset of those already
    ///   persisted. Or, when the Dbi already exists, is populated, is unnamed and the flags are
    ///   different to those already persisted.
    ///
    /// @return A newly constructed and opened [Dbi].
    public Dbi open() {
      if (txn != null) {
        return openDbi(txn);
      } else {
        try (final Txn localTxn = getTxn()) {
          final Dbi dbi = openDbi(localTxn);
          // even RO Txns require a commit to retain Dbi in Env
          localTxn.commit();
          return dbi;
        }
      }
    }

    private Txn getTxn() {
      return dbiBuilder.readOnly ? dbiBuilder.env.txnRead() : dbiBuilder.env.txnWrite();
    }

    private ComparatorFactory getComparatorFactory() {
      return switch (comparatorType) {
        case DEFAULT -> defaultComparatorFactory();
        case CALLBACK, ITERATOR ->
            flags ->
                Objects.requireNonNull(
                    comparatorFactory.create(flags), "comparatorFactory returned null");
        case NATIVE -> null;
      };
    }

    private Dbi openDbi(final Txn txn) {
      return new Dbi(
          dbiBuilder.env,
          txn,
          name,
          getComparatorFactory(),
          comparatorType == ComparatorType.CALLBACK,
          flagSetBuilder.build());
    }
  }

  private enum ComparatorType {
    /// Default Java comparator for [CursorIterable] KeyRange testing, LMDB comparator for
    /// insertion/iteration order.
    DEFAULT,
    /// Use LMDB native comparator for everything.
    NATIVE,
    /// Use the supplied custom Java-side comparator for everything.
    CALLBACK,
    /// Use the supplied custom Java-side comparator for [CursorIterable] KeyRange testing, LMDB
    /// comparator for insertion/iteration order.
    ITERATOR,
    ;
  }

  /// A factory for creating a [Comparator] from a [DbiFlagSet]
  @FunctionalInterface
  public interface ComparatorFactory {

    /// Creates a comparator for the supplied [DbiFlagSet]. This will only be called once during the
    /// initialisation of the [Dbi].
    ///
    /// @param dbiFlagSet The flags set on the DB that the returned [Comparator] will be used by.
    ///   The flags in the set may impact how the returned [Comparator] should behave.
    /// @return A [Comparator] applicable to the passed DB flags.
    Comparator<MemorySegment> create(final DbiFlagSet dbiFlagSet);
  }
}
