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

/** Staged builder for building a {@link Dbi} */
public final class DbiBuilder {

  private final Env env;
  private final boolean readOnly;
  private byte[] name;

  DbiBuilder(final Env env, final boolean readOnly) {
    this.env = Objects.requireNonNull(env);
    this.readOnly = readOnly;
  }

  /**
   * The comparators used by {@link Stage2#defaultComparator()}: the Java comparator for the
   * database's stored flags, or none for {@link DbiFlags#MDB_REVERSEKEY}.
   */
  static ComparatorFactory defaultComparatorFactory() {
    // LmdbJava has no Java comparator for MDB_REVERSEKEY order, so LMDB compares those keys
    return flags -> flags.isSet(MDB_REVERSEKEY) ? null : KeyComparators.forFlags(flags);
  }

  /**
   * Create the {@link Dbi} with the passed name.
   *
   * <p>The name will be converted into bytes using {@link StandardCharsets#UTF_8}.
   *
   * @param name The name of the database or null for the unnamed database (see also {@link
   *     DbiBuilder#unnamed()})
   * @return The next builder stage.
   */
  public Stage2 name(final String name) {
    // Null name is allowed so no null check
    final byte[] nameBytes = name == null ? null : name.getBytes(Env.DEFAULT_NAME_CHARSET);
    return name(nameBytes);
  }

  /**
   * Create the {@link Dbi} with the passed name in byte[] form.
   *
   * @param name The name of the database in byte form.
   * @return The next builder stage.
   */
  public Stage2 name(final byte[] name) {
    // Null name is allowed so no null check
    this.name = name;
    return new Stage2(this);
  }

  /**
   * Create the {@link Dbi} without a name.
   *
   * <p>Equivalent to passing null to {@link DbiBuilder#name(String)} or {@link
   * DbiBuilder#name(byte[])}.
   *
   * <p>Note: The 'unnamed database' is used by LMDB to store the names of named databases, with the
   * database name being the key. Use of the unnamed database is intended for simple applications
   * with only one database.
   *
   * @return The next builder stage.
   */
  public Stage2 unnamed() {
    return name((byte[]) null);
  }

  /** Intermediate builder stage for constructing a {@link Dbi}. */
  public static final class Stage2 {

    private final DbiBuilder dbiBuilder;

    private ComparatorFactory comparatorFactory;
    private ComparatorType comparatorType;

    private Stage2(final DbiBuilder dbiBuilder) {
      this.dbiBuilder = dbiBuilder;
    }

    /**
     * Choose a {@link LongDbi}, whose keys are native-order {@code long}s compared as unsigned
     * numbers, instead of a {@link MemorySegmentDbi}.
     *
     * <p>{@link DbiFlags#MDB_INTEGERKEY} is added to the flags automatically; a callback or
     * iterator comparator cannot be used, since a {@link LongDbi}'s keys are always compared as
     * unsigned longs.
     *
     * @return the next builder stage
     */
    public LongStage2 longKeys() {
      return new LongStage2(dbiBuilder);
    }

    /**
     * Choose an {@link IntDbi}, whose keys are native-order {@code int}s compared as unsigned
     * numbers, instead of a {@link MemorySegmentDbi}.
     *
     * <p>{@link DbiFlags#MDB_INTEGERKEY} is added to the flags automatically; a callback or
     * iterator comparator cannot be used, since an {@link IntDbi}'s keys are always compared as
     * unsigned ints.
     *
     * @return the next builder stage
     */
    public IntStage2 intKeys() {
      return new IntStage2(dbiBuilder);
    }

    /**
     * This is the <strong>default</strong> choice when it comes to choosing a comparator. If you
     * are not sure of the implications of the other methods then use this one as it is likely what
     * you want and also probably the most performant.
     *
     * <p>With this option, {@link CursorIterable} will make use of the LmdbJava's default Java-side
     * comparators when comparing iteration keys to the start/stop keys. LMDB will use its own
     * comparator for controlling insertion order in the database. The two comparators are
     * functionally identical.
     *
     * <p>This option may be slightly more performant than when using {@link
     * Stage2#nativeComparator()} which calls down to LMDB for ALL comparison operations.
     *
     * <p>If you do not intend to use {@link CursorIterable} then it doesn't matter whether you
     * choose {@link Stage2#nativeComparator()}, {@link Stage2#defaultComparator()} or {@link
     * Stage2#iteratorComparator(ComparatorFactory)} as these comparators will never be used.
     *
     * @return The next builder stage.
     */
    public Stage3 defaultComparator() {
      this.comparatorType = ComparatorType.DEFAULT;
      return new Stage3(this);
    }

    /**
     * With this option, {@link CursorIterable} will call down to LMDB's {@code mdb_cmp} method when
     * comparing iteration keys to start/stop keys. This ensures LmdbJava is comparing start/stop
     * keys using the same comparator that is used for insertion order into the db.
     *
     * <p>This option may be slightly less performant than when using {@link
     * Stage2#defaultComparator()} as it needs to call down to LMDB to perform the comparisons,
     * however it guarantees that {@link CursorIterable} key comparison matches LMDB key comparison.
     *
     * <p>If you do not intend to use {@link CursorIterable} then it doesn't matter whether you
     * choose {@link Stage2#nativeComparator()}, {@link Stage2#defaultComparator()} or {@link
     * Stage2#iteratorComparator(ComparatorFactory)} as these comparators will never be used.
     *
     * @return The next builder stage.
     */
    public Stage3 nativeComparator() {
      this.comparatorType = ComparatorType.NATIVE;
      return new Stage3(this);
    }

    /**
     * Provide a java-side {@link Comparator} that LMDB will call back to for <strong>all</strong>
     * comparison operations. Therefore, it will be called by LMDB to manage database
     * insertion/iteration order. It will also be used for {@link CursorIterable} start/stop key
     * comparisons.
     *
     * <p>It can be useful if you need to sort your database using some other method, e.g. signed
     * keys or case-insensitive order. Note, if you need keys stored in reverse order, see {@link
     * DbiFlags#MDB_REVERSEKEY} and {@link DbiFlags#MDB_REVERSEDUP}.
     *
     * <p>As this requires LMDB to call back to java, this will be less performant than using LMDB's
     * default comparators, but allows for total control over the order in which entries are stored
     * in the database.
     *
     * <p>An exception cannot pass back through LMDB. If the comparator throws, LMDB is given 0 and
     * the transaction ends with a {@link Dbi.ComparatorException}: it is aborted rather than
     * committed, as the comparisons it made can no longer be trusted. The failure is kept for the
     * thread the comparator ran on, so end the transaction on the thread that last used it.
     *
     * @param comparatorFactory A factory to create a comparator. {@link
     *     ComparatorFactory#create(DbiFlagSet)} will be called once during the initialisation of
     *     the {@link Dbi}. It must not return null.
     * @return The next builder stage.
     */
    public Stage3 callbackComparator(final ComparatorFactory comparatorFactory) {
      this.comparatorFactory = Objects.requireNonNull(comparatorFactory);
      this.comparatorType = ComparatorType.CALLBACK;
      return new Stage3(this);
    }

    /**
     * <strong>WARNING</strong>: Only use this if you fully understand the risks and implications.
     * <hr>
     *
     * <p>With this option, {@link CursorIterable} will make use of the passed comparator for
     * comparing iteration keys to start/stop keys. It has <strong>NO</strong> bearing on the
     * insert/iteration order of the database (which is controlled by LMDB's own comparators).
     *
     * <p>It is <strong>vital</strong> that this comparator is functionally identical to the one
     * used internally in LMDB for insertion/iteration order, else you will see unexpected behaviour
     * when using {@link CursorIterable}.
     *
     * <p>If you do not intend to use {@link CursorIterable} then it doesn't matter whether you
     * choose {@link Stage2#nativeComparator()}, {@link Stage2#defaultComparator()} or {@link
     * Stage2#iteratorComparator(ComparatorFactory)} as these comparators will never be used.
     *
     * @param comparatorFactory The comparator to use with {@link CursorIterable}. {@link
     *     ComparatorFactory#create(DbiFlagSet)} will be called once during the initialisation of
     *     the {@link Dbi}. It must not return null.
     * @return The next builder stage.
     */
    public Stage3 iteratorComparator(final ComparatorFactory comparatorFactory) {
      this.comparatorFactory = Objects.requireNonNull(comparatorFactory);
      this.comparatorType = ComparatorType.ITERATOR;
      return new Stage3(this);
    }
  }

  /** Final stage builder for constructing a {@link Dbi}. */
  public static final class Stage3 {

    private final Stage2 stage2;
    private final AbstractFlagSet.Builder<DbiFlags, DbiFlagSet> flagSetBuilder =
        DbiFlagSetImpl.builder();
    private Txn txn = null;

    private Stage3(Stage2 stage2) {
      this.stage2 = stage2;
    }

    /**
     * Sets the flags used to open the database, replacing any set before.
     *
     * <p>An existing database keeps the flags it was created with, so these flags only take effect
     * when the database is created.
     *
     * @param dbiFlags the flags to open the database with. A null array clears them, and null items
     *     are ignored.
     * @return this builder instance.
     */
    public Stage3 flags(final DbiFlags... dbiFlags) {
      flagSetBuilder.clear();
      if (dbiFlags != null) {
        Arrays.stream(dbiFlags).filter(Objects::nonNull).forEach(this.flagSetBuilder::addFlag);
      }
      return this;
    }

    /**
     * Sets the flags used to open the database, replacing any set before. Flags chosen
     * conditionally can be collected and passed as {@link DbiFlagSet#of(java.util.Collection)}.
     *
     * <p>An existing database keeps the flags it was created with, so these flags only take effect
     * when the database is created.
     *
     * @param dbiFlagSet the flags to open the database with. A null value clears them.
     * @return this builder instance.
     */
    public Stage3 flags(final DbiFlagSet dbiFlagSet) {
      flagSetBuilder.clear();
      if (dbiFlagSet != null) {
        this.flagSetBuilder.setFlags(dbiFlagSet.flags());
      }
      return this;
    }

    /**
     * Use the supplied transaction to open the {@link Dbi}.
     *
     * <p>The caller MUST commit the transaction after calling {@link Stage3#open()}, in order to
     * retain the <code>Dbi</code> in the <code>Env</code>. The caller is also responsible for
     * closing the transaction.
     *
     * <p>If you don't call this method to supply a {@link Txn}, a {@link Txn} will be opened for
     * the purpose of creating and opening the {@link Dbi}, then closed. Therefore, if you already
     * have a transaction open, you should supply that to avoid one blocking the other.
     *
     * @param txn transaction to use (required; not closed). If the {@link Env} was opened with the
     *     {@link EnvFlags#MDB_RDONLY_ENV} flag, the {@link Txn} can be read-only, else it needs to
     *     be a read/write {@link Txn}.
     * @return this builder instance.
     */
    public Stage3 txn(final Txn txn) {
      this.txn = Objects.requireNonNull(txn);
      return this;
    }

    /**
     * Construct and open the {@link Dbi}.
     *
     * <p>If a {@link Txn} was supplied to the builder, it is the callers responsibility to commit
     * and close the txn upon return from this method, else the created DB won't be retained.
     *
     * @return A newly constructed and opened {@link Dbi}.
     */
    public MemorySegmentDbi open() {
      final DbiBuilder dbiBuilder = stage2.dbiBuilder;
      if (txn != null) {
        return openDbi(txn, dbiBuilder);
      } else {
        try (final Txn localTxn = getTxn(dbiBuilder)) {
          final MemorySegmentDbi dbi = openDbi(localTxn, dbiBuilder);
          // even RO Txns require a commit to retain Dbi in Env
          localTxn.commit();
          return dbi;
        }
      }
    }

    private Txn getTxn(final DbiBuilder dbiBuilder) {
      return dbiBuilder.readOnly ? dbiBuilder.env.txnRead() : dbiBuilder.env.txnWrite();
    }

    private ComparatorFactory getComparatorFactory(
        final DbiBuilder dbiBuilder, final ComparatorType comparatorType) {
      switch (comparatorType) {
        case DEFAULT:
          return defaultComparatorFactory();
        case CALLBACK:
        case ITERATOR:
          return flags ->
              Objects.requireNonNull(
                  stage2.comparatorFactory.create(flags), "comparatorFactory returned null");
        case NATIVE:
          return null;
        default:
          throw new IllegalStateException("Unexpected comparatorType " + comparatorType);
      }
    }

    private MemorySegmentDbi openDbi(final Txn txn, final DbiBuilder dbiBuilder) {
      final ComparatorType comparatorType = stage2.comparatorType;
      return new MemorySegmentDbi(
          dbiBuilder.env,
          txn,
          dbiBuilder.name,
          getComparatorFactory(dbiBuilder, comparatorType),
          comparatorType == ComparatorType.CALLBACK,
          flagSetBuilder.build());
    }
  }

  /** Intermediate builder stage for constructing a {@link LongDbi}. */
  public static final class LongStage2 {

    private final DbiBuilder dbiBuilder;

    private LongStage2(final DbiBuilder dbiBuilder) {
      this.dbiBuilder = dbiBuilder;
    }

    /**
     * This is the <strong>default</strong> choice when it comes to choosing a comparator. See
     * {@link Stage2#defaultComparator()}.
     *
     * @return the next builder stage
     */
    public LongStage3 defaultComparator() {
      return new LongStage3(this, ComparatorType.DEFAULT);
    }

    /**
     * With this option, {@link LongCursorIterable} will call down to LMDB's {@code mdb_cmp} method
     * when comparing iteration keys to start/stop keys. See {@link Stage2#nativeComparator()}.
     *
     * @return the next builder stage
     */
    public LongStage3 nativeComparator() {
      return new LongStage3(this, ComparatorType.NATIVE);
    }
  }

  /** Final stage builder for constructing a {@link LongDbi}. */
  public static final class LongStage3 {

    private final LongStage2 stage2;
    private final ComparatorType comparatorType;
    private final AbstractFlagSet.Builder<DbiFlags, DbiFlagSet> flagSetBuilder =
        DbiFlagSetImpl.builder();
    private Txn txn = null;

    private LongStage3(final LongStage2 stage2, final ComparatorType comparatorType) {
      this.stage2 = stage2;
      this.comparatorType = comparatorType;
    }

    /**
     * Sets the flags used to open the database, replacing any set before. {@link
     * DbiFlags#MDB_INTEGERKEY} is added automatically and must not be passed here.
     *
     * @param dbiFlags the flags to open the database with. A null array clears them, and null items
     *     are ignored.
     * @return this builder instance.
     * @throws IllegalArgumentException if {@link DbiFlags#MDB_INTEGERKEY} or {@link
     *     DbiFlags#MDB_REVERSEKEY} is passed
     */
    public LongStage3 flags(final DbiFlags... dbiFlags) {
      flagSetBuilder.clear();
      if (dbiFlags != null) {
        Arrays.stream(dbiFlags)
            .filter(Objects::nonNull)
            .peek(LongStage3::checkFlag)
            .forEach(this.flagSetBuilder::addFlag);
      }
      return this;
    }

    /**
     * Sets the flags used to open the database, replacing any set before. {@link
     * DbiFlags#MDB_INTEGERKEY} is added automatically and must not be passed here.
     *
     * @param dbiFlagSet the flags to open the database with. A null value clears them.
     * @return this builder instance.
     * @throws IllegalArgumentException if {@link DbiFlags#MDB_INTEGERKEY} or {@link
     *     DbiFlags#MDB_REVERSEKEY} is set
     */
    public LongStage3 flags(final DbiFlagSet dbiFlagSet) {
      flagSetBuilder.clear();
      if (dbiFlagSet != null) {
        dbiFlagSet.flags().forEach(LongStage3::checkFlag);
        this.flagSetBuilder.setFlags(dbiFlagSet.flags());
      }
      return this;
    }

    private static void checkFlag(final DbiFlags flag) {
      if (flag == DbiFlags.MDB_INTEGERKEY) {
        throw new IllegalArgumentException("MDB_INTEGERKEY is added automatically by longKeys()");
      }
      if (flag == MDB_REVERSEKEY) {
        throw new IllegalArgumentException(
            "MDB_REVERSEKEY is incompatible with longKeys()'s forced numeric key order");
      }
    }

    /**
     * Use the supplied transaction to open the {@link LongDbi}. See {@link Stage3#txn(Txn)}.
     *
     * @param txn transaction to use (required; not closed)
     * @return this builder instance.
     */
    public LongStage3 txn(final Txn txn) {
      this.txn = Objects.requireNonNull(txn);
      return this;
    }

    /**
     * Construct and open the {@link LongDbi}.
     *
     * @return a newly constructed and opened {@link LongDbi}.
     */
    public LongDbi open() {
      final DbiBuilder dbiBuilder = stage2.dbiBuilder;
      flagSetBuilder.addFlag(DbiFlags.MDB_INTEGERKEY);
      if (txn != null) {
        return openDbi(txn, dbiBuilder);
      } else {
        try (final Txn localTxn = getTxn(dbiBuilder)) {
          final LongDbi dbi = openDbi(localTxn, dbiBuilder);
          // even RO Txns require a commit to retain Dbi in Env
          localTxn.commit();
          return dbi;
        }
      }
    }

    private Txn getTxn(final DbiBuilder dbiBuilder) {
      return dbiBuilder.readOnly ? dbiBuilder.env.txnRead() : dbiBuilder.env.txnWrite();
    }

    private LongDbi openDbi(final Txn txn, final DbiBuilder dbiBuilder) {
      final ComparatorFactory comparatorFactory =
          comparatorType == ComparatorType.DEFAULT ? defaultComparatorFactory() : null;
      return new LongDbi(
          dbiBuilder.env, txn, dbiBuilder.name, comparatorFactory, flagSetBuilder.build());
    }
  }

  /** Intermediate builder stage for constructing an {@link IntDbi}. */
  public static final class IntStage2 {

    private final DbiBuilder dbiBuilder;

    private IntStage2(final DbiBuilder dbiBuilder) {
      this.dbiBuilder = dbiBuilder;
    }

    /**
     * This is the <strong>default</strong> choice when it comes to choosing a comparator. See
     * {@link Stage2#defaultComparator()}.
     *
     * @return the next builder stage
     */
    public IntStage3 defaultComparator() {
      return new IntStage3(this, ComparatorType.DEFAULT);
    }

    /**
     * With this option, {@link IntCursorIterable} will call down to LMDB's {@code mdb_cmp} method
     * when comparing iteration keys to start/stop keys. See {@link Stage2#nativeComparator()}.
     *
     * @return the next builder stage
     */
    public IntStage3 nativeComparator() {
      return new IntStage3(this, ComparatorType.NATIVE);
    }
  }

  /** Final stage builder for constructing an {@link IntDbi}. */
  public static final class IntStage3 {

    private final IntStage2 stage2;
    private final ComparatorType comparatorType;
    private final AbstractFlagSet.Builder<DbiFlags, DbiFlagSet> flagSetBuilder =
        DbiFlagSetImpl.builder();
    private Txn txn = null;

    private IntStage3(final IntStage2 stage2, final ComparatorType comparatorType) {
      this.stage2 = stage2;
      this.comparatorType = comparatorType;
    }

    /**
     * Sets the flags used to open the database, replacing any set before. {@link
     * DbiFlags#MDB_INTEGERKEY} is added automatically and must not be passed here.
     *
     * @param dbiFlags the flags to open the database with. A null array clears them, and null items
     *     are ignored.
     * @return this builder instance.
     * @throws IllegalArgumentException if {@link DbiFlags#MDB_INTEGERKEY} or {@link
     *     DbiFlags#MDB_REVERSEKEY} is passed
     */
    public IntStage3 flags(final DbiFlags... dbiFlags) {
      flagSetBuilder.clear();
      if (dbiFlags != null) {
        Arrays.stream(dbiFlags)
            .filter(Objects::nonNull)
            .peek(IntStage3::checkFlag)
            .forEach(this.flagSetBuilder::addFlag);
      }
      return this;
    }

    /**
     * Sets the flags used to open the database, replacing any set before. {@link
     * DbiFlags#MDB_INTEGERKEY} is added automatically and must not be passed here.
     *
     * @param dbiFlagSet the flags to open the database with. A null value clears them.
     * @return this builder instance.
     * @throws IllegalArgumentException if {@link DbiFlags#MDB_INTEGERKEY} or {@link
     *     DbiFlags#MDB_REVERSEKEY} is set
     */
    public IntStage3 flags(final DbiFlagSet dbiFlagSet) {
      flagSetBuilder.clear();
      if (dbiFlagSet != null) {
        dbiFlagSet.flags().forEach(IntStage3::checkFlag);
        this.flagSetBuilder.setFlags(dbiFlagSet.flags());
      }
      return this;
    }

    private static void checkFlag(final DbiFlags flag) {
      if (flag == DbiFlags.MDB_INTEGERKEY) {
        throw new IllegalArgumentException("MDB_INTEGERKEY is added automatically by intKeys()");
      }
      if (flag == MDB_REVERSEKEY) {
        throw new IllegalArgumentException(
            "MDB_REVERSEKEY is incompatible with intKeys()'s forced numeric key order");
      }
    }

    /**
     * Use the supplied transaction to open the {@link IntDbi}. See {@link Stage3#txn(Txn)}.
     *
     * @param txn transaction to use (required; not closed)
     * @return this builder instance.
     */
    public IntStage3 txn(final Txn txn) {
      this.txn = Objects.requireNonNull(txn);
      return this;
    }

    /**
     * Construct and open the {@link IntDbi}.
     *
     * @return a newly constructed and opened {@link IntDbi}.
     */
    public IntDbi open() {
      final DbiBuilder dbiBuilder = stage2.dbiBuilder;
      flagSetBuilder.addFlag(DbiFlags.MDB_INTEGERKEY);
      if (txn != null) {
        return openDbi(txn, dbiBuilder);
      } else {
        try (final Txn localTxn = getTxn(dbiBuilder)) {
          final IntDbi dbi = openDbi(localTxn, dbiBuilder);
          // even RO Txns require a commit to retain Dbi in Env
          localTxn.commit();
          return dbi;
        }
      }
    }

    private Txn getTxn(final DbiBuilder dbiBuilder) {
      return dbiBuilder.readOnly ? dbiBuilder.env.txnRead() : dbiBuilder.env.txnWrite();
    }

    private IntDbi openDbi(final Txn txn, final DbiBuilder dbiBuilder) {
      final ComparatorFactory comparatorFactory =
          comparatorType == ComparatorType.DEFAULT ? defaultComparatorFactory() : null;
      return new IntDbi(
          dbiBuilder.env, txn, dbiBuilder.name, comparatorFactory, flagSetBuilder.build());
    }
  }

  private enum ComparatorType {
    /**
     * Default Java comparator for {@link CursorIterable} KeyRange testing, LMDB comparator for
     * insertion/iteration order.
     */
    DEFAULT,
    /** Use LMDB native comparator for everything. */
    NATIVE,
    /** Use the supplied custom Java-side comparator for everything. */
    CALLBACK,
    /**
     * Use the supplied custom Java-side comparator for {@link CursorIterable} KeyRange testing,
     * LMDB comparator for insertion/iteration order.
     */
    ITERATOR,
    ;
  }

  /** A factory for creating a {@link Comparator} from a {@link DbiFlagSet} */
  @FunctionalInterface
  public interface ComparatorFactory {

    /**
     * Creates a comparator for the supplied {@link DbiFlagSet}. This will only be called once
     * during the initialisation of the {@link Dbi}.
     *
     * @param dbiFlagSet The flags set on the DB that the returned {@link Comparator} will be used
     *     by. The flags in the set may impact how the returned {@link Comparator} should behave.
     * @return A {@link Comparator} applicable to the passed DB flags.
     */
    Comparator<MemorySegment> create(final DbiFlagSet dbiFlagSet);
  }
}
