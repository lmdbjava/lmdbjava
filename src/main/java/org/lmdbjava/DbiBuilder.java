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

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Objects;

/**
 * Staged builder for building a {@link Dbi}
 *
 * @param <T> buffer type
 */
public final class DbiBuilder<T> {

  private final Env<T> env;
  private final BufferProxy<T> proxy;
  private final boolean readOnly;

  DbiBuilder(final Env<T> env, final BufferProxy<T> proxy, final boolean readOnly) {
    this.env = Objects.requireNonNull(env);
    this.proxy = Objects.requireNonNull(proxy);
    this.readOnly = readOnly;
  }

  /**
   * The comparators used by {@link Stage2#defaultComparator()}: the proxy's Java comparator for the
   * database's stored flags, or none for {@link DbiFlags#MDB_REVERSEKEY}.
   */
  static <T> ComparatorFactory<T> defaultComparatorFactory(final BufferProxy<T> proxy) {
    // LmdbJava has no Java comparator for MDB_REVERSEKEY order, so LMDB compares those keys
    return flags -> flags.isSet(MDB_REVERSEKEY) ? null : proxy.getComparator(flags);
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
  public Stage2<T> name(final String name) {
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
  public Stage2<T> name(final byte[] name) {
    // Null name is allowed so no null check
    return new Stage2<>(this, name);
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
   * <p>LMDB resets the unnamed database's comparator whenever it is opened. If it was opened with
   * {@link Stage2#callbackComparator(ComparatorFactory)}, reopening it without one makes every
   * later write use LMDB's order, including writes through the first {@link Dbi}, so reopen it with
   * the same comparator.
   *
   * @return The next builder stage.
   */
  public Stage2<T> unnamed() {
    return name((byte[]) null);
  }

  /**
   * Intermediate builder stage for constructing a {@link Dbi}.
   *
   * @param <T> buffer type
   */
  public static final class Stage2<T> {

    private final DbiBuilder<T> dbiBuilder;
    private final byte[] name;

    private Stage2(final DbiBuilder<T> dbiBuilder, final byte[] name) {
      this.dbiBuilder = dbiBuilder;
      this.name = name;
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
    public Stage3<T> defaultComparator() {
      return new Stage3<>(this, ComparatorType.DEFAULT, null);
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
    public Stage3<T> nativeComparator() {
      return new Stage3<>(this, ComparatorType.NATIVE, null);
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
     * @param comparatorFactory A factory to create a comparator. {@link
     *     ComparatorFactory#create(DbiFlagSet)} will be called once during the initialisation of
     *     the {@link Dbi}. It must not return null.
     * @return The next builder stage.
     */
    public Stage3<T> callbackComparator(final ComparatorFactory<T> comparatorFactory) {
      return new Stage3<>(this, ComparatorType.CALLBACK, Objects.requireNonNull(comparatorFactory));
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
    public Stage3<T> iteratorComparator(final ComparatorFactory<T> comparatorFactory) {
      return new Stage3<>(this, ComparatorType.ITERATOR, Objects.requireNonNull(comparatorFactory));
    }
  }

  /**
   * Final stage builder for constructing a {@link Dbi}.
   *
   * @param <T> buffer type
   */
  public static final class Stage3<T> {

    private final DbiBuilder<T> dbiBuilder;
    private final byte[] name;
    private final ComparatorType comparatorType;
    private final ComparatorFactory<T> comparatorFactory;
    private final AbstractFlagSet.Builder<DbiFlags, DbiFlagSet> flagSetBuilder =
        DbiFlagSetImpl.builder();
    private Txn<T> txn = null;

    private Stage3(
        final Stage2<T> stage2,
        final ComparatorType comparatorType,
        final ComparatorFactory<T> comparatorFactory) {
      this.dbiBuilder = stage2.dbiBuilder;
      this.name = stage2.name;
      this.comparatorType = comparatorType;
      this.comparatorFactory = comparatorFactory;
    }

    /**
     * Sets the flags used to open the database, replacing any set before.
     *
     * <p>An existing database keeps the flags it was created with, so these flags only take effect
     * when the database is created.
     *
     * <p>If this method is on the hot path, then it is recommended to create and hold a {@link
     * DbiFlagSet} as a static variable then pass that in, rather than passing in multiple {@link
     * DbiFlags}.
     *
     * @param dbiFlags the flags to open the database with. A null array clears them, and null items
     *     are ignored.
     * @return this builder instance.
     */
    public Stage3<T> flags(final DbiFlags... dbiFlags) {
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
    public Stage3<T> flags(final DbiFlagSet dbiFlagSet) {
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
    public Stage3<T> txn(final Txn<T> txn) {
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
    public Dbi<T> open() {
      if (txn != null) {
        return openDbi(txn);
      } else {
        try (final Txn<T> localTxn = getTxn()) {
          final Dbi<T> dbi = openDbi(localTxn);
          // even RO Txns require a commit to retain Dbi in Env
          localTxn.commit();
          return dbi;
        }
      }
    }

    private Txn<T> getTxn() {
      return dbiBuilder.readOnly ? dbiBuilder.env.txnRead() : dbiBuilder.env.txnWrite();
    }

    private ComparatorFactory<T> getComparatorFactory() {
      switch (comparatorType) {
        case DEFAULT:
          return defaultComparatorFactory(dbiBuilder.proxy);
        case CALLBACK:
        case ITERATOR:
          return flags ->
              Objects.requireNonNull(
                  comparatorFactory.create(flags), "comparatorFactory returned null");
        case NATIVE:
          return null;
        default:
          throw new IllegalStateException("Unexpected comparatorType " + comparatorType);
      }
    }

    private Dbi<T> openDbi(final Txn<T> txn) {
      return new Dbi<>(
          dbiBuilder.env,
          txn,
          name,
          getComparatorFactory(),
          comparatorType == ComparatorType.CALLBACK,
          dbiBuilder.proxy,
          flagSetBuilder.build());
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

  /**
   * A factory for creating a {@link Comparator} from a {@link DbiFlagSet}
   *
   * @param <T> The type of buffer that will be compared by the created {@link Comparator}.
   */
  @FunctionalInterface
  public interface ComparatorFactory<T> {

    /**
     * Creates a comparator for the supplied {@link DbiFlagSet}. This will only be called once
     * during the initialisation of the {@link Dbi}.
     *
     * @param dbiFlagSet The flags set on the DB that the returned {@link Comparator} will be used
     *     by. The flags in the set may impact how the returned {@link Comparator} should behave.
     * @return A {@link Comparator} applicable to the passed DB flags.
     */
    Comparator<T> create(final DbiFlagSet dbiFlagSet);
  }
}
