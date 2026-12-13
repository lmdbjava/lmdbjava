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

import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.Objects;

/** Builds a {@link Dbi}, from {@link Env#createDbi()}: name, then comparator, then flags. */
public final class DbiBuilder {

  private final Env env;
  private final boolean readOnly;
  private byte[] name;

  DbiBuilder(final Env env, final boolean readOnly) {
    this.env = Objects.requireNonNull(env);
    this.readOnly = readOnly;
  }

  /**
   * Sets the database name, encoded in {@link Env#DEFAULT_NAME_CHARSET}.
   *
   * @param name name, or null for the unnamed database
   * @return the next stage
   */
  public Stage2 setDbName(final String name) {
    return setDbName(name == null ? null : name.getBytes(Env.DEFAULT_NAME_CHARSET));
  }

  /**
   * Sets the database name.
   *
   * @param name name, or null for the unnamed database
   * @return the next stage
   */
  public Stage2 setDbName(final byte[] name) {
    this.name = name;
    return new Stage2(this);
  }

  /**
   * Selects the unnamed database.
   *
   * @return the next stage
   */
  public Stage2 withoutDbName() {
    return setDbName((byte[]) null);
  }

  /** Chooses the comparator. */
  public static final class Stage2 {

    private final DbiBuilder dbiBuilder;
    private ComparatorFactory comparatorFactory;
    private ComparatorType comparatorType;

    private Stage2(final DbiBuilder dbiBuilder) {
      this.dbiBuilder = dbiBuilder;
    }

    /**
     * The default choice: LMDB orders the database with its own comparator, and {@link
     * CursorIterable} checks range keys with a Java comparator that matches it (see {@link
     * KeyComparators}), or with LMDB's <code>mdb_cmp</code> for {@link DbiFlags#MDB_REVERSEKEY}.
     *
     * <p>If the database is never iterated with a range, the native, default and iterator choices
     * behave the same.
     *
     * @return the next stage
     */
    public Stage3 withDefaultComparator() {
      this.comparatorType = ComparatorType.DEFAULT;
      return new Stage3(this);
    }

    /**
     * LMDB orders the database with its own comparator, and {@link CursorIterable} checks range
     * keys with LMDB's <code>mdb_cmp</code>, so range checks always agree with LMDB's order, at the
     * cost of a native call per check.
     *
     * @return the next stage
     */
    public Stage3 withNativeComparator() {
      this.comparatorType = ComparatorType.NATIVE;
      return new Stage3(this);
    }

    /**
     * LMDB calls back to a Java comparator for every comparison, so it sets the order of the
     * database, and {@link CursorIterable} uses the same comparator for range checks.
     *
     * <p>LMDB keeps one comparator per database in an environment. A {@link Dbi} later opened on
     * the database in this environment with another choice takes this comparator, and reads through
     * the normal bindings too, so LMDB never calls back from a critical call. This is checked when
     * a database is opened, not on each call. A database already open in this environment without a
     * callback comparator cannot be opened with one until its handle is closed: its {@link Dbi}
     * objects read through the critical bindings. The unnamed database cannot have a callback
     * comparator: LMDB looks up every named database in it, so a critical read of any named
     * database could call the comparator. The comparator's upcall stub is allocated in the
     * environment's arena when the database is opened and lives until the arena closes. The
     * comparator gets each key as a segment over LMDB's memory, valid only during the call.
     *
     * <p>The comparator must not throw. It runs as an upcall from inside LMDB, and an exception
     * cannot unwind through LMDB's C frames, so the Foreign Function and Memory API ends the JVM if
     * one escapes. Nothing catches it, so no call pays for a check.
     *
     * <p>A database with a callback comparator uses the normal, not the critical, bindings for its
     * reads, as a critical call must not call back into Java.
     *
     * @param comparatorFactory creates the comparator, once, from the database's stored flags; it
     *     must not return null
     * @return the next stage
     */
    public Stage3 withCallbackComparator(final ComparatorFactory comparatorFactory) {
      this.comparatorFactory = Objects.requireNonNull(comparatorFactory);
      this.comparatorType = ComparatorType.CALLBACK;
      return new Stage3(this);
    }

    /**
     * <strong>Use only if you understand the implications.</strong> LMDB orders the database with
     * its own comparator, and {@link CursorIterable} checks range keys with the given comparator,
     * which must order keys exactly as LMDB does, or ranges will start and stop in the wrong
     * places.
     *
     * @param comparatorFactory creates the comparator, once, from the database's stored flags; it
     *     must not return null
     * @return the next stage
     */
    public Stage3 withIteratorComparator(final ComparatorFactory comparatorFactory) {
      this.comparatorFactory = Objects.requireNonNull(comparatorFactory);
      this.comparatorType = ComparatorType.ITERATOR;
      return new Stage3(this);
    }
  }

  /** Sets the flags and transaction, and opens the database. */
  public static final class Stage3 {

    private final Stage2 stage2;
    private final AbstractFlagSet.Builder<DbiFlags, DbiFlagSet> flagSetBuilder =
        DbiFlagSet.builder();
    private Txn txn = null;

    private Stage3(final Stage2 stage2) {
      this.stage2 = stage2;
    }

    /**
     * Replaces the database flags.
     *
     * @param dbiFlags flags; nulls are ignored
     * @return this stage
     */
    public Stage3 setDbiFlags(final Collection<DbiFlags> dbiFlags) {
      flagSetBuilder.clear();
      if (dbiFlags != null) {
        dbiFlags.stream().filter(Objects::nonNull).forEach(flagSetBuilder::addFlag);
      }
      return this;
    }

    /**
     * Replaces the database flags.
     *
     * @param dbiFlags flags; nulls are ignored
     * @return this stage
     */
    public Stage3 setDbiFlags(final DbiFlags... dbiFlags) {
      flagSetBuilder.clear();
      if (dbiFlags != null) {
        Arrays.stream(dbiFlags).filter(Objects::nonNull).forEach(flagSetBuilder::addFlag);
      }
      return this;
    }

    /**
     * Replaces the database flags.
     *
     * @param dbiFlagSet flags, or null for none
     * @return this stage
     */
    public Stage3 setDbiFlags(final DbiFlagSet dbiFlagSet) {
      flagSetBuilder.clear();
      if (dbiFlagSet != null) {
        flagSetBuilder.setFlags(dbiFlagSet.getFlags());
      }
      return this;
    }

    /**
     * Adds a database flag.
     *
     * @param dbiFlag flag
     * @return this stage
     */
    public Stage3 addDbiFlag(final DbiFlags dbiFlag) {
      flagSetBuilder.addFlag(dbiFlag);
      return this;
    }

    /**
     * Adds database flags.
     *
     * @param dbiFlagSet flags, or null for none
     * @return this stage
     */
    public Stage3 addDbiFlags(final DbiFlagSet dbiFlagSet) {
      if (dbiFlagSet != null) {
        flagSetBuilder.addFlags(dbiFlagSet.getFlags());
      }
      return this;
    }

    /**
     * Opens the database in this transaction, rather than in one of its own.
     *
     * @param txn transaction
     * @return this stage
     */
    public Stage3 setTxn(final Txn txn) {
      this.txn = Objects.requireNonNull(txn);
      return this;
    }

    /**
     * Opens the database.
     *
     * @return the database handle
     */
    public Dbi open() {
      final DbiBuilder dbiBuilder = stage2.dbiBuilder;
      if (txn != null) {
        return openDbi(txn, dbiBuilder);
      }
      try (Txn localTxn =
          dbiBuilder.readOnly ? dbiBuilder.env.txnRead() : dbiBuilder.env.txnWrite()) {
        final Dbi dbi = openDbi(localTxn, dbiBuilder);
        // even RO Txns require a commit to retain Dbi in Env
        localTxn.commit();
        return dbi;
      }
    }

    private ComparatorFactory comparatorFactory() {
      switch (stage2.comparatorType) {
        case DEFAULT:
          return DEFAULT_COMPARATOR_FACTORY;
        case CALLBACK:
        case ITERATOR:
          final ComparatorFactory factory = stage2.comparatorFactory;
          return flags ->
              Objects.requireNonNull(factory.create(flags), "comparatorFactory returned null");
        case NATIVE:
          return null;
        default:
          throw new IllegalStateException("Unexpected comparatorType " + stage2.comparatorType);
      }
    }

    private Dbi openDbi(final Txn txn, final DbiBuilder dbiBuilder) {
      return new Dbi(
          dbiBuilder.env,
          txn,
          dbiBuilder.name,
          comparatorFactory(),
          stage2.comparatorType == ComparatorType.CALLBACK,
          flagSetBuilder.build());
    }
  }

  /**
   * The comparators for {@link Stage2#withDefaultComparator()}: the Java comparator matching LMDB
   * for the database's stored flags, or none for {@link DbiFlags#MDB_REVERSEKEY}, whose keys LMDB
   * compares.
   */
  static final ComparatorFactory DEFAULT_COMPARATOR_FACTORY =
      flags -> flags.isSet(DbiFlags.MDB_REVERSEKEY) ? null : KeyComparators.getComparator(flags);

  private enum ComparatorType {
    /** LMDB's order; a matching Java comparator for range checks. */
    DEFAULT,
    /** LMDB's order; <code>mdb_cmp</code> for range checks. */
    NATIVE,
    /** A Java comparator, called back by LMDB, for everything. */
    CALLBACK,
    /** LMDB's order; the given Java comparator for range checks. */
    ITERATOR,
  }

  /** Creates a database's comparator from its flags. */
  @FunctionalInterface
  public interface ComparatorFactory {

    /**
     * Creates the comparator, once, when the database is opened.
     *
     * @param dbiFlagSet the flags LMDB stored for the database, which may change how keys compare
     * @return the comparator for those flags
     */
    Comparator<MemorySegment> create(DbiFlagSet dbiFlagSet);
  }
}
