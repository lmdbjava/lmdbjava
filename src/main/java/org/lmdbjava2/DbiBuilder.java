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

import java.util.Arrays;
import java.util.Collection;
import java.util.Objects;

/**
 * Builds a {@link Dbi}, from {@link Env#createDbi()}: name, then comparator, then flags.
 *
 * <p>Only LMDB's own comparators are available so far. Java comparators, for iteration and as
 * callbacks, come with iteration.
 */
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

    private Stage2(final DbiBuilder dbiBuilder) {
      this.dbiBuilder = dbiBuilder;
    }

    /**
     * Uses LMDB's default order for the database's flags.
     *
     * @return the next stage
     */
    public Stage3 withDefaultComparator() {
      return new Stage3(this);
    }

    /**
     * Uses LMDB's own comparator, as {@link #withDefaultComparator()} does until Java comparators
     * are available.
     *
     * @return the next stage
     */
    public Stage3 withNativeComparator() {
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

    private Dbi openDbi(final Txn txn, final DbiBuilder dbiBuilder) {
      return new Dbi(dbiBuilder.env, txn, dbiBuilder.name, flagSetBuilder.build());
    }
  }
}
