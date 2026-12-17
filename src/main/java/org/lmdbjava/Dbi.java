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

import java.nio.charset.Charset;
import java.util.List;

/** LMDB Database. */
public sealed interface Dbi permits AbstractDbi {

  /**
   * Close the database handle (normally unnecessary; use with caution).
   *
   * <p>It is very rare that closing a database handle is useful. There are also many
   * warnings/restrictions if closing a database handle (refer to the LMDB C documentation). As such
   * this is non-routine usage and this class does not track the open/closed state of the {@link
   * Dbi}. Advanced users are expected to have specific reasons for using this method and will
   * manage their own state accordingly.
   */
  void close();

  /**
   * Drops the data in this database, leaving the database open for further use.
   *
   * <p>This method slightly differs from the LMDB C API in that it does not provide support for
   * also closing the DB handle. If closing the DB handle is required, please see {@link #close()}.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   */
  void drop(Txn txn);

  /**
   * Drops the database. If delete is set to true, the database will be deleted and handle will be
   * closed. See {@link #close()} for implication of handle close. Otherwise, only the data in this
   * database will be dropped.
   *
   * @param txn transaction handle (not null; not committed; must be R-W)
   * @param delete whether database should be deleted.
   */
  void drop(Txn txn, boolean delete);

  /**
   * Obtains the name of this database.
   *
   * @return The name (it maybe null)
   */
  byte[] name();

  /**
   * Obtains the name of this database, using the {@link Env#DEFAULT_NAME_CHARSET} {@link Charset}.
   *
   * @return The name of this database, using the {@link Env#DEFAULT_NAME_CHARSET} {@link Charset}.
   */
  String nameAsString();

  /**
   * Obtains the name of this database, using the supplied {@link Charset}.
   *
   * @param charset The {@link Charset} to use when converting the DB from a byte[] to a {@link
   *     String}.
   * @return The name of the database. If this is the unnamed database an empty string will be
   *     returned.
   */
  String nameAsString(Charset charset);

  /**
   * Return DbiFlags for this Dbi.
   *
   * @param txn transaction handle (not null; not committed)
   * @return the list of flags this Dbi was created with
   */
  List<DbiFlags> listFlags(Txn txn);

  /**
   * Return statistics about this database.
   *
   * @param txn transaction handle (not null; not committed)
   * @return an immutable statistics object.
   */
  Stat stat(Txn txn);

  /**
   * Create a cursor handle.
   *
   * <p>A cursor is associated with a specific transaction and database. A cursor cannot be used
   * when its database handle is closed. Nor when its transaction has ended, except with {@link
   * Cursor#renew(org.lmdbjava.Txn)}. It can be discarded with {@link Cursor#close()}. A cursor in a
   * write-transaction can be closed before its transaction ends, and will otherwise be closed when
   * its transaction ends. A cursor in a read-only transaction must be closed explicitly, before or
   * after its transaction ends. It can be reused with {@link Cursor#renew(org.lmdbjava.Txn)} before
   * finally closing it.
   *
   * @param txn transaction handle (not null; not committed)
   * @return cursor handle
   */
  Cursor openCursor(Txn txn);

  /** A callback comparator threw, so its transaction was aborted. */
  final class ComparatorException extends LmdbException {

    private static final long serialVersionUID = 1L;

    ComparatorException(final Throwable cause) {
      super("Comparator threw, so the transaction was aborted", cause);
    }
  }

  /** The specified DBI was changed unexpectedly. */
  final class BadDbiException extends LmdbNativeException {

    static final int MDB_BAD_DBI = -30_780;
    private static final long serialVersionUID = 1L;

    BadDbiException() {
      super(MDB_BAD_DBI, "The specified DBI was changed unexpectedly");
    }
  }

  /** Unsupported size of key/DB name/data, or wrong DUPFIXED size. */
  final class BadValueSizeException extends LmdbNativeException {

    static final int MDB_BAD_VALSIZE = -30_781;
    private static final long serialVersionUID = 1L;

    BadValueSizeException() {
      super(MDB_BAD_VALSIZE, "Unsupported size of key/DB name/data, or wrong DUPFIXED size");
    }
  }

  /** Environment maxdbs reached. */
  final class DbFullException extends LmdbNativeException {

    static final int MDB_DBS_FULL = -30_791;
    private static final long serialVersionUID = 1L;

    DbFullException() {
      super(MDB_DBS_FULL, "Environment maxdbs reached");
    }
  }

  /**
   * Operation and DB incompatible, or DB type changed.
   *
   * <p>This can mean:
   *
   * <ul>
   *   <li>The operation expects an MDB_DUPSORT / MDB_DUPFIXED database.
   *   <li>Opening a named DB when the unnamed DB has MDB_DUPSORT / MDB_INTEGERKEY.
   *   <li>Accessing a data record as a database, or vice versa.
   *   <li>The database was dropped and recreated with different flags.
   * </ul>
   */
  final class IncompatibleException extends LmdbNativeException {

    static final int MDB_INCOMPATIBLE = -30_784;
    private static final long serialVersionUID = 1L;

    IncompatibleException() {
      super(MDB_INCOMPATIBLE, "Operation and DB incompatible, or DB type changed");
    }
  }

  /** Key/data pair already exists. */
  final class KeyExistsException extends LmdbNativeException {

    static final int MDB_KEYEXIST = -30_799;
    private static final long serialVersionUID = 1L;

    KeyExistsException() {
      super(MDB_KEYEXIST, "key/data pair already exists");
    }
  }

  /** Key/data pair not found (EOF). */
  final class KeyNotFoundException extends LmdbNativeException {

    static final int MDB_NOTFOUND = -30_798;
    private static final long serialVersionUID = 1L;

    KeyNotFoundException() {
      super(MDB_NOTFOUND, "key/data pair not found (EOF)");
    }
  }

  /** Database contents grew beyond environment mapsize. */
  final class MapResizedException extends LmdbNativeException {

    static final int MDB_MAP_RESIZED = -30_785;
    private static final long serialVersionUID = 1L;

    MapResizedException() {
      super(MDB_MAP_RESIZED, "Database contents grew beyond environment mapsize");
    }
  }
}
