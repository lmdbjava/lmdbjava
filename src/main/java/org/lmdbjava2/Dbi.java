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

/**
 * An LMDB database within an environment.
 *
 * <p>Only the exceptions are defined so far: they keep the names, result codes and messages of the
 * <code>org.lmdbjava</code> class of the same name. The rest of the class follows.
 */
public final class Dbi {

  private Dbi() {}

  /** The specified DBI was changed unexpectedly. */
  public static final class BadDbiException extends LmdbNativeException {

    static final int MDB_BAD_DBI = -30_780;
    private static final long serialVersionUID = 1L;

    BadDbiException() {
      super(MDB_BAD_DBI, "The specified DBI was changed unexpectedly");
    }
  }

  /** Unsupported size of key/DB name/data, or wrong DUPFIXED size. */
  public static final class BadValueSizeException extends LmdbNativeException {

    static final int MDB_BAD_VALSIZE = -30_781;
    private static final long serialVersionUID = 1L;

    BadValueSizeException() {
      super(MDB_BAD_VALSIZE, "Unsupported size of key/DB name/data, or wrong DUPFIXED size");
    }
  }

  /** Environment maxdbs reached. */
  public static final class DbFullException extends LmdbNativeException {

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
  public static final class IncompatibleException extends LmdbNativeException {

    static final int MDB_INCOMPATIBLE = -30_784;
    private static final long serialVersionUID = 1L;

    IncompatibleException() {
      super(MDB_INCOMPATIBLE, "Operation and DB incompatible, or DB type changed");
    }
  }

  /** Key/data pair already exists. */
  public static final class KeyExistsException extends LmdbNativeException {

    static final int MDB_KEYEXIST = -30_799;
    private static final long serialVersionUID = 1L;

    KeyExistsException() {
      super(MDB_KEYEXIST, "key/data pair already exists");
    }
  }

  /** Key/data pair not found (EOF). */
  public static final class KeyNotFoundException extends LmdbNativeException {

    static final int MDB_NOTFOUND = -30_798;
    private static final long serialVersionUID = 1L;

    KeyNotFoundException() {
      super(MDB_NOTFOUND, "key/data pair not found (EOF)");
    }
  }

  /** Database contents grew beyond environment mapsize. */
  public static final class MapResizedException extends LmdbNativeException {

    static final int MDB_MAP_RESIZED = -30_785;
    private static final long serialVersionUID = 1L;

    MapResizedException() {
      super(MDB_MAP_RESIZED, "Database contents grew beyond environment mapsize");
    }
  }
}
