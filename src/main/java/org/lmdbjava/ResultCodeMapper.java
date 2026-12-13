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

import org.lmdbjava.Txn.BadException;
import org.lmdbjava.Txn.BadReaderLockException;
import org.lmdbjava.Txn.TxFullException;

/**
 * Maps a LMDB C result code to the equivalent Java exception.
 *
 * <p>The immutable nature of all LMDB exceptions means the mapper internally maintains a table of
 * them.
 */
final class ResultCodeMapper {

  /** Successful result. */
  static final int MDB_SUCCESS = 0;

  private ResultCodeMapper() {}

  /**
   * Checks the result code and raises an exception is not {@link #MDB_SUCCESS}.
   *
   * @param rc the LMDB result code
   */
  static void checkRc(final int rc) {
    // Small enough to inline at every call, leaving the mapping out of line.
    if (rc != MDB_SUCCESS) {
      throw exception(rc);
    }
  }

  private static LmdbNativeException exception(final int rc) {
    switch (rc) {
      case Dbi.BadDbiException.MDB_BAD_DBI:
        return new Dbi.BadDbiException();
      case BadReaderLockException.MDB_BAD_RSLOT:
        return new BadReaderLockException();
      case BadException.MDB_BAD_TXN:
        return new BadException();
      case Dbi.BadValueSizeException.MDB_BAD_VALSIZE:
        return new Dbi.BadValueSizeException();
      case LmdbNativeException.PageCorruptedException.MDB_CORRUPTED:
        return new LmdbNativeException.PageCorruptedException();
      case Cursor.FullException.MDB_CURSOR_FULL:
        return new Cursor.FullException();
      case Dbi.DbFullException.MDB_DBS_FULL:
        return new Dbi.DbFullException();
      case Dbi.IncompatibleException.MDB_INCOMPATIBLE:
        return new Dbi.IncompatibleException();
      case Env.FileInvalidException.MDB_INVALID:
        return new Env.FileInvalidException();
      case Dbi.KeyExistsException.MDB_KEYEXIST:
        return new Dbi.KeyExistsException();
      case Env.MapFullException.MDB_MAP_FULL:
        return new Env.MapFullException();
      case Dbi.MapResizedException.MDB_MAP_RESIZED:
        return new Dbi.MapResizedException();
      case Dbi.KeyNotFoundException.MDB_NOTFOUND:
        return new Dbi.KeyNotFoundException();
      case LmdbNativeException.PageFullException.MDB_PAGE_FULL:
        return new LmdbNativeException.PageFullException();
      case LmdbNativeException.PageNotFoundException.MDB_PAGE_NOTFOUND:
        return new LmdbNativeException.PageNotFoundException();
      case LmdbNativeException.PanicException.MDB_PANIC:
        return new LmdbNativeException.PanicException();
      case Env.ReadersFullException.MDB_READERS_FULL:
        return new Env.ReadersFullException();
      case LmdbNativeException.TlsFullException.MDB_TLS_FULL:
        return new LmdbNativeException.TlsFullException();
      case TxFullException.MDB_TXN_FULL:
        return new TxFullException();
      case Env.VersionMismatchException.MDB_VERSION_MISMATCH:
        return new Env.VersionMismatchException();
      default:
        // LMDB's own codes are negative, and later LMDB releases add codes not mapped above
        if (rc < 0) {
          return new LmdbNativeException(rc, Library.LIB.mdb_strerror(rc));
        }
        return new LmdbNativeException.ConstantDerivedException(rc, Library.LIB.mdb_strerror(rc));
    }
  }
}
