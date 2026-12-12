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

import static org.lmdbjava2.internal.Library.mdb_strerror;
import static org.lmdbjava2.internal.Library.string;

import org.lmdbjava2.Txn.BadException;
import org.lmdbjava2.Txn.BadReaderLockException;
import org.lmdbjava2.Txn.TxFullException;

/**
 * Maps a LMDB C result code to the equivalent Java exception.
 *
 * <p>LMDB's own codes map to the same exception types as in <code>org.lmdbjava</code>. A positive
 * code is an operating system error (an <code>errno</code> value) and becomes a {@link
 * LmdbNativeException.ConstantDerivedException} with the platform's message for it.
 */
final class ResultCodeMapper {

  /** Successful result. */
  static final int MDB_SUCCESS = 0;

  private ResultCodeMapper() {}

  /**
   * Checks the result code and raises an exception if not {@link #MDB_SUCCESS}.
   *
   * <p>The success test is all that inlines into callers; building the exception is out of line.
   *
   * @param rc the LMDB result code
   */
  static void checkRc(final int rc) {
    if (rc != MDB_SUCCESS) {
      throw exceptionFor(rc);
    }
  }

  /**
   * Returns the exception for a result code other than {@link #MDB_SUCCESS}.
   *
   * @param rc the LMDB result code
   * @return the exception to throw
   */
  static LmdbNativeException exceptionFor(final int rc) {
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
        break;
    }
    final String msg = string(mdb_strerror(rc));
    if (rc > 0) {
      return new LmdbNativeException.ConstantDerivedException(rc, msg);
    }
    // LMDB's own codes are negative, and later LMDB releases add codes not mapped above
    return new LmdbNativeException(rc, msg);
  }
}
