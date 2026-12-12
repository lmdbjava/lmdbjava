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
 * An LMDB transaction.
 *
 * <p>Only the exceptions are defined so far: they keep the names, result codes and messages of the
 * <code>org.lmdbjava</code> class of the same name. The rest of the class follows.
 */
public final class Txn {

  private Txn() {}

  /** Transaction must abort, has a child, or is invalid. */
  public static final class BadException extends LmdbNativeException {

    static final int MDB_BAD_TXN = -30_782;
    private static final long serialVersionUID = 1L;

    BadException() {
      super(MDB_BAD_TXN, "Transaction must abort, has a child, or is invalid");
    }
  }

  /** Invalid reuse of reader locktable slot. */
  public static final class BadReaderLockException extends LmdbNativeException {

    static final int MDB_BAD_RSLOT = -30_783;
    private static final long serialVersionUID = 1L;

    BadReaderLockException() {
      super(MDB_BAD_RSLOT, "Invalid reuse of reader locktable slot");
    }
  }

  /** The proposed R-W transaction is incompatible with a R-O Env. */
  public static class EnvIsReadOnly extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public EnvIsReadOnly() {
      super("Read-write Txn incompatible with read-only Env");
    }
  }

  /** The proposed transaction is incompatible with its parent transaction. */
  public static class IncompatibleParent extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public IncompatibleParent() {
      super("Transaction incompatible with its parent transaction");
    }
  }

  /** Transaction is not in a READY state. */
  public static final class NotReadyException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public NotReadyException() {
      super("Transaction is not in ready state");
    }
  }

  /** The current transaction has not been reset. */
  public static class NotResetException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public NotResetException() {
      super("Transaction has not been reset");
    }
  }

  /** The current transaction is not a read-only transaction. */
  public static class ReadOnlyRequiredException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public ReadOnlyRequiredException() {
      super("Not a read-only transaction");
    }
  }

  /** The current transaction is not a read-write transaction. */
  public static class ReadWriteRequiredException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public ReadWriteRequiredException() {
      super("Not a read-write transaction");
    }
  }

  /** The current transaction has already been reset. */
  public static class ResetException extends LmdbException {

    private static final long serialVersionUID = 1L;

    /** Creates a new instance. */
    public ResetException() {
      super("Transaction has already been reset");
    }
  }

  /** Transaction has too many dirty pages. */
  public static final class TxFullException extends LmdbNativeException {

    static final int MDB_TXN_FULL = -30_788;
    private static final long serialVersionUID = 1L;

    TxFullException() {
      super(MDB_TXN_FULL, "Transaction has too many dirty pages");
    }
  }
}
