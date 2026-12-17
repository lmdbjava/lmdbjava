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

import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static java.lang.ref.Reference.reachabilityFence;
import static java.util.Objects.requireNonNull;
import static org.lmdbjava.Env.SHOULD_CHECK;
import static org.lmdbjava.Library.LIB;
import static org.lmdbjava.MaskedFlag.isSet;
import static org.lmdbjava.ResultCodeMapper.checkRc;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import org.lmdbjava.DbiBuilder.ComparatorFactory;

abstract sealed class AbstractDbi implements Dbi permits MemorySegmentDbi, LongDbi, IntDbi {

  private static final MethodHandle CALLBACK = callbackHandle();

  // Used for CursorIterable range testing and/or native callbacks
  private static final ThreadLocal<Throwable> COMPARATOR_FAILURE = new ThreadLocal<>();
  // Set once any callback comparator has thrown, so ending transactions only look after that.
  private static volatile boolean comparatorThrew;

  final Comparator<MemorySegment> comparator;
  // Whether keys are in LMDB's default order, which prefix ranges rely on
  final boolean defaultKeyOrder;
  // Whether this database was opened with MDB_INTEGERKEY
  final boolean integerKey;
  // Whether a long/int range's bounds can be compared as unsigned numbers without
  // materializing a segment: MDB_INTEGERKEY is set, and either no Java comparator is in use
  // (LMDB's own native order) or the Java comparator is the one that matches it exactly.
  final boolean integerKeyOrder;
  final Env env;
  private final byte[] name;
  private final int ptr;
  private final DbiFlagSet dbiFlagSet;

  AbstractDbi(final Env env, final Txn txn, final byte[] name, final DbiFlagSet dbiFlagSet) {
    this(env, txn, name, null, false, dbiFlagSet);
  }

  AbstractDbi(
      final Env env,
      final Txn txn,
      final byte[] name,
      final ComparatorFactory comparatorFactory,
      final boolean nativeCb,
      final DbiFlagSet dbiFlagSet) {

    if (SHOULD_CHECK) {
      if (nativeCb && comparatorFactory == null) {
        throw new IllegalArgumentException("Is nativeCb is true, you must supply a comparator");
      }
      requireNonNull(env);
      requireNonNull(txn);
      requireNonNull(dbiFlagSet);
      txn.checkReady();
      txn.checkEnv(env);
      checkNoNul(name);
    }
    this.env = env;
    this.name = name == null ? null : Arrays.copyOf(name, name.length);
    this.dbiFlagSet = dbiFlagSet;
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment nativeName =
          name == null ? MemorySegment.NULL : nulTerminated(arena, name);
      final MemorySegment dbiPtr = arena.allocate(JAVA_INT);
      checkRc(LIB.mdb_dbi_open(txn.pointer(), nativeName, this.dbiFlagSet.mask(), dbiPtr));
      ptr = dbiPtr.get(JAVA_INT, 0);
    }
    // An existing database keeps the flags it was created with, whatever flags were requested,
    // so its comparator must be chosen from the flags LMDB stored
    final List<DbiFlags> storedFlags = storedFlags(txn);
    // LMDB keeps a callback comparator an earlier Dbi set on this database for the whole Env, so
    // keys are in its order and ranges must be checked in it too
    final Comparator<MemorySegment> inherited = nativeCb ? null : env.callbackOrder(ptr);
    if (inherited != null && name == null) {
      // Opening the unnamed DB resets its comparator, so restore the callback LMDB had
      checkRc(LIB.mdb_set_compare(txn.pointer(), ptr, env.callbackUpcall(ptr)));
    }
    if (inherited != null) {
      this.comparator = inherited;
    } else {
      this.comparator =
          comparatorFactory == null ? null : comparatorFactory.create(DbiFlagSet.of(storedFlags));
    }
    this.integerKey = storedFlags.contains(DbiFlags.MDB_INTEGERKEY);
    this.integerKeyOrder =
        integerKey && (this.comparator == null || KeyComparators.isIntegerKeys(this.comparator));
    this.defaultKeyOrder =
        !nativeCb
            && inherited == null
            && !storedFlags.contains(DbiFlags.MDB_REVERSEKEY)
            && !integerKey;
    if (nativeCb) {
      // LMDB will call back to this comparator for insertion/iteration order
      final MemorySegment callback = Library.upcall(CALLBACK.bindTo(this), Arena.ofAuto());
      checkRc(LIB.mdb_set_compare(txn.pointer(), ptr, callback));
      env.keepComparator(ptr, callback, comparator);
    }
  }

  private static MethodHandle callbackHandle() {
    try {
      return MethodHandles.lookup()
          .findVirtual(
              AbstractDbi.class,
              "compareCallback",
              MethodType.methodType(int.class, MemorySegment.class, MemorySegment.class));
    } catch (final ReflectiveOperationException e) {
      throw new LmdbException("Comparator callback unavailable", e);
    }
  }

  final void checkTxn(final Txn txn) {
    txn.checkReady();
    txn.checkEnv(env);
  }

  private static void checkNoNul(final byte[] name) {
    if (name == null) {
      return;
    }
    for (final byte b : name) {
      if (b == 0) {
        throw new IllegalArgumentException("Database name must not contain a NUL byte");
      }
    }
  }

  private static MemorySegment nulTerminated(final Arena arena, final byte[] name) {
    final MemorySegment segment = arena.allocate(name.length + 1L);
    MemorySegment.copy(name, 0, segment, JAVA_BYTE, 0, name.length);
    return segment;
  }

  private int compareCallback(final MemorySegment keyA, final MemorySegment keyB) {
    try {
      return comparator.compare(Segments.out(keyA), Segments.out(keyB));
    } catch (final Throwable t) {
      // An exception cannot unwind through LMDB, so the transaction rethrows it when it ends.
      if (COMPARATOR_FAILURE.get() == null) {
        COMPARATOR_FAILURE.set(t);
      }
      comparatorThrew = true;
      return 0;
    }
  }

  /** Takes what a callback comparator threw on this thread, if anything. */
  static Throwable takeComparatorFailure() {
    if (!comparatorThrew) {
      return null;
    }
    final Throwable failure = COMPARATOR_FAILURE.get();
    COMPARATOR_FAILURE.remove();
    return failure;
  }

  final int pointer() {
    return ptr;
  }

  final boolean integerKey() {
    return integerKey;
  }

  final boolean integerKeyOrder() {
    return integerKeyOrder;
  }

  @Override
  public final void close() {
    if (SHOULD_CHECK) {
      env.checkNotClosed();
    }
    LIB.mdb_dbi_close(env.pointer(), ptr);
    // LMDB never closes the unnamed DB, so it keeps calling its comparator
    if (name != null) {
      env.releaseComparator(ptr);
    }
  }

  @Override
  public final void drop(final Txn txn) {
    drop(txn, false);
  }

  @Override
  public final void drop(final Txn txn, final boolean delete) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
      txn.checkWritesAllowed();
    }
    final int del = delete ? 1 : 0;
    checkRc(LIB.mdb_drop(txn.pointer(), ptr, del));
    // Deleting closes the handle, and LMDB never deletes the unnamed DB
    if (delete && name != null) {
      env.releaseComparator(ptr);
    }
  }

  @Override
  public final byte[] name() {
    return name == null ? null : Arrays.copyOf(name, name.length);
  }

  static byte[] nameBytes(final String name) {
    return name == null ? null : name.getBytes(Env.DEFAULT_NAME_CHARSET);
  }

  @Override
  public final String nameAsString() {
    return nameAsString(Env.DEFAULT_NAME_CHARSET);
  }

  @Override
  public final String nameAsString(final Charset charset) {
    return nameAsString(this.name, charset);
  }

  static String nameAsString(final byte[] name, final Charset charset) {
    requireNonNull(charset);
    return name == null ? "" : new String(name, charset);
  }

  @Override
  public final List<DbiFlags> listFlags(final Txn txn) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
    }
    return storedFlags(txn);
  }

  private List<DbiFlags> storedFlags(final Txn txn) {
    final int flags;
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment resultPtr = arena.allocate(JAVA_INT);
      checkRc(LIB.mdb_dbi_flags(txn.pointer(), ptr, resultPtr));
      flags = resultPtr.get(JAVA_INT, 0);
    }

    final List<DbiFlags> result = new ArrayList<>();

    for (final DbiFlags flag : DbiFlags.values()) {
      if (isSet(flags, flag)) {
        result.add(flag);
      }
    }

    return result;
  }

  @Override
  public final Cursor openCursor(final Txn txn) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
    }
    final MemorySegment cursorPtr = txn.kv().pointerHandle();
    checkRc(LIB.mdb_cursor_open(txn.pointer(), ptr, cursorPtr.address()));
    reachabilityFence(cursorPtr);
    return new Cursor(cursorPtr.get(JAVA_LONG, 0), ptr, txn, env, integerKey);
  }

  @Override
  public final Stat stat(final Txn txn) {
    if (SHOULD_CHECK) {
      requireNonNull(txn);
      env.checkNotClosed();
      checkTxn(txn);
    }
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment stat = arena.allocate(Library.MDB_STAT);
      checkRc(LIB.mdb_stat(txn.pointer(), ptr, stat));
      return Stat.of(stat);
    }
  }

  @Override
  public String toString() {
    String name;
    try {
      name = nameAsString();
    } catch (Exception e) {
      name = "?";
    }
    return "Dbi{" + "name='" + name + "', dbiFlagSet=" + dbiFlagSet + '}';
  }
}
