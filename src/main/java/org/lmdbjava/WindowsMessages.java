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

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_CHAR;
import static java.lang.foreign.ValueLayout.JAVA_INT;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.invoke.MethodHandle;

/**
 * Messages for the result codes that LMDB's {@code mdb_strerror} formats on Windows into a buffer
 * on its own stack, which is gone by the time FFM returns. LMDB returns its own codes from a static
 * table and a few C runtime codes through {@code strerror}; every other code is formatted here with
 * {@code FormatMessageW} into memory the caller owns.
 */
final class WindowsMessages {

  static final boolean IS_WINDOWS = System.getProperty("os.name").startsWith("Windows");

  private static final int FORMAT_MESSAGE_FROM_SYSTEM = 0x1000;
  private static final int FORMAT_MESSAGE_IGNORE_INSERTS = 0x200;
  private static final int MAX_CHARS = 1_024;
  private static final int MDB_KEYEXIST = -30_799;

  private WindowsMessages() {}

  /** Whether LMDB, as loaded, would return a message for this code from its stack. */
  static boolean fromStack(final int rc) {
    // LMDB returns a static string for 0 before any system lookup
    if (rc == 0 || rc >= MDB_KEYEXIST && rc <= Loaded.LAST_LMDB_CODE) {
      return false;
    }
    return !(Loaded.LMDB_09 ? fromStrerror09(rc) : rc == 12 || rc == 22);
  }

  private static boolean fromStrerror09(final int rc) {
    return switch (rc) {
      case 2, 5, 12, 13, 16, 22, 28 -> true;
      default -> false;
    };
  }

  /** Facts about the loaded LMDB, read on the first error rather than while it loads. */
  private static final class Loaded {
    static final boolean LMDB_09 = Meta.version().major() == 0;
    // MDB_LAST_ERRCODE is MDB_BAD_DBI in 0.9 and MDB_ADDR_BUSY in 1.0
    static final int LAST_LMDB_CODE = LMDB_09 ? -30_780 : -30_769;
  }

  static String message(final int rc) {
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment buffer = arena.allocate(JAVA_CHAR, MAX_CHARS);
      final int chars =
          (int)
              Kernel32.FORMAT_MESSAGE.invokeExact(
                  FORMAT_MESSAGE_FROM_SYSTEM | FORMAT_MESSAGE_IGNORE_INSERTS,
                  MemorySegment.NULL,
                  rc,
                  0,
                  buffer,
                  MAX_CHARS,
                  MemorySegment.NULL);
      if (chars <= 0) {
        return "Windows error " + rc;
      }
      return new String(buffer.asSlice(0, chars * 2L).toArray(JAVA_CHAR)).strip();
    } catch (final Throwable t) {
      throw Library.rethrow(t);
    }
  }

  /** Bound on first use, so only on Windows. */
  private static final class Kernel32 {
    static final MethodHandle FORMAT_MESSAGE =
        Linker.nativeLinker()
            .downcallHandle(
                SymbolLookup.libraryLookup("kernel32", Arena.global())
                    .find("FormatMessageW")
                    .orElseThrow(),
                FunctionDescriptor.of(
                    JAVA_INT, JAVA_INT, ADDRESS, JAVA_INT, JAVA_INT, ADDRESS, JAVA_INT, ADDRESS));

    private Kernel32() {}
  }
}
