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

import static java.lang.Integer.MAX_VALUE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;
import static org.lmdbjava2.Cursor.FullException.MDB_CURSOR_FULL;
import static org.lmdbjava2.Meta.error;
import static org.lmdbjava2.ResultCodeMapper.checkRc;
import static org.lmdbjava2.TestUtils.invokePrivateConstructor;

import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.lmdbjava2.Cursor.FullException;
import org.lmdbjava2.Dbi.BadDbiException;
import org.lmdbjava2.Dbi.BadValueSizeException;
import org.lmdbjava2.Dbi.DbFullException;
import org.lmdbjava2.Dbi.IncompatibleException;
import org.lmdbjava2.Dbi.KeyExistsException;
import org.lmdbjava2.Dbi.KeyNotFoundException;
import org.lmdbjava2.Dbi.MapResizedException;
import org.lmdbjava2.Env.FileInvalidException;
import org.lmdbjava2.Env.MapFullException;
import org.lmdbjava2.Env.ReadersFullException;
import org.lmdbjava2.Env.VersionMismatchException;
import org.lmdbjava2.LmdbNativeException.ConstantDerivedException;
import org.lmdbjava2.LmdbNativeException.PageCorruptedException;
import org.lmdbjava2.LmdbNativeException.PageFullException;
import org.lmdbjava2.LmdbNativeException.PageNotFoundException;
import org.lmdbjava2.LmdbNativeException.PanicException;
import org.lmdbjava2.LmdbNativeException.TlsFullException;
import org.lmdbjava2.Txn.BadException;
import org.lmdbjava2.Txn.BadReaderLockException;
import org.lmdbjava2.Txn.TxFullException;

/** Test {@link ResultCodeMapper} and {@link LmdbException}. */
public final class ResultCodeMapperTest {

  private static final Set<LmdbNativeException> EXCEPTIONS = new HashSet<>();
  private static final Set<Integer> RESULT_CODES = new HashSet<>();

  static {
    // separate collection instances used to simplify duplicate RC detection
    EXCEPTIONS.add(new BadDbiException());
    EXCEPTIONS.add(new BadReaderLockException());
    EXCEPTIONS.add(new BadException());
    EXCEPTIONS.add(new BadValueSizeException());
    EXCEPTIONS.add(new PageCorruptedException());
    EXCEPTIONS.add(new FullException());
    EXCEPTIONS.add(new DbFullException());
    EXCEPTIONS.add(new IncompatibleException());
    EXCEPTIONS.add(new FileInvalidException());
    EXCEPTIONS.add(new KeyExistsException());
    EXCEPTIONS.add(new MapFullException());
    EXCEPTIONS.add(new MapResizedException());
    EXCEPTIONS.add(new KeyNotFoundException());
    EXCEPTIONS.add(new PageFullException());
    EXCEPTIONS.add(new PageNotFoundException());
    EXCEPTIONS.add(new PanicException());
    EXCEPTIONS.add(new ReadersFullException());
    EXCEPTIONS.add(new TlsFullException());
    EXCEPTIONS.add(new TxFullException());
    EXCEPTIONS.add(new VersionMismatchException());

    for (final LmdbNativeException e : EXCEPTIONS) {
      RESULT_CODES.add(e.getResultCode());
    }
  }

  @Test
  void checkErrAll() {
    for (final Integer rc : RESULT_CODES) {
      try {
        checkRc(rc);
        fail("Exception expected for RC " + rc);
      } catch (final LmdbNativeException e) {
        assertThat(e.getResultCode()).isEqualTo(rc);
      }
    }
  }

  @Test
  void checkErrConstantDerived() {
    assertThatThrownBy(() -> checkRc(20)).isInstanceOf(ConstantDerivedException.class);
  }

  @Test
  void checkErrConstantDerivedMessage() {
    try {
      checkRc(2);
      fail("Should have raised exception");
    } catch (final ConstantDerivedException ex) {
      // The platform's own message: strerror on POSIX, FormatMessage on Windows
      assertThat(error(2)).isNotEmpty();
      assertThat(ex.getMessage()).contains(error(2)).contains("(2)");
    }
  }

  @Test
  void checkErrCursorFull() {
    assertThatThrownBy(() -> checkRc(MDB_CURSOR_FULL)).isInstanceOf(FullException.class);
  }

  @Test
  void checkErrUnknownResultCode() {
    // Any positive code is an errno value; one the platform does not know still gets its message
    assertThatThrownBy(() -> checkRc(MAX_VALUE))
        .isExactlyInstanceOf(ConstantDerivedException.class)
        .hasMessageContaining(error(MAX_VALUE))
        .extracting(ex -> ((LmdbNativeException) ex).getResultCode())
        .isEqualTo(MAX_VALUE);
  }

  @Test
  void checkErrUnmappedLmdbResultCode() {
    final int dbisBusy = -30_773;
    assertThatThrownBy(() -> checkRc(dbisBusy))
        .isExactlyInstanceOf(LmdbNativeException.class)
        .hasMessageContaining(error(dbisBusy))
        .extracting(ex -> ((LmdbNativeException) ex).getResultCode())
        .isEqualTo(dbisBusy);
  }

  @Test
  void messagesMayContainAPercentSign() {
    // Windows formats some system messages with an unexpanded %1
    final LmdbNativeException e = new LmdbNativeException(193, "%1 is not valid");
    assertThat(e.getMessage()).isEqualTo("%1 is not valid (193)");
    assertThat(new LmdbNativeException.ConstantDerivedException(5, "100% busy").getMessage())
        .isEqualTo("Platform constant error code: 100% busy (5)");
  }

  @Test
  void checkSuccessDoesNotThrow() {
    checkRc(ResultCodeMapper.MDB_SUCCESS);
  }

  @Test
  void coverPrivateConstructors() {
    invokePrivateConstructor(ResultCodeMapper.class);
  }

  @Test
  void lmdbExceptionPreservesRootCause() {
    final Exception cause = new IllegalStateException("root cause");
    final LmdbException e = new LmdbException("test", cause);
    assertThat(e.getCause()).isEqualTo(cause);
    assertThat(e.getMessage()).isEqualTo("test");
  }

  @Test
  void mapperReturnsUnique() {
    final Set<LmdbNativeException> seen = new HashSet<>();
    for (final Integer rc : RESULT_CODES) {
      try {
        checkRc(rc);
      } catch (final LmdbNativeException ex) {
        assertThat(ex).isNotNull();
        seen.add(ex);
      }
    }
    assertThat(seen).hasSize(RESULT_CODES.size());
  }

  @Test
  void noDuplicateResultCodes() {
    assertThat(RESULT_CODES.size()).isEqualTo(EXCEPTIONS.size());
  }
}
