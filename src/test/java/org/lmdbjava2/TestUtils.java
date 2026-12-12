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

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;

/** Helpers for the <code>org.lmdbjava2</code> tests. */
public final class TestUtils {

  /** True when the loaded native library is LMDB 1.x. */
  public static final boolean LMDB_1 = Meta.version().major >= 1;

  private TestUtils() {}

  /**
   * Calls a class's private no-argument constructor, for coverage.
   *
   * @param clazz the class
   */
  public static void invokePrivateConstructor(final Class<?> clazz) {
    try {
      final Constructor<?> c = clazz.getDeclaredConstructor();
      c.setAccessible(true);
      c.newInstance();
    } catch (final NoSuchMethodException
        | InstantiationException
        | IllegalAccessException
        | IllegalArgumentException
        | InvocationTargetException e) {
      throw new LmdbException("Private construction failed", e);
    }
  }
}
