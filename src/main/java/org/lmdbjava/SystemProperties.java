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

import java.util.Map;
import java.util.TreeMap;
import java.util.function.UnaryOperator;

/**
 * Every Java system property LmdbJava reads. Each is read once, when LmdbJava is first used, so set
 * them on the command line or before then.
 *
 * <p>Setting a property that LmdbJava 0.x read, which has since been renamed or removed, or an
 * invalid {@link #CHECKS} value, makes {@link Env#create()} throw an {@link IllegalStateException}
 * naming the problem, so a setting is never silently ignored.
 */
public final class SystemProperties {

  /**
   * Which optional checks to apply:
   *
   * <ul>
   *   <li>{@code all}, the default: every check. Use it in development and testing.
   *   <li>{@code none}: only the checks that cost nothing on critical paths, for production or
   *       benchmarks once a system has been tested with {@code all}.
   * </ul>
   *
   * <p>See {@link Env#SHOULD_CHECK}.
   */
  public static final String CHECKS = "lmdbjava.checks";

  /**
   * Path of an LMDB library to use instead of the embedded one, or {@code lmdb} for one installed
   * in the standard system paths. Takes precedence over {@link #LIBRARY_EMBEDDED}.
   */
  public static final String LIBRARY_PATH = "lmdbjava.library.path";

  /**
   * Classpath location of the embedded LMDB library to use, for when automatic resolution fails but
   * an embedded library is still wanted. It must include the classpath prefix (usually {@code
   * org/lmdbjava/native}).
   */
  public static final String LIBRARY_EMBEDDED = "lmdbjava.library.embedded";

  /**
   * An existing directory to extract the embedded LMDB library into, instead of {@code
   * java.io.tmpdir}. Ignored when {@link #LIBRARY_PATH} is set.
   */
  public static final String LIBRARY_EXTRACT_DIR = "lmdbjava.library.extract.dir";

  /**
   * How many entries of a range with a stop key are compared with that key, in a read-only
   * transaction, before the rest of the range is ended by key address instead.
   *
   * <ul>
   *   <li>Not set: 32.
   *   <li>0: off for every such range, whatever a range sets; a deployment-time off switch.
   *   <li>N &gt; 0: the default for every such range. A range can set its own value, including 0
   *       for off, with {@link KeyRange.RangeBuilder#addressThreshold(int)}.
   * </ul>
   *
   * <p>A negative or non-numeric value makes every {@link Dbi#iterate} call throw an {@link
   * IllegalArgumentException} that names this property. Ending by address is used only with LMDB
   * 0.9.x and 1.x, whose read-only transactions keep keys at fixed addresses, so it is off with any
   * other native library version.
   */
  public static final String RANGE_THRESHOLD = "lmdbjava.range.threshold";

  /**
   * As {@link #RANGE_THRESHOLD}, for prefix ranges, whose entries are tested for the prefix. Not
   * set: 128, as that test costs less than a stop key comparison, so a prefix range needs more
   * entries left to repay finding its end. A range can set its own value with {@link
   * KeyRange.PrefixBuilder#addressThreshold(int)}.
   */
  public static final String PREFIX_THRESHOLD = "lmdbjava.prefix.threshold";

  /** Each property LmdbJava 0.x read that is no longer read, and what replaces it. */
  private static final Map<String, String> RETIRED =
      new TreeMap<>(
          Map.of(
              "lmdbjava.disable.checks", "set " + CHECKS + "=none instead",
              "lmdbjava.disable.unsafe", "LmdbJava no longer uses Unsafe",
              "lmdbjava.embedded.lib", "set " + LIBRARY_EMBEDDED + " instead",
              "lmdbjava.extract.dir", "set " + LIBRARY_EXTRACT_DIR + " instead",
              "lmdbjava.native.lib", "set " + LIBRARY_PATH + " instead",
              "lmdbjava.range.address.threshold", "set " + RANGE_THRESHOLD + " instead"));

  /** Why the properties were rejected, or null if they were valid. */
  private static final String PROBLEM = problem(System::getProperty);

  private SystemProperties() {}

  /** Whether {@link #CHECKS} asks for every check; true if it is unset or invalid. */
  static boolean allChecks() {
    return !"none".equals(System.getProperty(CHECKS));
  }

  /**
   * Throws if any property was rejected when LmdbJava was first used.
   *
   * @throws IllegalStateException naming the property and what to set instead
   */
  static void requireValid() {
    if (PROBLEM != null) {
      throw new IllegalStateException(PROBLEM);
    }
  }

  /** The first problem with the properties {@code lookup} returns, or null if there is none. */
  static String problem(final UnaryOperator<String> lookup) {
    for (final Map.Entry<String, String> e : RETIRED.entrySet()) {
      if (lookup.apply(e.getKey()) != null) {
        return e.getKey() + " is no longer read: " + e.getValue();
      }
    }
    final String checks = lookup.apply(CHECKS);
    if (checks != null && !"all".equals(checks) && !"none".equals(checks)) {
      return CHECKS + " must be all or none: " + checks;
    }
    return null;
  }
}
