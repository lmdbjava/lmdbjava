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
package org.lmdbjava.migrate;

import java.nio.file.Path;
import java.util.List;

/**
 * Copies an LMDB 0.9 environment to LMDB 1.x from the command line, then verifies the copy.
 *
 * <pre>java -jar lmdbjava-migrate.jar OLD NEW</pre>
 *
 * <p>An environment with a database stored in a callback comparator's order cannot be copied here,
 * as the comparator is Java code: call {@link Migrate#copy(Path, Path, Migrate.Options)} from the
 * application instead.
 */
public final class Main {

  private Main() {}

  /**
   * Copies and verifies.
   *
   * @param args the old environment and where to create the new one
   */
  public static void main(final String[] args) {
    if (args.length != 2) {
      System.err.println("Usage: java -jar lmdbjava-migrate.jar OLD-ENVIRONMENT NEW-ENVIRONMENT");
      System.exit(2);
    }
    final Path from = Path.of(args[0]);
    final Path to = Path.of(args[1]);
    System.out.println(
        "Copying " + from + " (" + Migrate.Libraries.OLD.name + ") to " + to + " ("
            + Migrate.Libraries.NEW.name + ")");
    final long start = System.nanoTime();
    final List<Migrate.Database> copied;
    try {
      copied = Migrate.copy(from, to);
    } catch (final IllegalStateException | IllegalArgumentException e) {
      System.err.println(e.getMessage());
      System.exit(1);
      return;
    }
    for (final Migrate.Database d : copied) {
      System.out.printf(
          "  %-24s %,14d entries%n", d.name() == null ? "(unnamed)" : d.name(), d.entries());
    }
    System.out.printf("Copied in %.1f s. Verifying...%n", (System.nanoTime() - start) / 1e9);
    Migrate.verify(from, to);
    System.out.println("Verified: every database and entry matches, in stored order.");
  }
}
