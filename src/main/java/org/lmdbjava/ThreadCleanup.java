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

import java.lang.ref.PhantomReference;
import java.lang.ref.Reference;
import java.lang.ref.ReferenceQueue;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Releases the buffers a thread-local value holds once its thread has ended.
 *
 * <p>A buffer proxy may hand out buffers that must be released, such as Netty's pooled buffers,
 * which are not reclaimed by garbage collection. A thread-local value that keeps such buffers
 * between uses registers here. When its thread ends and the value becomes unreachable, the next
 * registration, made by the next thread to create such a value, runs its release action on that
 * thread. No background thread is used, so releases wait until another thread first uses a proxy.
 */
final class ThreadCleanup {

  private static final Set<Cleanup> PENDING = Collections.newSetFromMap(new ConcurrentHashMap<>());
  private static final ReferenceQueue<Object> UNREACHABLE = new ReferenceQueue<>();

  private ThreadCleanup() {}

  /**
   * Run {@code release} once {@code owner} becomes unreachable, and first release the buffers of
   * owners that already have.
   *
   * @param owner the thread-local value, which {@code release} must not refer to
   * @param release releases the buffers the owner holds; may run on any thread
   */
  static void register(final Object owner, final Runnable release) {
    releaseUnreachable();
    PENDING.add(new Cleanup(owner, release));
  }

  /** Run the release action of every owner found unreachable since the last call. */
  static void releaseUnreachable() {
    Reference<?> ref;
    while ((ref = UNREACHABLE.poll()) != null) {
      final Cleanup cleanup = (Cleanup) ref;
      PENDING.remove(cleanup);
      try {
        cleanup.release.run();
      } catch (final RuntimeException e) {
        // One failed release must not stop the others or the caller's operation
      }
    }
  }

  /** The number of owners not yet released, for tests. */
  static int pending() {
    return PENDING.size();
  }

  private static final class Cleanup extends PhantomReference<Object> {

    private final Runnable release;

    Cleanup(final Object owner, final Runnable release) {
      super(owner, UNREACHABLE);
      this.release = release;
    }
  }
}
