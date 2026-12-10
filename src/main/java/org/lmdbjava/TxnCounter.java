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

import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Counts an {@link Env}'s live transactions so it is not closed beneath them.
 *
 * <p>Each thread only writes its own counter: a transaction closed on another thread decrements
 * that thread's counter, so the sum stays correct. Opening a transaction publishes its increment
 * with a volatile write before reading {@code closing}, and {@link #close()} sets {@code closing}
 * before summing, so either the transaction sees {@code closing} or the sum sees the transaction.
 * Closing a transaction needs no fence: the application must already make it happen before {@link
 * Env#close()}.
 */
final class TxnCounter {

  private final Queue<Cell> counters = new ConcurrentLinkedQueue<>();
  private final ThreadLocal<Cell> counter = ThreadLocal.withInitial(this::register);
  private volatile boolean closing;

  void acquire() {
    final AtomicLong own = counter.get();
    own.set(own.get() + 1);
    if (closing) {
      own.lazySet(own.get() - 1);
      throw new Env.AlreadyClosedException();
    }
  }

  void release() {
    final AtomicLong own = counter.get();
    own.lazySet(own.get() - 1);
  }

  void close() {
    closing = true;
    long open = 0;
    for (final AtomicLong c : counters) {
      open += c.get();
    }
    if (open != 0) {
      closing = false;
      throw new Env.EnvInUseException(open);
    }
  }

  private Cell register() {
    final Cell c = new Cell();
    counters.add(c);
    return c;
  }

  private static final class Cell extends AtomicLong {
    private static final long serialVersionUID = 1L;
    // Keeps each thread's counter on its own cache line, as GC copies the counters together
    long p1, p2, p3, p4, p5, p6, p7;
  }
}
