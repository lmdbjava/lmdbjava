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

import java.util.concurrent.atomic.AtomicLong;

/**
 * Counts an {@link Env}'s live transactions so it is not closed beneath them.
 *
 * <p>Transactions are counted in a fixed number of stripes chosen by thread, so memory stays
 * bounded however many threads use the {@link Env}, including virtual threads. Each stripe is
 * padded to its own cache line, as threads on different stripes would otherwise contend. A
 * transaction releases the stripe it acquired, so it may be closed on any thread. Opening one
 * increments its stripe before reading {@code closing}, and {@link #close()} sets {@code closing}
 * before summing, so either the transaction sees {@code closing} or the sum sees the transaction.
 */
final class TxnCounter {

  private static final int MAX_STRIPES = 256;
  private static final int MIN_STRIPES = 64;

  private final Stripe[] stripes;
  private final int mask;
  private volatile boolean closing;
  private volatile boolean closed;

  TxnCounter() {
    final int count = stripeCount(Runtime.getRuntime().availableProcessors());
    stripes = new Stripe[count];
    for (int i = 0; i < count; i++) {
      stripes[i] = new Stripe();
    }
    mask = count - 1;
  }

  /** At least four stripes per processor, rounded up to a power of two and then bounded. */
  static int stripeCount(final int processors) {
    final int wanted = processors * 4;
    final int roundedUp = Integer.highestOneBit(wanted * 2 - 1);
    return Math.min(MAX_STRIPES, Math.max(MIN_STRIPES, roundedUp));
  }

  Stripe acquire() {
    final Stripe stripe = stripes[index()];
    stripe.incrementAndGet();
    while (closing) {
      // Back off while close() counts: it either closes, or finds a transaction open and lets
      // others start again, so only a closed Env refuses
      stripe.decrementAndGet();
      if (closed) {
        throw new Env.AlreadyClosedException();
      }
      Thread.onSpinWait();
      stripe.incrementAndGet();
    }
    return stripe;
  }

  static void release(final Stripe stripe) {
    stripe.decrementAndGet();
  }

  long open() {
    long open = 0;
    for (final Stripe stripe : stripes) {
      open += stripe.get();
    }
    return open;
  }

  void close() {
    closing = true;
    final long open = open();
    if (open != 0) {
      closing = false;
      throw new Env.EnvInUseException(open);
    }
    closed = true;
  }

  // Java 19 replaced getId() with threadId(), so remove this once Java 19 is the minimum
  @SuppressWarnings("deprecation")
  private int index() {
    long id = Thread.currentThread().getId();
    id = (id ^ (id >>> 30)) * 0xbf58476d1ce4e5b9L;
    id = (id ^ (id >>> 27)) * 0x94d049bb133111ebL;
    return (int) (id ^ (id >>> 31)) & mask;
  }

  static final class Stripe extends AtomicLong {
    private static final long serialVersionUID = 1L;
    // Keeps each stripe on its own cache line, as GC may copy the stripes together
    long p1, p2, p3, p4, p5, p6, p7;
  }
}
