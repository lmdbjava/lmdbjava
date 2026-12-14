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
package org.lmdbjava2.internal;

import static org.lmdbjava2.internal.Library.MDB_VAL;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A lock-free pool of the native slots that transactions and cursors pass to LMDB, allocated from
 * an environment's arena.
 *
 * <p>A shared arena frees memory only when it closes, so allocating slots for every transaction
 * would grow without bound. Instead a transaction or cursor takes a {@link Block} when it opens and
 * gives it back when it closes. The pool grows to the peak number of blocks in use at once, and is
 * freed with the arena.
 *
 * <p>The free list is a stack whose links are block indexes. Its head packs a version with the top
 * block's index, so a block taken and given back between another thread's read and its
 * compare-and-set (the ABA problem) fails that compare-and-set. Taking and giving back a block
 * allocates nothing once the pool is warm.
 *
 * <p>A block must be given back once, and not used after: as elsewhere in LmdbJava, this is not
 * checked.
 */
public final class SlotPool {

  /** Bytes in a block: a key <code>MDB_val</code>, two data ones and an out slot, rounded up. */
  public static final long BLOCK_BYTES = 64;

  private static final long VERSION_ONE = 1L << 32;
  private static final long INDEX_MASK = 0xFFFF_FFFFL;

  private final Arena arena;
  // The first block as the arena allocated it, with the arena's scope, for isShared
  private MemorySegment firstOwned;
  // High 32 bits: version; low 32 bits: top block's index + 1, or 0 when empty
  private final AtomicLong head = new AtomicLong();
  private volatile Block[] blocks = new Block[16];
  private int count; // guarded by this

  /**
   * Creates an empty pool.
   *
   * @param arena allocates the blocks, and frees them when it closes
   */
  public SlotPool(final Arena arena) {
    this.arena = arena;
  }

  /**
   * Takes a free block, allocating one if none is free.
   *
   * @return a block for the caller's sole use until it is given back
   */
  public Block take() {
    for (; ; ) {
      final long h = head.get();
      final int top = (int) h;
      if (top == 0) {
        return allocate();
      }
      final Block block = blocks[top - 1];
      final long next = (h & ~INDEX_MASK) + VERSION_ONE | block.next & INDEX_MASK;
      if (head.compareAndSet(h, next)) {
        return block;
      }
    }
  }

  /**
   * Gives a block back to the pool.
   *
   * @param block a block taken from this pool and not yet given back
   */
  public void give(final Block block) {
    for (; ; ) {
      final long h = head.get();
      block.next = (int) h;
      final long pushed = (h & ~INDEX_MASK) + VERSION_ONE | block.index + 1L;
      if (head.compareAndSet(h, pushed)) {
        return;
      }
    }
  }

  /**
   * Returns whether the arena's memory can be used from any thread, as the slots are used from
   * whichever thread a transaction or cursor runs on. Allocates the first block if there is none.
   *
   * @return false if the arena is confined to one thread
   */
  public synchronized boolean isShared() {
    if (firstOwned == null) {
      give(allocate());
    }
    return firstOwned.isAccessibleBy(new Thread(() -> {}));
  }

  /**
   * Returns how many blocks the pool has allocated, whether in use or free.
   *
   * @return the number of blocks allocated
   */
  public synchronized int allocated() {
    return count;
  }

  private synchronized Block allocate() {
    // The arena owns the memory and frees it when it closes, but the slots are used through a
    // global-scope view of it. A segment of a shared arena checks the arena's state on every access
    // and every downcall it is passed to, which all threads then contend on; the environment's
    // arena stays open until the environment closes, and nothing may use the slots after that,
    // so the view needs no check. Each block has a cache
    // line
    // of its own, so threads holding neighbouring blocks do not share one.
    final MemorySegment owned = arena.allocate(BLOCK_BYTES, BLOCK_BYTES);
    if (firstOwned == null) {
      firstOwned = owned;
    }
    final Block block = new Block(Library.segment(owned.address(), BLOCK_BYTES), count);
    final Block[] current = blocks;
    final Block[] next = count < current.length ? current : Arrays.copyOf(current, count * 2);
    next[count++] = block;
    // Published before the block can be given back, so a taker reading the index finds it
    blocks = next;
    return block;
  }

  /** Slots for one transaction or cursor. */
  public static final class Block {

    /** The key <code>MDB_val</code>. */
    public final MemorySegment key;

    /** The data <code>MDB_val</code>. */
    public final MemorySegment val;

    /**
     * Two adjacent data <code>MDB_val</code>s, starting at {@link #val}, as <code>MDB_MULTIPLE
     * </code> takes them.
     */
    public final MemorySegment vals;

    /** An 8-byte out slot. */
    public final MemorySegment out;

    /** Room for an <code>MDB_stat</code>, over {@link #vals} and {@link #out}. */
    public final MemorySegment stat;

    final int index;
    int next;

    Block(final MemorySegment segment, final int index) {
      final long valBytes = MDB_VAL.byteSize();
      this.key = segment.asSlice(0, valBytes);
      this.val = segment.asSlice(valBytes, valBytes);
      this.vals = segment.asSlice(valBytes, valBytes * 2);
      this.out = segment.asSlice(valBytes * 3, 8);
      this.stat = segment.asSlice(valBytes, Library.MDB_STAT.byteSize());
      this.index = index;
    }
  }
}
