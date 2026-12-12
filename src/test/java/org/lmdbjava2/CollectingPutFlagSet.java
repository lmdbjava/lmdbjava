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

import java.util.Set;

/**
 * A put flag set that runs an action, such as a garbage collection, each time its mask is read. The
 * puts read the mask after writing the key and value into the <code>MDB_val</code>s and before
 * calling LMDB, so the action runs in the window where the key and value must stay reachable.
 */
final class CollectingPutFlagSet implements PutFlagSet {

  private final PutFlagSet flags;
  private final Runnable action;
  private int masksRead;

  CollectingPutFlagSet(final PutFlagSet flags, final Runnable action) {
    this.flags = flags;
    this.action = action;
  }

  /**
   * How many times the mask was read, so a test can check the action ran.
   *
   * @return the count
   */
  int masksRead() {
    return masksRead;
  }

  @Override
  public int getMask() {
    masksRead++;
    action.run();
    return flags.getMask();
  }

  @Override
  public Set<PutFlags> getFlags() {
    return flags.getFlags();
  }

  @Override
  public boolean isSet(final PutFlags flag) {
    return flags.isSet(flag);
  }

  @Override
  public int size() {
    return flags.size();
  }

  @Override
  public boolean isEmpty() {
    return flags.isEmpty();
  }
}
