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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

public abstract class AbstractFlagSetTest<
    T extends Enum<T> & MaskedFlag & FlagSet<T>, F extends FlagSet<T>> {

  abstract List<T> getAllFlags();

  abstract F getEmptyFlagSet();

  abstract AbstractFlagSet.Builder<T, F> getBuilder();

  abstract F getFlagSet(final Collection<T> flags);

  abstract F getFlagSet(final T[] flags);

  abstract F getFlagSet(final T flag);

  abstract Class<T> getFlagType();

  abstract Function<EnumSet<T>, F> getConstructor();

  T getFirst() {
    return getAllFlags().get(0);
  }

  @Test
  void testEmpty() {
    final F emptyFlagSet = getEmptyFlagSet();
    assertThat(emptyFlagSet.mask()).isEqualTo(0);
    assertThat(emptyFlagSet.flags()).isEmpty();
    assertThat(emptyFlagSet.isEmpty()).isTrue();
    assertThat(emptyFlagSet.size()).isEqualTo(0);
    assertThat(emptyFlagSet.isSet(getFirst())).isFalse();
    assertThat(getBuilder().build().flags()).isEqualTo(emptyFlagSet.flags());
  }

  @Test
  void testSingleFlagSet() {
    final List<T> allFlags = getAllFlags();
    for (T flag : allFlags) {
      final F flagSet = getBuilder().addFlag(flag).build();
      assertThat(flagSet.mask()).isEqualTo(flag.mask());
      assertThat(flagSet.mask()).isEqualTo(MaskedFlag.combine(flag));
      assertThat(flagSet.flags()).containsExactly(flag);
      assertThat(flagSet.size()).isEqualTo(1);
      assertThat(FlagSet.equals(flagSet, new Object())).isFalse();
      assertThat(FlagSet.equals(flagSet, null)).isFalse();
      assertThat(FlagSet.equals(flag, flag)).isTrue();
      assertThat(FlagSet.equals(flagSet, flag)).isTrue();
      assertThat(FlagSet.equals(flagSet, getFlagSet(flag))).isTrue();
      assertThat(FlagSet.equals(flagSet, getFlagSet(flagSet.flags()))).isTrue();
      assertThat(flagSet.areAnySet(flag)).isTrue();
      assertThat(flagSet.areAnySet(null)).isFalse();
      assertThat(flagSet.areAnySet(getEmptyFlagSet())).isFalse();
      assertThat(flagSet.isSet(null)).isFalse();
      assertThat(flagSet.isSet(getFirst())).isEqualTo(getFirst() == flag);
      if (getFirst() == flag) {
        assertThat(flagSet.mask()).isEqualTo(MaskedFlag.combine(getFirst()));
      } else {
        assertThat(flagSet.mask()).isNotEqualTo(MaskedFlag.combine(getFirst()));
        assertThat(flagSet.maskWith(getFirst())).isEqualTo(MaskedFlag.combine(flag, getFirst()));
      }
      assertThat(flagSet.toString()).isNotNull();
      assertThat(flag.name()).isNotNull();
      assertThat(flag.isSet(flag)).isTrue();
      assertThat(flag.isSet(null)).isFalse();
      assertThat(flagSet.maskWith(null)).isEqualTo(flagSet.mask());
      assertThat(flag.isEmpty()).isFalse();
      assertThat(flag.size()).isEqualTo(1);

      assertThat(flag.flags()).containsExactlyElementsOf(getFlagSet(flag).flags());
      assertThat(flag.flags()).hasSize(1);
      assertThat(flag.mask()).isEqualTo(getFlagSet(flag).mask());
    }
  }

  @Test
  void testAllFlags() {
    final List<T> allFlags = getAllFlags();
    final List<T> flags = new ArrayList<>(allFlags.size());
    final Set<Integer> masks = new HashSet<>();
    final T firstFlag = getFirst();
    for (T flag : allFlags) {
      flags.add(flag);
      final F flagSet = getBuilder().setFlags(flags).build();
      final int flagSetMask = flagSet.mask();

      // Make sure all the mask values are unique
      assertThat(masks).doesNotContain(flagSetMask);
      masks.add(flagSetMask);
      assertThat(flagSetMask).isEqualTo(MaskedFlag.combine(flags));
      final T[] flagsArr = flags.stream().toArray(this::toArray);
      assertThat(flagSetMask).isEqualTo(MaskedFlag.combine(flagsArr));
      assertThat(flagSet.flags()).containsExactlyElementsOf(flags);
      assertThat(flagSet).isNotEmpty();
      assertThat(FlagSet.equals(flagSet, getBuilder().setFlags(flagsArr).build())).isTrue();
      assertThat(FlagSet.equals(flagSet, getFlagSet(flags))).isTrue();
      assertThat(FlagSet.equals(flagSet, getFlagSet(flagsArr))).isTrue();
      assertThat(flagSet.size()).isEqualTo(flags.size());
      assertThat(flagSet.isSet(getFirst())).isEqualTo(true);

      final int maskWith = flagSet.maskWith(firstFlag);
      final List<T> combinedList = new ArrayList<>(flags);
      combinedList.add(firstFlag);
      assertThat(maskWith).isEqualTo(MaskedFlag.combine(combinedList));
    }
  }

  @Test
  void testContainsAll() {
    final F allFlags = getFlagSet(getAllFlags());
    final F allBarOne = getFlagSet(allFlags.flags().stream().filter(f -> f != getFirst()).toList());
    final F empty = getEmptyFlagSet();

    assertThat(empty.size()).isZero();
    assertThat(allFlags.size()).isEqualTo(allBarOne.size() + 1);

    assertThat(allFlags.containsAll(allFlags)).isTrue();
    assertThat(allBarOne.containsAll(allBarOne)).isTrue();
    assertThat(empty.containsAll(empty)).isTrue();

    assertThat(allFlags.containsAll(empty)).isTrue();
    assertThat(allFlags.containsAll(allBarOne)).isTrue();

    assertThat(empty.containsAll(allFlags)).isFalse();
    // Some flag enums only have one item
    assertThat(empty.containsAll(allBarOne)).isEqualTo(allBarOne.isEmpty());
    assertThat(empty.containsAll(empty)).isTrue();

    assertThat(allBarOne.containsAll(allFlags)).isFalse();
    assertThat(allBarOne.containsAll(empty)).isTrue();
  }

  /// Test as an enum instance rather than a [FlagSet]
  @Test
  void testAsFlag() {
    final T flag = getFirst();
    assertThat(flag.size()).isEqualTo(1);
    assertThat(flag.flags()).hasSize(1);
    final T flag2 = flag.flags().iterator().next();
    assertThat(flag2 == flag).isTrue();
    assertThat(flag.mask()).isEqualTo(MaskedFlag.combine(flag));
    assertThat(flag.isEmpty()).isFalse();
    assertThat(flag.toString()).isNotNull();
    assertThat(flag.isSet(flag)).isTrue();
    assertThat(flag.isSet(flag2)).isTrue();
    assertThat(flag.isSet(null)).isFalse();
    final List<T> allFlags = getAllFlags();
    if (allFlags.size() > 1) {
      T secondFlag = allFlags.get(1);
      assertThat(flag.isSet(secondFlag)).isFalse();
    }
  }

  @Test
  void testAddCollection() {
    final F flagSet = getBuilder().addFlags(getAllFlags()).build();

    assertThat(flagSet.flags()).containsExactlyElementsOf(getAllFlags());
  }

  @Test
  void testClearBuilder() {
    final F flagSet = getBuilder().addFlag(getFirst()).clear().build();

    assertThat(flagSet.isEmpty()).isTrue();
  }

  @Test
  void builtSetUnchangedByBuilderReuse() {
    final List<T> allFlags = getAllFlags();
    assumeThat(allFlags).hasSizeGreaterThan(1);
    final AbstractFlagSet.Builder<T, F> builder = getBuilder().addFlags(allFlags);
    final F flagSet = builder.build();
    builder.clear();

    assertThat(flagSet.flags()).containsExactlyElementsOf(allFlags);
  }

  @Test
  void testConstructor() {
    final Function<EnumSet<T>, F> constructor = getConstructor();
    EnumSet<T> set = EnumSet.allOf(getFlagType());
    final F flagSet = constructor.apply(set);
    Assertions.assertThat(flagSet.flags()).containsExactlyInAnyOrderElementsOf(getAllFlags());
  }

  private T[] toArray(final int cnt) {
    //noinspection unchecked
    return (T[]) Array.newInstance(getFlagType(), cnt);
  }
}
