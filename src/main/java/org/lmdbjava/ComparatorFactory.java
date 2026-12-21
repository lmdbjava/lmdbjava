package org.lmdbjava;


import java.lang.foreign.MemorySegment;
import java.util.Comparator;

/**
 * A factory for creating a {@link Comparator} from a {@link DbiFlagSet}.
 */
@FunctionalInterface
public interface ComparatorFactory {

  /**
   * Creates a comparator for the supplied {@link DbiFlagSet}. This will only be called once
   * during the initialisation of the {@link Dbi}.
   *
   * @param dbiFlagSet The flags set on the DB that the returned {@link Comparator} will be used
   *                   by. The flags in the set may impact how the returned {@link Comparator} should behave.
   * @return A {@link Comparator} applicable to the passed DB flags.
   */
  Comparator<MemorySegment> create(final DbiFlagSet dbiFlagSet);
}
