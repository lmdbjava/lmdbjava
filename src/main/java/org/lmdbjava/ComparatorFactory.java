package org.lmdbjava;


import java.lang.foreign.MemorySegment;
import java.util.Comparator;

/// A factory for creating a [Comparator] from a [DbiFlagSet].
@FunctionalInterface
public interface ComparatorFactory {

  /// Creates a comparator for the supplied [DbiFlagSet]. This will only be called once
  /// during the initialisation of the [Dbi].
  ///
  /// @param dbiFlagSet The flags set on the DB that the returned [Comparator] will be used
  ///                   by. The flags in the set may impact how the returned [Comparator] should behave.
  /// @return A [Comparator] applicable to the passed DB flags.
  Comparator<MemorySegment> create(final DbiFlagSet dbiFlagSet);
}
