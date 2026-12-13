The following may be useful to gain a better understanding of lmdbjava2 and LMDB.

# lmdbjava2

The package Javadoc of `org.lmdbjava2` explains how to read and write without allocating, and `TutorialTest` under `src/test/java/org/lmdbjava2` walks through the API step by step.

Questions and problems can be raised on the [issue tracker](https://github.com/lmdbjava/lmdbjava/issues).

The following issues were raised against the old `org.lmdbjava` library. Their code no longer applies, but the discussion of how LMDB behaves under bulk loads and heavy writes still does:

[Performance Issue of Bulk Load](https://github.com/lmdbjava/lmdbjava/issues/243)

[Write Performance](https://github.com/lmdbjava/lmdbjava/issues/107)


# Java Foreign Function and Memory API

[JEP 454: Foreign Function & Memory API](https://openjdk.org/jeps/454)

[`java.lang.foreign` package documentation](https://docs.oracle.com/en/java/javase/22/docs/api/java.base/java/lang/foreign/package-summary.html)


# LMDB Resources

The following links provide useful background information about LMDB itself.

[LMDB architecture and design presentation](https://www.infoq.com/presentations/lmdb-lighting-memory-mapped-database/)

[Another similar LMDB presentation](https://youtu.be/tEa5sAh-kVk?t=168)

[LMDB home page](http://www.lmdb.tech/doc/index.html)

[LMDB command line tools](http://www.lmdb.tech/doc/tools.html)

[LMDB C API](http://www.lmdb.tech/doc/group__mdb.html)
