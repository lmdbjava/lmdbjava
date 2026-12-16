[![Maven Build and Deployment](https://github.com/lmdbjava/lmdbjava/workflows/Maven%20Build%20and%20Deployment/badge.svg)](https://github.com/lmdbjava/lmdbjava/actions)
[![codecov](https://codecov.io/gh/lmdbjava/lmdbjava/branch/master/graph/badge.svg)](https://codecov.io/gh/lmdbjava/lmdbjava)
[![Javadocs](http://www.javadoc.io/badge/org.lmdbjava/lmdbjava.svg?color=blue)](http://www.javadoc.io/doc/org.lmdbjava/lmdbjava)
[![Maven Central](https://img.shields.io/maven-central/v/org.lmdbjava/lmdbjava.svg?maxAge=3600)](http://search.maven.org/#search%7Cga%7C1%7Cg%3A%22org.lmdbjava%22%20AND%20a%3A%22lmdbjava%22)

# LMDB for Java

[LMDB](http://symas.com/lmdb/) offers:

* Transactions (full ACID semantics)
* Ordered keys (enabling very fast cursor-based iteration)
* Memory-mapped files (enabling optimal OS-level memory management)
* Zero copy design (no serialization or memory copy overhead)
* No blocking between readers and writers
* Configuration-free (no need to "tune" it to your storage)
* Instant crash recovery (no logs, journals or other complexity)
* Minimal file handle consumption (just one data file; not 100,000's like some stores)
* Same-thread operation (LMDB is invoked within your application thread; no compactor thread is needed)
* Freedom from application-side data caching (memory-mapped files are more efficient)
* Multi-threading support (each thread can have its own MVCC-isolated transaction)
* Multi-process support (on the same host with a local file system)
* Atomic hot backups

**LmdbJava** adds Java-specific features to LMDB:

* [Extremely fast](https://github.com/lmdbjava/benchmarks) across a broad range of benchmarks, data sizes and access patterns
* Modern, idiomatic Java API (including iterators, key ranges, enums, exceptions etc)
* Nothing to install (the JAR embeds LMDB for every [platform](docs/deployment.md#platforms))
* Keys and values are standard Java `MemorySegment`s, with no runtime dependencies beyond the JDK and LMDB
* 100% stock-standard, officially-released, widely-tested LMDB C code (no extra C/JNI code)
* Low latency design (allocation-free hot paths; optional checks can be easily disabled in production etc)
* Mature code (commenced in 2016) and used for heavy production workloads (eg > 500 TB of HFT data)
* Actively maintained and with a "Zero Bug Policy" before every release (see [issues](https://github.com/lmdbjava/lmdbjava/issues))
* Available from [Maven Central](http://search.maven.org/#search%7Cga%7C1%7Cg%3A%22org.lmdbjava%22%20AND%20a%3A%22lmdbjava%22) and [Central Portal Snapshots](https://central.sonatype.com/repository/maven-snapshots/org/lmdbjava/lmdbjava/)

### Performance

![img](https://raw.githubusercontent.com/lmdbjava/benchmarks/master/results/20160710/4-intKey-seq-summary.png)

![img](https://raw.githubusercontent.com/lmdbjava/benchmarks/master/results/20160710/4-intKey-rnd-summary.png)

Full details are in the [latest benchmark report](https://github.com/lmdbjava/benchmarks/blob/master/results/20160710/README.md).

### Documentation

* [Documentation](docs/README.md)
* [Tutorial](https://github.com/lmdbjava/lmdbjava/tree/master/src/test/java/org/lmdbjava/TutorialTest.java)
* [JavaDocs](http://www.javadoc.io/doc/org.lmdbjava/lmdbjava)
* [Change Log](docs/changelog.md)

### Versions

Each LmdbJava release embeds the LMDB version shown below. Where the table shows support
for the other LMDB version, select it with a release of
[`org.lmdbjava:native`](https://central.sonatype.com/artifact/org.lmdbjava/native/versions)
for that version, or by setting the `lmdbjava.library.path` system property to an LMDB
library. LMDB 1.x uses a [new file format](http://www.lmdb.tech/doc/upgrading.html) and
cannot open LMDB 0.9 databases, so migrate them first with LMDB's own
[command line tools](https://github.com/lmdbjava/native#command-line-tools).

| LmdbJava | Embedded LMDB | Runs on LMDB 0.9 | Runs on LMDB 1.x | Minimum Java |
|----------|---------------|------------------|------------------|--------------|
| 1.0.0    | 1.0.4         | Yes              | Yes              | 25           |
| 0.10.0   | 0.9.38        | Yes              | Yes              | 8            |
| 0.9.4    | 0.9.38        | Yes              | No               | 8            |
| 0.9.3    | 0.9.33        | Yes              | No               | 8            |
| 0.9.2    | 0.9.33        | Yes              | No               | 8            |
| 0.9.1    | 0.9.31        | Yes              | No               | 8            |
| 0.9.0    | 0.9.29        | Yes              | No               | 8            |
| 0.8.3    | 0.9.29        | Yes              | No               | 8            |

### Support

We're happy to help you use LmdbJava. Simply
[open a GitHub issue](https://github.com/lmdbjava/lmdbjava/issues) if you have
any questions.

### Building

LmdbJava uses a standard Maven build. Its native libraries are provided by the
[`org.lmdbjava:native`](https://github.com/lmdbjava/native) dependency.

To use a different LMDB library, set the `lmdbjava.library.path` system property to the file path. Every system property LmdbJava reads is listed in [System Properties](docs/system-properties.md).

### Contributing

Contributions are welcome! Please see the [Contributing Guidelines](CONTRIBUTING.md).

### License

This project is licensed under the
[Apache License, Version 2.0](http://www.apache.org/licenses/LICENSE-2.0.html).

This project distribution JAR includes LMDB, which is licensed under
[The OpenLDAP Public License](http://www.openldap.org/software/release/license.html).
