# lmdbjava2 Documentation

These pages help new users understand LMDB and how to use it from Java through lmdbjava2. lmdbjava2 binds LMDB with Java's Foreign Function and Memory API and passes keys and values as `java.lang.foreign.MemorySegment`s. Most pages are discussion; code-level documentation is kept in the Javadoc and in `TutorialTest`, where tooling and CI can check it. Improvements are welcome as pull requests.

* [Is LMDB A Good Fit?](is-lmdb-a-good-fit.md)
* [Keys](keys.md)
* [Value Serialisation and Compression](value-serialisation-and-compression.md)
* [Concurrency](concurrency.md)
* [Storage Efficiency](storage-efficiency.md)
* [Deployment](deployment.md)
* [Useful Resources](useful-resources.md)
* [Migrating from LmdbJava](migrating-from-lmdbjava.md)
* [Performance](performance.md), compared with LmdbJava
