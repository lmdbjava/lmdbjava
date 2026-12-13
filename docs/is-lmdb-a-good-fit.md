# Introduction

There are numerous persistence options available to applications, ranging from simply writing out a serialised data structure right through to using globally distributed cloud databases. With so many alternatives, it can be challenging to narrow them down into a reasonable subset for hands-on evaluation.

This page aims to help you understand what LMDB is, situations where it's a good fit, and situations where it's not such a good fit. It also suggests some other persistence options you might wish to consider.

# What is LMDB?

[LMDB](https://symas.com/lmdb/) is an ordered, embedded, durable, key-value store which uses B+ Trees. It is written in C, compiles on every major modern operating system and has third party wrappers for dozens of programming languages. It is open source, very mature, widely used, and has served as inspiration for many similar projects. Commercial support is also available from LMDB's creator.

An LMDB environment is usually represented on disk by a single data file and, when in use, a lock file. A single LMDB environment can store many separate databases, which you can think of as similar to individual tables or maps. Transactions can operate across multiple databases within the same environment, with different transactions being isolated from one another.

An application can concurrently open as many LMDB environments as it requires, and an LMDB environment can be shared between different threads of the same application. Other applications (processes) on the same host can concurrently open and work with the same LMDB file.

LMDB has minimal awareness of the data types being stored. There is no schema or equivalent, as LMDB works with arbitrary arrays of user-defined bytes. In lmdbjava2 these bytes are passed and returned as `MemorySegment`s. This means developers have considerable flexibility and control in how they encode data, although LMDB does provide some optional optimisations such as custom comparators and native ordered long keys.

# When is LMDB a good fit?

LMDB is a good fit if your persistence layer requires operational simplicity, maximum performance, or both.

While many types of applications use LMDB, it really shines in situations such as:

* Operationally critical services such as LDAP, DNS and caching servers
* Data heavy applications such as financial market backtesting
* Low latency systems such as real time user analytics
* Higher level databases such as distributed noSQL databases

LMDB provides such systems **highly efficient** and **operationally simple** key-value storage. Let's look at how it does this.

As mentioned earlier, each LMDB environment consists of a single file, plus a lock file at runtime. These files accurately reflect the isolated, atomically committed transactions made by the application, even in unexpected situations such as a crash. There are no runtime configuration settings that can be tuned, no maintenance procedures, and no recovery procedures after a crash. This makes it exceptionally easy to operate LMDB in 24x365 production settings, as there's nothing to do except provide it a file system.

Because LMDB is an embedded database, it provides applications with direct access to the underlying data. In lmdbjava2 a value read in a transaction is a segment over LMDB's memory map, or is read field by field through an `Entry`, with no copy. Most other databases need to serialise data to and from an inter-process communication mechanism. Furthermore, because LMDB is implemented as a B+ Tree memory mapped file, it offers very fast access to both keys and bidirectional sorted cursors. As LMDB only uses a single pair of files at runtime, it's also efficient from a file handle perspective. It also completes all of its operations in the same control flow as the application thread which calls it, meaning there are no other threads with associated resource consumption and latency costs.

# When is LMDB not such a good fit?

LMDB is a key-value store. It does not aim to be a high level database and it therefore lacks capabilities fundamental to such databases:

* Database schemas
* Ad hoc queries
* Client access

High level databases usually offer something like SQL to evolve a schema, write new queries, and conveniently access the data from other clients. This is essential for data that must survive for decades and across multiple generations of client technologies. 

Beyond the technical differences, high level databases are well understood and widely accepted as systems of record. Plus they are usually well-equipped in dozens of other areas like security, monitoring, tooling, industry familiarity, vendor support, managed cloud versions etc.

Having said that, most higher level databases use an ordered key-value storage engine at their core. You too can build higher level features on top of LMDB, and there are distributed databases that do just that. However, it is unlikely to be worth the cost unless you have truly exceptional requirements or require a very minimal subset of higher level features.

There are also some specific technical situations where LMDB is not an ideal fit:

* Lack of a lock-aware file system (ie NFS is unsuitable)
* Concurrent write transactions (subsequent write transactions block)
* Minimal write latency (as LMDB maintains its B+ Tree during writes)
* Inbuilt compression required (you can compress values yourself though)

Our [other pages](README.md) offer detailed advice on how to use LMDB in a manner that addresses most of these areas (eg serialisation models, concurrency strategies, value compression, storage space optimisation more generally etc).

# Other embeddable databases?

There are many open source databases which can be embedded in Java applications. Below we've listed some of the more mature, maintained, widely-used options and placed them into categories to assist with comparison.

If you need a feature-rich SQL server but prefer the simplifications of an embedded store, [H2 Database](https://h2database.com), [HSQLDB](http://hsqldb.org/) and [Apache Derby](https://db.apache.org/derby/) are good options. They don't offer the high performance or effort-free operational characteristics of LMDB (especially if you're storing large quantities of data), but they will allow you to use familiar SQL and easily migrate to a network-accessible deployment or other SQL database if required.

For a pure Java embedded key-value store (ie you cannot call a native library, even one bundled in a JAR as lmdbjava2 does through the `org.lmdbjava:native` dependency), [MapDB](http://www.mapdb.org/), [Xodus](https://github.com/JetBrains/xodus), and [Chronicle Map](https://github.com/OpenHFT/Chronicle-Map) are several options. They offer different feature sets and trade-offs (eg replication support, indexes, support or otherwise for ordered key iteration etc).

Should you need an embedded key-value database that generally completes writes more quickly than LMDB, the [LSM](https://en.wikipedia.org/wiki/Log-structured_merge-tree) family of stores are an option. These include projects like [LevelDB](https://github.com/google/leveldb) and [RocksDB](https://rocksdb.org/), both of which offer inbuilt compression. The downside of the LSM pattern is that it requires many files to store the data and in turn more operational complexity, tuning, file handles and compaction threads at runtime. They're also slower for most read and cursor iteration use cases, plus result in more disk I/O due to log compaction.

To store large quantities of columnar data while remaining operationally simple (eg a single data file), projects such as [Apache ORC](https://orc.apache.org/), [Apache Parquet](https://parquet.apache.org/) and [HDF](https://www.hdfgroup.org/) are worth considering. These formats are widely supported across different programming environments, are mostly self-describing and usually offer inbuilt compression. They generally lack features like transactions, multi-process concurrency, low cost writes or the flexibility to efficiently maintain many large heterogeneous datasets in the same file.

Data that adheres to a triple format (subject - predicate - object) is often better stored in a [triplestore](https://en.wikipedia.org/wiki/Triplestore). Such stores are optimised for modelling metadata facts and offer standardised mechanisms for schema definition, data interchange, querying, client access flexibility and mature tooling. Java options include [Eclipse RDF4J](https://rdf4j.org/) and [Apache Jena](https://jena.apache.org/).

# Conclusion

We hope you have a better sense of where LMDB fits into the persistence landscape. It is extremely well suited to situations which require a highly efficient and operationally simple key-value store. Nevertheless, LMDB is a key-value store - not a high level database - and as such we've tried to objectively highlight specific situations where you might be better served by other approaches. 

Please see our [other pages](README.md) for more information about how to use lmdbjava2. You're also welcome to ask a question on the [issue tracker](https://github.com/lmdbjava/lmdbjava/issues) if you have any queries.
