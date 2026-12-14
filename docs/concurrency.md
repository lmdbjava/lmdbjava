# Introduction

LMDB is a fully transactional embedded key-value store that can be shared between threads and processes. This page covers the issues to be aware of when accessing LMDB from several threads or processes through lmdbjava2.


# System Requirements

For LMDB to operate correctly, the file system holding the database must provide proper locking support. This rules out file systems such as NFS.

Provided that requirement is met, different processes may safely open the same LMDB database. They may even be written in different programming languages, although you will need to pay attention to the interoperability of the data (see the [Keys](keys.md) and [Value Serialisation and Compression](value-serialisation-and-compression.md) pages).

A process must not open a given LMDB database again while it still has that database open. Nothing stops a process from opening as many different LMDB databases as it requires.


# The Environment's Arena

An `Env` keeps native memory for its lifetime in an `Arena`. By default it creates a shared arena of its own and closes it in `close()`. `Env.builder().arena(arena)` uses yours instead, for example to share one arena between several environments. Transactions and cursors may run on any thread, so that arena must be shared: `Arena.ofShared()`, `Arena.global()` or `Arena.ofAuto()`. `open` refuses a confined arena. Close your arena after closing the `Env`.

Keys and values you pass in are your own segments. If a segment is used by another thread, allocate it from an arena that thread may access (a shared, global or automatic arena), not a confined one.


# Basic Transactions

Every LMDB operation requires a transaction, represented by `Txn`. Transactions usually come from `Env.txnRead()` or `Env.txnWrite()`, the former read-only and the latter read-write. `Env.txn(Txn parent, TxnFlagSet flags)` covers more specialised cases such as nested transactions. Always close a transaction, for example with try-with-resources. A write transaction must be committed with `Txn.commit()`; closing it without a commit rolls it back.

```java
try (Txn txn = env.txnWrite()) {
  db.put(txn, key, val);
  txn.commit();
}

try (Txn txn = env.txnRead()) {
  Entry found = db.find(txn, key);
  if (found != null) {
    // read found.val(...) here, before the transaction ends
  }
}
```

`Env.read(Consumer<Txn>)`, `Env.readValue(Function<Txn, R>)`, `Env.write(Consumer<Txn>)` and `Env.writeValue(Function<Txn, R>)` run work in a transaction and close it afterwards; the write forms commit unless the work ended the transaction itself. A result returned from `readValue` or `writeValue` must not be a segment from the transaction.

Only one write transaction is allowed at a time, so `Env.txnWrite()` blocks until the current write transaction ends. Read transactions can be started meanwhile, but each sees only the data committed when it began.

Because LMDB uses [MVCC](https://en.wikipedia.org/wiki/Multiversion_concurrency_control), writing while an older read transaction is open stops LMDB reusing the pages that reader can still see, so the database file grows. Avoid long-lived read transactions: the extra space can only be recovered by rebuilding the database file, for example with `Env.copy(path, CopyFlags.MDB_CP_COMPACT)`.

Write many entries in one transaction rather than one transaction each, as the commit is the expensive part.


# Results Held by a Transaction

lmdbjava2 avoids creating objects on hot paths by reusing holders, which has consequences for code that keeps several results at once:

* `Dbi.find(txn, key)` returns the transaction's single `Entry` holder, which holds only the latest result. To hold two results at once, find each through its own cursor with `Dbi.find(txn, key, cursor)`.
* `Dbi.putIfAbsent` returns the same holder when the key exists.
* `Dbi.reserve` and `Cursor.reserve` return a `Reserved` that is reused by the next reserve.
* `CursorIterable` returns the same `KeyVal` for every entry, updated as it moves.

Keys and values read from LMDB are valid only until their transaction ends or the next write in it. Using one after that is not checked and may crash the JVM. Copy out any bytes that must outlive the transaction, for example with `Entry.copyVal(byte[], int)`.


# Advanced Transactions

By default LMDB ties read transactions to the thread that started them through thread-local storage, so you must not start a read `Txn` on one thread and use it on another. Opening the `Env` with `EnvFlags.MDB_NOTLS` ties LMDB's reader slots to `Txn` objects instead of threads. A thread may then hold several read transactions at once, and a read transaction may be used from different threads provided you synchronise its use.

```java
Env env = Env.builder()
    .mapSize(1, ByteUnit.GIBIBYTES)
    .flags(EnvFlags.MDB_NOTLS)
    .open(path);
```

Read-only transactions can be reused to save work. `Txn.reset()` releases a read transaction's snapshot and `Txn.renew()` takes a fresh one, which is cheaper than closing and starting a new transaction. Read-only cursors can likewise be moved to another active read transaction with `Cursor.renew(Txn)`.


## Virtual Threads

Virtual threads can be unmounted from one carrier (platform) thread and remounted on another, which matters for LMDB.

To use read transactions from virtual threads, open the `Env` with `EnvFlags.MDB_NOTLS`, so a read transaction is not tied to the carrier thread.

LMDB's write transactions are tied to a single OS thread, and `MDB_NOTLS` has no bearing on them. A write transaction must therefore not run on a virtual thread, which might move to a different carrier thread. Use one platform thread for writes instead, such as one from `Executors.newSingleThreadExecutor()`.


# Single Application

Although LMDB allows concurrent access, often a single Java process is the only user of an LMDB database. In that case one option is to move all concurrency control into Java. This provides a few benefits:

* Limiting how long a thread blocks waiting for a write transaction
* Additional visibility into blocking (eg `jstack`)
* Blocking write transactions until all read transactions have concluded
* Passing transactions between threads

To control transactions fully from Java, open the `Env` with `EnvFlags.MDB_NOLOCK`. LMDB then does no locking at all: you must ensure there is only one writer, and that no reader is using an old transaction while a writer is active.

In some cases a single, long-lived write transaction is feasible. This gives maximum performance while avoiding transactional complexity and MVCC-related file growth. An `open` method might start a write transaction, and a `close` method (or another convenient checkpoint) commit it and start a new one. This relies on `MDB_NOLOCK`, as above, to let the transaction be used from more than one thread, and those threads must take turns: a `Txn` holds one set of slots and one reused result for `find`, `putIfAbsent` and `reserve`, so two threads using it at once corrupt each other's calls. Synchronise every use of it. Different threads are then not isolated from each other and data may be lost before the deferred commit, but this is often acceptable when the source data can be reloaded.


# Conclusion

The simplest way to use LMDB is to open the `Env` with a shared arena and no special flags, and let LMDB manage thread-local transactions. Use each transaction on the thread that started it, keep read transactions short, and remember that a write transaction blocks later write transactions until it ends. If you have more advanced requirements, you can reuse read transactions, use `MDB_NOTLS`, or switch off LMDB locking if you are prepared to handle it yourself.
