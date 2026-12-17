# LmdbJava Migrate (prototype)

Copies an LMDB 0.9 environment to a new LMDB 1.x environment in one JVM. LmdbJava 1.0.0 embeds LMDB 1.0, which cannot open LMDB 0.9 files.

This is a prototype for discussion, built separately from LmdbJava: `mvn verify` in this directory. It needs Java 25. The LmdbJava maintainers prefer `mdb_dump` and `mdb_load -a` for migration ([#341](https://github.com/lmdbjava/lmdbjava/issues/341)); this shows what doing it inside an application takes.

## Use

From an application, before it opens either environment:

```java
List<Migrate.Database> copied = Migrate.copy(Path.of("old-env"), Path.of("new-env"));
Migrate.verify(Path.of("old-env"), Path.of("new-env"));
```

From the command line, which copies and then verifies:

```
java -jar lmdbjava-migrate-0.1.0-SNAPSHOT.jar old-env new-env
```

Stop writing to the old environment first. The new one is written beside the destination and moved into place only once complete, so a failed copy leaves nothing behind and can be run again.

## How it works

The jar bundles LMDB 0.9 and 1.0 from `org.lmdbjava:native` under separate resource paths, and binds the functions a copy needs to each through its own `SymbolLookup`, so both are loaded at once. It reads every database in one read transaction through LMDB 0.9, and appends its entries in stored order through LMDB 1.0, committing every 100,000 entries.

Appending works as `mdb_load -a` does. While a database is written, it compares every key and duplicate as greater than the last, so entries go in exactly the order they were stored, and a database stored in a callback comparator's order is copied in that order without the comparator. A key's further duplicates go in with `MDB_CURRENT | MDB_APPENDDUP`, and after each commit the cursor is put back on the last entry, so a commit can fall between duplicates. The unnamed database is the exception when named databases exist: LMDB finds their names in it with its own order, so it keeps that order, which such an environment already has.

Compared with `mdb_dump` and `mdb_load -a`, it:

- keeps entries stored directly in the unnamed database beside named databases, which `mdb_dump -a` drops;
- needs no platform binaries, second process or text dump, so an application can migrate its own environments when it starts;
- checks the result: `Migrate.verify` reads both environments at once and compares every database, flag, key and value in stored order.

## Not done yet

- Tested on Linux x86_64 only. Both libraries load privately there (the dynamic linker binds each one's internal calls to itself); macOS and Windows should behave the same but are untested.
- The new map size is the old one's unless `Options.mapSize` gives another; a copy that fills it stops with an error saying so, rather than growing the map.
- Nothing stops another process writing to the old environment during the copy.
