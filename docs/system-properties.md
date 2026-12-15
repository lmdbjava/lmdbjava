# System Properties

LmdbJava reads these Java system properties, each once when it is first used. The constants and full descriptions are in [`SystemProperties`](../src/main/java/org/lmdbjava/SystemProperties.java).

| Property | Default | Purpose |
|---|---|---|
| `lmdbjava.checks` | `all` | `all` applies every optional check; `none` skips those on critical paths, for production once a system has been tested with `all` |
| `lmdbjava.library.path` | | Path of an LMDB library to use instead of the embedded one, or `lmdb` for one in the standard system paths |
| `lmdbjava.library.embedded` | | Classpath location of the embedded LMDB library to use if automatic resolution fails |
| `lmdbjava.library.extract.dir` | `java.io.tmpdir` | Existing directory to extract the embedded LMDB library into |
| `lmdbjava.range.threshold` | `32` | Entries of a range with a stop key compared with it in a read-only transaction before the rest is ended by key address; `0` turns this off |
| `lmdbjava.prefix.threshold` | `128` | The same for prefix ranges |

## Renamed in 1.0.0

Setting a name LmdbJava 0.x read makes `Env.create()` throw, so a setting is never silently ignored.

| 0.10.0 | 1.0.0 |
|---|---|
| `lmdbjava.disable.checks=true` | `lmdbjava.checks=none` |
| `lmdbjava.disable.unsafe` | removed, as LmdbJava no longer uses `Unsafe` |
| `lmdbjava.native.lib` | `lmdbjava.library.path` |
| `lmdbjava.embedded.lib` | `lmdbjava.library.embedded` |
| `lmdbjava.extract.dir` | `lmdbjava.library.extract.dir` |
| `lmdbjava.range.address.threshold` | `lmdbjava.range.threshold`, and `lmdbjava.prefix.threshold` for prefix ranges |
