# Requirements

lmdbjava2 calls LMDB through Java's Foreign Function and Memory API, so it needs **Java 22 or later**. It supports 64-bit platforms only.

Add the library to your build:

```xml
<dependency>
  <groupId>org.lmdbjava</groupId>
  <artifactId>lmdbjava2</artifactId>
  <version>0.1.0-SNAPSHOT</version>
</dependency>
```

This brings in `org.lmdbjava:native`, which holds LMDB native libraries built for common platforms. No other native library is needed: unlike the old `org.lmdbjava` library, lmdbjava2 does not use JNR, jffi or `Unsafe`.


# Native Access

lmdbjava2 calls restricted methods of the Foreign Function and Memory API, so the JVM must be told to allow native access for it. Without it the JVM prints a warning on first use, and a future Java release is expected to refuse such calls by default.

On the class path, start the JVM with:

```
java --enable-native-access=ALL-UNNAMED ...
```

On the module path, name the module instead. The JAR's automatic module name is `org.lmdbjava2`:

```
java --enable-native-access=org.lmdbjava2 ...
```

For an executable JAR you can instead add `Enable-Native-Access: ALL-UNNAMED` to the JAR manifest. Remember to pass the flag to test runners too, for example through Maven Surefire's `argLine`.


# Optional Checks

lmdbjava2 checks arguments and state (such as null arguments, closed objects, transactions from another environment, or writes in a read-only transaction) before each call into LMDB. These checks are on by default. Setting the system property `lmdbjava.disable.checks` to `true` turns them off, which saves a little time per call; `Env.SHOULD_CHECK` reports which mode is in effect. Run your tests with checks on: with them off, misuse that would have raised an exception may instead crash the JVM.

Some checks are not optional, and some misuse is never checked, such as reading a key or value after its transaction has ended. See the Javadoc of each method.


# LMDB Native Library

**WARNING:**
The LMDB native library will fail to load if its location is mounted with the `noexec` option.
`noexec` is often set on `/tmp`, which is the default extraction location.
If `/tmp` is mounted with `noexec`, either remove that option (with the security implications that brings) or configure another extraction location (see below).

The following sub-sections are only needed if any of these is true:

* `/tmp` has been mounted with `noexec`.
* You are not using typical hardware, so need to provide your own native library.
* Security considerations dictate that you provide your own native library.
* You want to use a more recent version of LMDB, while understanding the risk of incompatibilities.

The system properties below have the same names as in the old `org.lmdbjava` library, so a deployment that sets them configures both.


## Default Behaviour

If you do nothing, lmdbjava2 picks the library in `org.lmdbjava:native` that matches the platform's architecture (`x86_64` or `aarch64`), operating system (Linux, macOS or Windows) and, on Linux, C library (glibc or musl). It extracts the library from the JAR into a temporary file prefixed with `lmdbjava2-native-library-` and loads it. The file is deleted when the JVM exits.

If the platform is not recognised, the first use of lmdbjava2 fails with an exception that names the properties below.


## Custom Extraction Location

To extract the library somewhere other than `java.io.tmpdir`, set the system property `lmdbjava.extract.dir` to a directory that already exists.
Ensure this directory is not mounted with `noexec`.
The property is ignored when one of the external library properties below is used.


## Choosing an Embedded Library

If automatic resolution picks the wrong library, or fails, but you still want one of the libraries bundled in `org.lmdbjava:native`, set the system property `lmdbjava.embedded.lib` to its class path location, including the `org/lmdbjava/native/` prefix, for example `org/lmdbjava/native/x86_64-linux-musl.so`.


## Provided Library

You can use a pre-installed LMDB native library instead, for example if the bundled libraries do not suit your platform.
Take care that the LMDB version is compatible with lmdbjava2, which binds the functions of LMDB 0.9.38.

To use a provided library, set the system property `lmdbjava.native.lib` to its path, such as `/usr/lib/liblmdb.so`.
If LMDB is installed in the standard system paths, for example by a package manager, use the value `lmdb`: a name with no path is looked up on the system library path, and a name with no dot is mapped to the platform's file name (`liblmdb.so`, `liblmdb.dylib` or `lmdb.dll`).

If both `lmdbjava.native.lib` and `lmdbjava.embedded.lib` are set, `lmdbjava.native.lib` takes precedence.


## Source

The code that selects, extracts and loads the library is in `TargetName.java` and `internal/Library.java` under `src/main/java/org/lmdbjava2`.
