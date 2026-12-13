# Use native CAD properties through a Velr driver

Each example constructs a bounded polycurve with two line segments and a
placement that translates it ten model units along X. It writes the two
values to a `Part` node and reads them in a separate query. The geometry
and placement remain separate properties.

## Versions and runtime

These examples target the Velr **0.2.69 release line** with a runtime built
from the same source checkout as this guide. The published 0.2.69 runtime
predates these CAD APIs and Cypher functions. An exact dependency pin also
needs the local runtime or local package described below. The Rust value
crate in this checkout is `velr-types` **0.1.1**. CAD JSON version `1`, CAD
binary version `1`, and native CAD capability revision `2` are separate
from the Velr version.

| Binding | Exact version or checkout used | Example file in `examples/driver_roundtrip/` |
| --- | --- | --- |
| Rust | `velr =0.2.69`, `velr-types =0.1.1`, both from this checkout | `rust.rs` |
| Python, embedded | `velr==0.2.69` driver source with the locally built runtime | `python.py` |
| JavaScript, Node.js | `@velr-ai/velr@0.2.69` built from this checkout | `cad_roundtrip.mjs` |
| Go | `github.com/velr-ai/velr-go-driver@v0.2.69` with a local module replacement | `cad_roundtrip.go` |
| C# | `Velr` version `0.2.69` built from the local project | `CadRoundtrip.cs` |
| Java | `ai.velr:velr-java-driver:0.2.69` release line, local Gradle source `0.1.0-SNAPSHOT`, local JNI runtime | `CadRoundtrip.java` |
| Kotlin | `ai.velr:velr-kotlin-driver:0.2.69` release line, local Gradle source `0.1.0-SNAPSHOT`, local JNI runtime | `cad_roundtrip.kt` |
| Swift | `Velr` from this checkout, CAD-enabled 0.2.69 runtime. The Swift source package has no separate version. | `cad_roundtrip.swift` |
| C | `velr.h` and the CAD-enabled `libvelrc` from this checkout of the 0.2.69 release line | `cad_roundtrip.c` |
| Python, client/server | `velr-client==0.0.0` and `velr-server` `0.1.0`, both from this checkout, using the native `velr-native/1` protocol | `python_server.py` |

From the root of the Velr source checkout, build the shared runtime.
The output is `target/debug/libvelrc.dylib` on macOS, `libvelrc.so` on
Linux, or `velrc.dll` on Windows. Set `CARGO_TARGET_DIR` if you want a
different output directory. Examples below use `$VELR_CHECKOUT` for the
absolute checkout path and `$VELR_LIB` for the absolute library path.

```sh
cargo build --locked -p velr-ffi --no-default-features --features compact-storage,arrow-ipc
```

The Java and Kotlin bindings use a separate JNI library. Build it from
the checkout and put it on the application classpath as a native resource.
The host bundle command builds that library at the driver's resource
path in the checkout.

```sh
cargo run --locked -p xtask -- bundle-jvm-host
```

## The portable query

Bind a CAD JSON envelope as a string parameter, using the driver’s
parameter API. `cadGeometry` and `affineTransform3` validate the envelope
and produce native values in Cypher. You can apply them to string-valued
expressions as well. A plain string parameter persists as a string when
assigned directly. A JSON map passed to either constructor is a type error.

```cypher
CREATE (:Part {
  geometry: cadGeometry($g),
  placement: affineTransform3($p)
})
```

Project the two properties as portable JSON text with `cadToJson`. It
accepts only native CAD geometry, a native affine transform, or null. Use
your language’s JSON parser to recover the envelope. Asserting its `kind`
and contents after a separate query checks that the database stored the
native value. You can also return the two properties directly when you
want the driver's structured JSON projection. All three functions propagate
null. The constructors reject malformed geometry, invalid matrices, and
unsupported envelope versions.

```cypher
MATCH (n:Part)
RETURN cadToJson(n.geometry) AS geometry,
       cadToJson(n.placement) AS placement
```

An IFC application can use the same flow with `cad_geometry` and
`cad_transform` as its property names. The database preserves the model’s
numeric values. `velr-ifc` writes lengths and translations in metres and
angles in radians. A geometry kernel can use the two decoded values to
reconstruct and place the geometry.

For other types, use the driver's documented parameters and the type's
Cypher constructor when needed. For example, `date($iso)`,
`point({x: $x, y: $y})`, and `vector($coords, 3, FLOAT32)` start from
portable scalar or array parameters. A returned string or array may need
application schema information to restore its original Velr type. The
crate's usage guide describes each type's JSON projection and readback.

## CI and release regression

The CAD driver workflow runs all ten examples from this checkout. It checks
the package versions above, builds the native artifacts from the same commit,
and verifies CAD capability revision 2 on the shared runtime. Its format
checks read frozen payloads, compare exact native bytes, and compare the
versioned JSON schema and values independently of JSON formatting. The C
example also checks the candidate runtime's raw curve and placement bytes
through the C result API.

The Velr `release-regression` recipe also runs the Rust and embedded Python
examples. Python opens the installed candidate wheel. Rust loads the same
native library through the staged Rust driver bundle and runs the binary and
JSON compatibility fixtures. Either stage fails if its CAD check fails.

## Run the examples

### Rust

In a Cargo application, copy `rust.rs` to `src/main.rs` and add these
version-checked local dependencies. Replace `/path/to/velr` with the
checkout path. Run `VELR_RUNTIME_PATH="$VELR_LIB" cargo run`.
The example uses Rust CAD types and reads `CadCell` values directly.

```toml
[dependencies]
velr = { path = "/path/to/velr/rust/velr-rust-driver", version = "=0.2.69", default-features = false }
velr-types = { path = "/path/to/velr/rust/velr-types", version = "=0.1.1" }
```

### Python

Use Python 3.12 or newer with `cffi>=1.15`. Stage a copy of
`python/velrpy/src/velr` from the checkout. Place the local runtime in
that copy's `velr/_vendor` directory. Put the parent directory of the
staged `velr` package on `PYTHONPATH` and run `python.py`.

For the separate client/server example, build and start a local server with
`cargo run --locked -p velr-server --bin velr-server -- --listen 127.0.0.1:7777`.
Run `python_server.py 7777` with `PYTHONPATH` set to
`$VELR_CHECKOUT/python/velr-client/src`. The script creates an example
node in the server's default database, so use a disposable local server.

### JavaScript

Build `javascript/velr` from this checkout and use the local Node package
in your app. To run in a staging copy of the package, put
`cad_roundtrip.mjs` beside `package.json`, install its package dependencies,
and run `npm run build`. Then run
`VELR_NATIVE_LIBRARY="$VELR_LIB" node cad_roundtrip.mjs`.
The script imports `@velr-ai/velr` through its regular package export.

### Go

Create a fresh Go module and put `cad_roundtrip.go` in it as `main.go`.
Apply the version and local replacement in that consumer module and run it.

```sh
go mod edit -require=github.com/velr-ai/velr-go-driver@v0.2.69
go mod edit -replace="github.com/velr-ai/velr-go-driver=$VELR_CHECKOUT/go/velr"
VELR_RUNTIME_PATH="$VELR_LIB" go run -mod=mod .
```

### C#

Create a .NET 10 console project, copy `CadRoundtrip.cs` into `Program.cs`,
and reference the driver with
`dotnet add reference "$VELR_CHECKOUT/csharp/Velr/Velr.csproj"`.
Run `VELR_NATIVE_LIBRARY="$VELR_LIB" dotnet run -p:Version=0.2.69`.

### Java and Kotlin

Build the local JVM driver and its JNI resource first. You can build the
Java and Kotlin APIs from source with `gradle -p jvm/velr jar` from the
checkout. Add the resulting jar to your application's classpath. Compile
and run `CadRoundtrip.java` with Java, or compile and run `cad_roundtrip.kt`
with Kotlin. Use the same JNI resource in either case. The published
coordinate for Kotlin includes the Java API as well as the Kotlin helpers.

### Swift

Use a local SwiftPM dependency pointing to `$VELR_CHECKOUT/swift/Velr`
and add the `Velr` product to a macOS executable target. Copy
`cad_roundtrip.swift` to that target's `Sources/App/main.swift` if it is
named `App`. Run `VELR_RUNTIME_PATH="$VELR_LIB" swift run App`.

### C

Compile `cad_roundtrip.c` with the native header and local library. For
example, on macOS or Linux, replace `/path/to/runtime` with the directory
containing the built library and run the resulting executable.

```sh
cc -std=c99 -I"$VELR_CHECKOUT/rust/velr-ffi/include" cad_roundtrip.c \
   -L/path/to/runtime -Wl,-rpath,/path/to/runtime -lvelrc -o cad_roundtrip
./cad_roundtrip
```
