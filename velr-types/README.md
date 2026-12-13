# velr-types

`velr-types` defines the Rust values used for Velr graph properties. It gives
applications a way to construct and validate those values, encode them for
native storage, and exchange them as JSON. The crate works without a database
connection. Use the separate `velr` driver to run queries and store properties
on graph nodes and relationships.

```sh
cargo add velr-types
```

When working from a Velr source checkout, use a Cargo path dependency pointing
to that checkout’s `rust/velr-types` directory.

## Choose a value type

| What you have | Rust API |
| --- | --- |
| A null, Boolean, signed 64-bit integer, 64-bit float, string, or byte sequence | `PropertyValue` |
| An existing property you want to inspect without cloning it | `PropertyValueRef` via `PropertyValue::as_ref` |
| An ordered collection of values that can include nulls | `ListValue` |
| A numeric vector with a declared coordinate type, such as an embedding | `VectorValue`, `VectorType`, and `VectorStorage` |
| A date, time, datetime, or duration | The matching temporal type, such as `DateValue` or `DurationValue` |
| A spatial point or shape with a spatial reference identifier (SRID) | `PointValue`, `GeometryValue`, or `GeographyValue` |
| Model-space CAD geometry or a 3D affine placement | `CadGeometryValue` or `AffineTransform3Value` |

## Use a property in Rust

This example stores a list with a null element, renders it as JSON, and reads
the JSON back using its known type. It also uses the `serde_json` crate, which
you can add with `cargo add serde_json`.

```rust
use velr_types::{
    decode_property_value, encode_property_value, property_value_to_json_text, ListValue,
    PropertyValue,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let property = PropertyValue::List(ListValue::Int64(vec![Some(12), None, Some(28)]));

    let stored = encode_property_value(&property)?;
    assert_eq!(decode_property_value(stored.as_ref())?, property);

    let json = property_value_to_json_text(&property)?;
    assert_eq!(json, "[12,null,28]");

    let items = serde_json::from_str::<Vec<Option<i64>>>(&json)?;
    assert_eq!(PropertyValue::List(ListValue::Int64(items)), property);
    Ok(())
}
```

## Write and read JSON

Use `property_value_to_json_text` for an owned property or
`storage_value_to_json_text` for an encoded storage cell. The way back depends
on the value family.

| Value family | JSON output | How to read it back |
| --- | --- | --- |
| Scalars | A JSON null, Boolean, number, or string | Deserialize to the expected Rust type and construct the matching `PropertyValue` variant. |
| Bytes | A hex string such as `"0x00ABFF"` | Read the string and hex-decode it into `PropertyValue::Bytes`. |
| Temporal | A string such as `"2026-04-06"` | Read the JSON string, then use `str::parse` with the expected temporal type. |
| Lists and vectors | A JSON array | Deserialize the elements and use your schema to choose the list variant or the vector’s coordinate type. |
| Spatial | A GeoJSON geometry object | Use `from_geojson_str` on the expected spatial type. GeoJSON omits the original SRID, and the reader assigns 4326. Use EWKT to include an SRID in text. |
| CAD geometry and transforms | A versioned object with `version`, `kind`, and `value` | Use `from_json_str` on `CadGeometryValue` or `AffineTransform3Value`. Use `to_json_string` on either type to write the same format directly. |

A date and a string can produce identical JSON. A list and a vector can both
produce `[1,2]`. Your application schema supplies the missing type information
when you read those values. Choose a JSON reader that preserves 64-bit integer
precision if you exchange large integers.

## Preserve the Velr type in storage

`encode_property_value` produces a `StorageValue`, which is a native null,
integer, real, text, or tagged blob. `decode_property_value` recovers the typed
property. Use this pair when you need to preserve distinctions such as
an integer list versus a vector, or a spatial value’s SRID. The guide also
covers the supported contents of generic lists and the representation of
temporal, spatial, CAD, and vector values. [Native storage and JSON details](GUIDE.md#native-property-storage-and-json-output)
The binary reference specifies exact tag bytes, field widths and byte offsets,
with worked byte examples. [Native binary reference](BINARY_FORMAT.md)

## Store and retrieve a value with Velr

Use a Velr driver to bind query parameters, write properties, and read
them back. The driver guide walks through creating a bounded curve and an
affine placement, storing both as native properties, and reading them with a
separate query. It gives the exact dependency versions or source packages
for Rust, Python, JavaScript, Go, C#, Java, Kotlin, Swift, and C, along with
the CAD-enabled runtime each example uses. [Versioned driver examples](DRIVER_EXAMPLES.md)

## Use constraints on stored values

Velr supports property type constraints across all stored `velr-types`
property kinds on nodes and relationships. For example, run this statement
through the Velr driver to check native CAD geometry.

```cypher
CREATE CONSTRAINT component_geometry IF NOT EXISTS
FOR (c:Component) REQUIRE c.geometry IS :: CAD_GEOMETRY;
```

Use existence, uniqueness, or key rules for required values and identity.
[Property constraints and type names](GUIDE.md#property-constraints)

## Complex geometry

`CadGeometryValue` represents indexed meshes, boundary representations
(B-reps), profile extrusions, bounded curves, surface patches, and sectioned
sweeps. `AffineTransform3Value` stores a separate placement matrix.
The detailed guide explains topology, curve and surface parameters, units,
validation, and the version 1 JSON payloads. [CAD types and conventions](GUIDE.md#cad-values) · [Stable CAD JSON format](GUIDE.md#stable-cad-json-version-1)

[Full usage guide](GUIDE.md) · [Rust API reference on docs.rs](https://docs.rs/velr-types)
