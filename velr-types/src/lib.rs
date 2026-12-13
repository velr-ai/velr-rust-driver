//! Owned and borrowed property values shared by Velr's Rust APIs.
//!
//! Start with the [usage, storage, and serialization guide](guide). The crate
//! provides value types and codecs independently of a database connection.
//! See the [native binary format](binary_format) for exact storage layouts
//! and the [versioned driver examples](driver_examples) for database round trips.
//!
//! ## Value types and query boundaries
//!
//! [`PropertyValue`] represents scalars, lists, vectors, temporal values, spatial
//! values, CAD geometry, and bytes. [`PropertyValueRef`] borrows an existing value without
//! cloning its contents. The `velr` driver reexports these types for applications
//! such as vector embedding callbacks. Query parameters in that driver use its
//! separate `QueryValue` type. Ordinary query rows use `CellRef`, with structured
//! values represented as JSON bytes rather than automatically converted into these types.
//!
//! Typed lists retain null elements and iterate in their original order:
//!
//! ```
//! use velr_types::{ListValue, PropertyValueRef};
//!
//! let values = ListValue::Int64(vec![Some(2), None, Some(5)]);
//! let total: i64 = values.iter().filter_map(|value| match value {
//!     PropertyValueRef::Integer(number) => Some(number),
//!     _ => None,
//! }).sum();
//! assert_eq!(total, 7);
//! ```
//!
//! Use checked temporal constructors or parse ISO text with `str::parse`.
//! Spatial values provide GeoJSON, WKT, and EWKT conversions. Numeric vectors
//! pair a coordinate type with matching storage; validate values constructed
//! directly before passing them to APIs that encode them. Fallible constructors
//! and conversions return [`EncodeError`] or [`DecodeError`].
//!
//! ## Storage and JSON
//!
//! [`encode_property_value`] and [`decode_property_value`] convert between typed
//! properties and [`StorageValue`], the native scalar or tagged binary value.
//! [`property_value_to_json_text`] produces a JSON projection. In general the
//! original property type cannot be inferred from that projection alone.
//!
//! [`CadGeometryValue::to_json_string`] and [`AffineTransform3Value::to_json_string`]
//! write versioned CAD JSON. Parse it with the matching type's `from_json_str`
//! method. CAD coordinates and lengths use the owning model's length unit, and
//! angles are in radians. The types validate their structure. CAD kernel
//! operations handle geometric certification where a workflow requires it.

#[path = "doc.rs"]
pub mod guide;

#[doc = include_str!("../BINARY_FORMAT.md")]
/// See [CAD values in the usage guide](crate::guide#cad-values) for the geometry conventions.
pub mod binary_format {}

#[doc = include_str!("../DRIVER_EXAMPLES.md")]
#[doc = concat!("\n## Rust source\n\n```rust,ignore\n", include_str!("../examples/driver_roundtrip/rust.rs"), "```\n")]
#[doc = concat!("\n## Python, embedded source\n\n```python\n", include_str!("../examples/driver_roundtrip/python.py"), "```\n")]
#[doc = concat!("\n## JavaScript source\n\n```javascript\n", include_str!("../examples/driver_roundtrip/cad_roundtrip.mjs"), "```\n")]
#[doc = concat!("\n## Go source\n\n```go\n", include_str!("../examples/driver_roundtrip/cad_roundtrip.go"), "```\n")]
#[doc = concat!("\n## C# source\n\n```csharp\n", include_str!("../examples/driver_roundtrip/CadRoundtrip.cs"), "```\n")]
#[doc = concat!("\n## Java source\n\n```java\n", include_str!("../examples/driver_roundtrip/CadRoundtrip.java"), "```\n")]
#[doc = concat!("\n## Kotlin source\n\n```kotlin\n", include_str!("../examples/driver_roundtrip/cad_roundtrip.kt"), "```\n")]
#[doc = concat!("\n## Swift source\n\n```swift\n", include_str!("../examples/driver_roundtrip/cad_roundtrip.swift"), "```\n")]
#[doc = concat!("\n## C source\n\n```c\n", include_str!("../examples/driver_roundtrip/cad_roundtrip.c"), "```\n")]
#[doc = concat!("\n## Python, client/server source\n\n```python\n", include_str!("../examples/driver_roundtrip/python_server.py"), "```\n")]
pub mod driver_examples {}

pub mod cad;
pub mod codec;
pub mod cypher_order;
pub mod error;
pub mod list;
pub mod property;
pub mod render;
pub mod spatial;
pub mod storage;
pub mod tag;
pub mod temporal;
pub mod temporal_arithmetic;
pub mod vector;

pub use cad::{
    AffineTransform3Value, AlignmentSegment, AlignmentSegmentKind, BoundedCurve, Brep, BrepCoedge,
    BrepEdge, BrepFace, BrepLoop, BrepLoopKind, BrepRoot, BrepShell, BrepVertex, CadGeometryValue,
    CurveProfile2, CurveSegment2, CurveSegment3, EdgeCurve, Frame3, GradientCurve, IndexedMesh,
    MeshFaces, PolygonFace, Profile2, ProfileExtrusion, SectionedSweep, StandaloneSurface, Surface,
    SweepSection, UvTrim,
};
pub use codec::{decode_property_value, encode_property_value};
pub use cypher_order::{storage_value_to_cypher_order_key, OrderKeyError};
pub use error::{DecodeError, EncodeError};
pub use list::{ListIter, ListValue};
pub use property::{PropertyValue, PropertyValueRef};
pub use render::{
    blob_sql_literal, bool_blob_bytes, property_value_to_display_text, property_value_to_json_text,
    storage_value_sql_literal, storage_value_to_display_text, storage_value_to_json_text,
    RenderError, BOOL_FALSE_SQLITE_BLOB_LITERAL, BOOL_TRUE_SQLITE_BLOB_LITERAL,
};
pub use spatial::{
    GeographyValue, GeometryShape, GeometryValue, LineStringValue, LinearRingValue, PointValue,
    PolygonValue, Position,
};
pub use storage::{StorageValue, StorageValueRef};
pub use temporal::{
    current_temporal_value, temporal_component, CurrentTemporalKind, DateValue, DurationMapParts,
    DurationValue, LocalDateTimeValue, LocalTimeValue, UtcOffsetValue, ZonedDateTimeValue,
    ZonedTimeValue,
};
pub use temporal_arithmetic::{
    temporal_add_property_values, temporal_div_property_values, temporal_mul_property_values,
    temporal_sub_property_values,
};
pub use vector::{VectorElem, VectorIter, VectorStorage, VectorType, VectorValue};
