# Velr value types guide

`velr-types` defines the Rust values shared by Velr drivers, the property
codec that stores those values, and serializers for reading and exchanging
them. It can encode and decode values without opening a database.

## Choose a value type

| Use | Rust types |
| --- | --- |
| A property you own and a view that borrows it | `PropertyValue` and `PropertyValueRef` |
| Scalars and uninterpreted binary data | `PropertyValue::Null`, `Bool`, `Integer` (`i64`), `Float` (`f64`), `String`, `Bytes` |
| Ordered values with nullable elements | `ListValue` with typed string, Boolean, integer and float variants, or a `Generic` list |
| Numeric coordinates with a declared width, such as an embedding | `VectorValue`, `VectorType`, `VectorStorage` |
| Calendar dates, times and durations | `DateValue`, `LocalTimeValue`, `ZonedTimeValue`, `LocalDateTimeValue`, `ZonedDateTimeValue`, `UtcOffsetValue`, `DurationValue` |
| Spatial coordinates with a spatial reference identifier (SRID) | `PointValue`, `GeometryValue`, `GeographyValue` and `GeometryShape` |
| Model-space CAD geometry and placement | `CadGeometryValue` and `AffineTransform3Value` |
| An encoded property at the storage boundary | `StorageValue` and `StorageValueRef` |

`PropertyValue::as_ref` borrows strings, collections and structured values
without cloning them. The borrowed view cannot outlive its owner.
`ListValue::iter` yields borrowed elements in order, including nulls.

Use ISO text or checked constructors for temporal values. A local time or
datetime has no offset. A zoned time has a UTC offset. A zoned datetime has a
UTC offset and can also retain a named zone. Durations distinguish calendar
components such as months from elapsed time, so use the checked arithmetic
APIs for calendar operations. The default `tzdb-system` feature enables the
system/platform time-zone lookup. The `tzdb-bundled` feature also bundles
the time-zone database on all platforms.

Spatial values support GeoJSON, WKT and EWKT for points, lines, polygons,
multi-geometries and geometry collections. GeoJSON output omits the SRID and
the GeoJSON reader supplies 4326. Use EWKT to include a spatial value's SRID
in text, or the native property codec to preserve the value and its type.
Choose CAD for model-space curves, surfaces, solids or transforms with a
coordinate convention supplied by your model.

A vector has signed integer or floating-point coordinates with one declared
width. Choose matching `VectorType` and `VectorStorage` variants.
`VectorValue::validate` checks that match. Encoding also checks the length
limit of 65,535 coordinates and rejects non-finite floats. Use a typed list if
you need individual null elements.

```rust
use velr_types::{ListValue, PropertyValue, PropertyValueRef, VectorStorage, VectorType, VectorValue};

let values = PropertyValue::List(ListValue::Int64(vec![Some(4), None, Some(9)]));
if let PropertyValueRef::List(values) = values.as_ref() {
    assert_eq!(values.iter().nth(1), Some(PropertyValueRef::Null));
}

let embedding = VectorValue {
    coord_type: VectorType::Float32,
    values: VectorStorage::F32(vec![0.5, 0.25, 0.125]),
};
assert!(embedding.validate().is_ok());
```

## Native property storage and JSON output

For a typed property round trip, use `encode_property_value` and
`decode_property_value`. The output is a storage cell with one of five
classes. These are null, integer, real, text and blob. Integers, finite floats
and text use their corresponding storage classes. The other non-null types have tagged
blobs so their original type survives storage.

| Blob type | Tag and payload |
| --- | --- |
| Boolean and bytes | `0x00` and `0x01` are complete Boolean values. `0x02` prefixes raw bytes. |
| Temporal | `0x10`–`0x15` identify the temporal type and prefix its UTF-8 text. |
| Spatial | `0x20`–`0x22` identify point, geometry and geography and prefix an EWKB payload with SRID. |
| CAD geometry and transform | `0x23` and `0x24` prefix a versioned binary body. |
| Lists | `0x30` and `0x31` prefix JSON for generic and string lists. `0x36`–`0x38` identify binary Boolean, integer and float lists. |
| Vectors | `0x40` prefixes the coordinate type, length and packed coordinates. |

A generic persisted list supports nulls, booleans, integers, finite floats,
strings, and nested lists. Nested typed lists in that JSON-backed form
decode as generic lists. Store temporal, spatial, CAD, vector, and byte
values in their own properties to retain their native types. A list can
render as JSON in memory even when its contents are outside the persisted
list format.

`property_value_to_json_text` renders a typed value for JSON consumers.
`storage_value_to_json_text` reads from an encoded cell. Scalars render as
ordinary JSON values, temporals as strings, spatial values as GeoJSON, lists
and vectors as arrays, and bytes as a hexadecimal string prefixed with
`0x`. Use matching storage and finite coordinates before rendering a vector
constructed directly. CAD geometry and transforms use the versioned object
below. Velr writes signed 64-bit integers as JSON numbers. Use a consumer
that preserves 64-bit integer precision when reading large integers.
Temporal strings, vector arrays, list arrays and spatial shapes can lose information
about their original property type when viewed as JSON. Use the storage codec
when preserving the types matters. Use the display-text helpers for
human-readable output.

```rust
# fn main() -> Result<(), Box<dyn std::error::Error>> {
use velr_types::{decode_property_value, encode_property_value, property_value_to_json_text,
    storage_value_to_json_text, DateValue, PropertyValue};

let date = PropertyValue::Date("2024-02-29".parse::<DateValue>()?);
let encoded = encode_property_value(&date)?;
assert_eq!(decode_property_value(encoded.as_ref())?, date);
assert_eq!(property_value_to_json_text(&date)?, r#""2024-02-29""#);
assert_eq!(storage_value_to_json_text(encoded.as_ref())?, r#""2024-02-29""#);
# Ok(())
# }
```

## Property constraints

Declare constraints through a Velr driver on a node label or relationship
type. Type rules cover every stored `PropertyValue` kind. Existence rules
require a property, uniqueness rules compare complete values or tuples, and
key rules combine both checks. A null property counts as absent.

| Stored family | Type names |
| --- | --- |
| Scalars | `BOOLEAN`, `STRING`, `INTEGER`, `FLOAT`, `BYTES` |
| Temporal | `DATE`, `LOCAL TIME`, `ZONED TIME`, `LOCAL DATETIME`, `ZONED DATETIME`, `DURATION` |
| Spatial | `POINT`, `GEOMETRY`, `GEOGRAPHY` |
| CAD | `CAD_GEOMETRY`, `AFFINE_TRANSFORM3` |
| Lists | `LIST`, or `LIST<type NOT NULL>` for `BOOLEAN`, `STRING`, `INTEGER`, or `FLOAT` elements |
| Vectors | `VECTOR`, or `VECTOR<type>(dimension)` for `INTEGER8`, `INTEGER16`, `INTEGER32`, `INTEGER64`, `FLOAT32`, or `FLOAT64` coordinates |

Use these names in standalone constraints and graph type declarations.
Rule validation uses the stored type. Write CAD geometry and transforms as
native values to match these types. Use the same approach for other values
that share a JSON or text representation, such as strings and dates.

```cypher
CREATE CONSTRAINT component_geometry FOR (c:Component)
REQUIRE c.geometry IS :: CAD_GEOMETRY;

CREATE CONSTRAINT placement_transform FOR ()-[r:PLACED_AT]->()
REQUIRE r.transform IS :: AFFINE_TRANSFORM3;
```

With `IS ::`, add a separate `IS NOT NULL` constraint when the property is
required. Use `geometry :: CAD_GEOMETRY NOT NULL` in a graph type property
declaration to specify both checks together. Use `|` between alternative types
such as `INTEGER | STRING`.

Use `LIST` to accept any persistable list, including mixed or nullable
elements stored through native writes, and `VECTOR` to accept any persistable
vector. For a qualified vector rule, choose a dimension from `1` to `4096`.
For example, `VECTOR<FLOAT32>(3)` requires exactly three 32-bit floating-point
coordinates. The property codec defines which members native lists can
persist. Cypher graph writes require compatible member types in a list.

Spatial uniqueness and key checks include the SRID. Use the native codec or
EWKT when preserving that identity across an application boundary.
[Constraint syntax and lifecycle](https://docs.rs/velr/latest/velr/query_language/index.html#constraints)

## CAD values

CAD coordinates, lengths, radii, translations and tolerances use the owning
model's length unit. Use radians for angles. The crate stores numbers in
double precision and leaves unit conversion, global placement and
georeferencing to the owning application. The same geometry can be placed
multiple times with different transforms. All topology and mesh indices are
zero-based and local to the value.

| Value | What it represents | JSON `kind` and fields inside `value` |
| --- | --- | --- |
| `IndexedMesh` | Indexed triangle or polygon faces | `indexed_mesh` with `positions` and `faces` |
| `Brep` | Shared boundary topology, curve and surface definitions, and face trims | `brep` with `vertices`, `edges`, `coedges`, `loops`, `faces`, `shells` and `root` |
| `ProfileExtrusion` | A planar polygon profile and a linear displacement | `profile_extrusion` with `frame`, `profile` and `vector` |
| `BoundedCurve` | A finite model-space curve or civil alignment | `bounded_curve` with a nested curve `kind` and its fields |
| `StandaloneSurface` | A rectangular patch of a supporting parametric surface | `surface` with `surface`, `u_domain`, `v_domain` and `same_sense` |
| `SectionedSweep` | Ordered planar profiles placed along a finite directrix | `sectioned_sweep` with `directrix` and `sections` |
| `AffineTransform3Value` | A model-space affine placement | `affine_transform3` with `matrix` |

The first six families are variants of `CadGeometryValue`. Wrap the geometry
or transform directly in `PropertyValue` using `.into()` when passing it to
the property codec.

### Meshes, profiles and frames

The mesh's `faces` object has its own `kind`, either `triangles` or
`polygons`, and a `faces` array. Triangle entries are groups of three
position indices. Polygon entries have an `outer` ring and a `holes`
array. Use `"holes": []` for polygons without holes. Mesh rings close
implicitly, so keep the closing copy of the first index out of the array.

`Frame3` stores `origin`, `x_axis` and `y_axis`. Use orthogonal unit
axes. The Z axis is X cross Y. A `ProfileExtrusion` uses that frame to map
its local XY profile into model space. The profile stores `outer` and
`holes` with implicitly closed rings of XY points. Use an empty `holes`
array for an extrusion without openings. The `vector` is in
model coordinates and includes the extrusion length. It needs a component
perpendicular to the profile plane.

### Curves and surfaces

A `BoundedCurve` has one of these nested kinds.

- `polycurve` has ordered `segments`. A `line` has `start` and `end`
  XYZ points. A `circular_arc` segment also has a `mid` point on the arc.
  Consecutive segments share exact endpoints.
- `circular_arc` and `elliptical_arc` use a `frame`, `start_angle` and
  signed `sweep_angle`. Supply `radius` for a circle or `semi_axis_x`
  and `semi_axis_y` for an ellipse. The sweep can cover up to one full turn.
- `nurbs` has `degree`, `control_points`, `weights`, distinct
  `knots` and their `multiplicities`, and a finite `domain`. The
  expanded knot count must equal control-point count plus degree plus one.
  Supply one positive weight per control point. Use all ones for a
  non-rational spline.
- `gradient` has ordered `horizontal_segments` and `vertical_segments`.
  Each segment has `start_station`, positive `length`, `start_point`,
  unit `direction` and a nested `kind` object. Horizontal coordinates
  are model XY and support `line`, `circular` and `clothoid`. Vertical
  coordinates are horizontal station and elevation and support
  `grade_line`, `vertical_circular` and `parabolic`. Both components
  use horizontal station. The geometry consumer checks geometric continuity
  at its chosen tolerance.

| Alignment component | Segment `kind` | Other fields inside the nested `kind` object |
| --- | --- | --- |
| Horizontal | `line` | None |
| Horizontal | `circular` | `radius`, `turn_sign` |
| Horizontal | `clothoid` | `start_curvature`, `end_curvature` |
| Vertical | `grade_line` | `grade` |
| Vertical | `vertical_circular` | `radius`, `turn_sign` |
| Vertical | `parabolic` | `start_grade`, `grade_rate` |

For example, the segment's `kind` field may be
`{"kind":"circular","radius":50.0,"turn_sign":1.0}`. A turn sign is
`1` or `-1`. Grade is rise per horizontal unit and grade rate is change
in grade per horizontal unit.

A `StandaloneSurface` uses one of these nested `Surface` kinds.

| Surface `kind` | Other fields |
| --- | --- |
| `plane` | `frame` |
| `cylinder`, `sphere` | `frame`, `radius` |
| `cone` | `frame`, `reference_radius`, `slope` |
| `torus` | `frame`, `major_radius`, `minor_radius` |
| `nurbs` | `u_degree`, `v_degree`, `u_count`, `v_count`, `control_points`, `weights`, `u_knots`, `u_multiplicities`, `v_knots`, `v_multiplicities` |

The two domain arrays bound the parameters of the supporting surface.
`same_sense` records whether the natural surface orientation is used.
Domain entries are surface parameters and follow the parameterization of
the surface. NURBS control points and weights use flattened U-major order
(`u * v_count + v`), with separate degrees, knots and multiplicities for
the U and V axes. NURBS curve and standalone surface bounds must lie within
their active knot spans.

### Boundary representations

A BRep separates supporting geometry from ownership and orientation.

| Record | JSON fields and their meaning |
| --- | --- |
| Vertex | `point` in model coordinates and a positional `tolerance` |
| Edge | `start` and `end` vertex indices, a supporting `curve`, and its bounded parameter `domain` |
| Coedge | An `edge` index, a `reversed` orientation flag, and a directed UV `trim` for this face |
| Loop | An `outer` or `inner` `kind` and the ordered `coedges` that form the loop |
| Face | Its `surface`, `u_domain`, `v_domain`, `same_sense`, and indices into `loops` |
| Shell | Indices into `faces` |
| Root | A `sheet` names its `shells`. A `solid` names its `outer_shell` and any `void_shells`. |

Edge curves of kind `line` or `degenerate` use the edge vertices. A
`circle` carries a `frame` and `radius`. A `nurbs` carries `degree`,
`control_points`, `weights`, `knots`, and `multiplicities`. A UV trim
of kind `line` has `start` and `end` UV points. A `circular_arc` trim
has `center`, `radius`, `start_angle`, and `end_angle` in the parameter
plane.

Structural checks include in-range references, closure by directed vertex
indices, exactly one exterior loop per face, and single ownership of coedges,
loops, faces and shells. Supporting edges can be shared. A solid root records
the intended topology. Surface incidence, UV trim consistency, manifold
closure, self-intersections and shell certification require a geometry
kernel.

### Sectioned sweeps and transforms

A sweep needs a `directrix` and at least two `sections` with increasing
`station`. A station measures distance from the start by arc length for
ordinary curves. Gradient curves use their authored horizontal station.
`offset_lateral` and `offset_vertical` are along the local lateral and
normal axes. `profile_x` and `profile_y` are orthogonal unit axes
expressed in the local forward/lateral/normal basis. Forward is the unit
tangent, lateral is normalized model Z cross forward, and normal is forward
cross lateral.

Each section's `profile` holds an `outer` ring and optional `holes`
made from ordered 2D line and circular-arc segments. A segment ring closes
explicitly by sharing the first start and last end. Use an empty `holes`
array for a section without internal rings. The codec checks the curve
representation, increasing stations, local
axes and profile closure. The consumer resolves stations on the directrix,
checks whether sections can be lofted and validates the resulting solid. A
structurally valid sweep can still fail those geometric checks.

This sweep places two triangular profiles along a straight path. Its local
lateral and normal directions are the profile axes.

```rust
# fn main() -> Result<(), Box<dyn std::error::Error>> {
use velr_types::{BoundedCurve, CadGeometryValue, CurveProfile2, CurveSegment2,
    CurveSegment3, SectionedSweep, SweepSection};

let section = |station| {
    let a = [0.0, 0.0];
    let b = [1.0, 0.0];
    let c = [0.0, 1.0];
    SweepSection {
        station,
        offset_lateral: 0.0,
        offset_vertical: 0.0,
        profile_x: [0.0, 1.0, 0.0],
        profile_y: [0.0, 0.0, 1.0],
        profile: CurveProfile2 {
            outer: vec![
                CurveSegment2::Line { start: a, end: b },
                CurveSegment2::Line { start: b, end: c },
                CurveSegment2::Line { start: c, end: a },
            ],
            holes: vec![],
        },
    }
};
let sweep = CadGeometryValue::SectionedSweep(SectionedSweep {
    directrix: BoundedCurve::Polycurve {
        segments: vec![CurveSegment3::Line {
            start: [0.0, 0.0, 0.0],
            end: [5.0, 0.0, 0.0],
        }],
    },
    sections: vec![section(0.0), section(5.0)],
});
assert_eq!(CadGeometryValue::from_json_str(&sweep.to_json_string()?)?, sweep);
# Ok(())
# }
```

The affine matrix has three row-major rows of four numbers. For a point
`[x, y, z]`, output coordinate `i` is
`m[i][0]*x + m[i][1]*y + m[i][2]*z + m[i][3]`. The implicit fourth row is
`[0, 0, 0, 1]`. The constructor checks for finite values and an invertible
linear part. Nonuniform scales and reflections are allowed.

## Stable CAD JSON, version 1

Use `CadGeometryValue::{to_json_string, from_json_str}` or the corresponding
methods on `AffineTransform3Value`. Both types use one object with the
required fields `version`, `kind` and `value`. Version 1 uses integer
`1`. Top-level and nested discriminators use exact lower snake-case strings.
Nested variant objects use their own `kind` where the corresponding record
has variants. JSON numbers are finite. Keep shape array order and preserve
floating-point precision during transport. A typed reader accepts JSON
whitespace and reordered object keys.

```json
{
  "version": 1,
  "kind": "indexed_mesh",
  "value": {
    "positions": [[0.0, 0.0, 0.0], [1.0, 0.0, 0.0], [0.0, 1.0, 0.0]],
    "faces": { "kind": "triangles", "faces": [[0, 1, 2]] }
  }
}
```

The following affine value translates a point ten model units along X.

```json
{
  "version": 1,
  "kind": "affine_transform3",
  "value": {
    "matrix": [[1.0, 0.0, 0.0, 10.0], [0.0, 1.0, 0.0, 0.0], [0.0, 0.0, 1.0, 0.0]]
  }
}
```

The stable schema is the envelope and its documented payload. Treat JSON
object key order, whitespace and equivalent number spellings as formatting.
The readers reject unsupported versions, unknown kinds, missing required
fields, and invalid values. Use only documented fields. Extra fields on the
envelope and data-bearing CAD records are rejected. The current reader can
ignore extras on a fieldless nested kind, such as a BRep edge of kind
`line`. Lower-level Serde serialization of payload structs produces the
inner object. Use the top-level methods to carry a stable
version and validation across the interchange boundary. To read a CAD
object from a JSON result, select the geometry or transform parser according
to its envelope. For other JSON result values, use your application schema
to recover the intended property type.

```rust
# fn main() -> Result<(), Box<dyn std::error::Error>> {
use velr_types::{decode_property_value, encode_property_value, property_value_to_json_text,
    storage_value_to_json_text, AffineTransform3Value, CadGeometryValue, IndexedMesh,
    MeshFaces, PropertyValue};

let mesh = CadGeometryValue::IndexedMesh(IndexedMesh::new(
    vec![[0.0, 0.0, 0.0], [1.0, 0.0, 0.0], [0.0, 1.0, 0.0]],
    MeshFaces::Triangles(vec![[0, 1, 2]]),
)?);
let property = PropertyValue::from(mesh.clone());
let stored = encode_property_value(&property)?;
assert_eq!(decode_property_value(stored.as_ref())?, property);
let json = storage_value_to_json_text(stored.as_ref())?;
assert_eq!(json, property_value_to_json_text(&property)?);
assert_eq!(CadGeometryValue::from_json_str(&json)?, mesh);

let transform = AffineTransform3Value::new([
    [1.0, 0.0, 0.0, 10.0],
    [0.0, 1.0, 0.0, 0.0],
    [0.0, 0.0, 1.0, 0.0],
])?;
assert_eq!(AffineTransform3Value::from_json_str(&transform.to_json_string()?)?, transform);
# Ok(())
# }
```

## CAD binary compatibility and database access

For an already typed native cell, the CAD `encode_blob` and `decode_blob`
methods use the same bytes as the property codec. Version 1 geometry starts
with `0x23 0x01` and a geometry discriminator. The discriminators are 0
for mesh, 1 for BRep, 2 for profile extrusion, 3 for bounded curve, 4 for
surface and 5 for sectioned sweep. Transforms start with `0x24 0x01` and
carry twelve `f64` entries in row-major order. Numeric fields are little
endian. Variable-length sequences have a `u32` count. Fixed-size arrays
have no count prefix. Use the codec to read or create these property blobs.
The runtime CAD capability revision is separate from the format version.
Bounded curves, standalone surfaces, and sectioned sweeps require runtime
CAD capability revision 2 and still use version 1 for both binary and JSON.

The binary reference gives exact byte layouts and worked hex examples for
all property families. In the source checkout, see `BINARY_FORMAT.md`.
The rustdoc crate root links to the same reference.

Use the separate Rust driver to bind native CAD parameters through
`QueryParams::with_cad_geometry` and `with_affine_transform3`, or use the
portable Cypher constructors in any driver. `cadGeometry($geometry_json)`
and `affineTransform3($placement_json)` consume JSON strings and produce
native values. `cadToJson(n.geometry)` reads a stored CAD value as JSON text.
Pass the parameter name without `$` when binding it. See
`DRIVER_EXAMPLES.md` in the source checkout or Driver examples in the
rustdoc crate root for the exact versions, runtime setup, and complete
program in each language.

In Rust, check `supports_cad_parameters()` before using typed CAD
parameters. Check `supports_cad_values()` before reading typed CAD columns
or binding native CAD through Arrow. Check `supports_extended_cad_values()`
when using revision 2 geometry with either API. These checks report the
runtime the driver loaded.

In ordinary result rows, native CAD columns appear as `CellRef::Json` with
the stable envelope. Read or copy the UTF-8 bytes within the row callback.
`RowIter::next_with_cad` exposes top-level CAD columns as
`CadCell::Geometry` or `CadCell::AffineTransform3`. Nested results such as
maps still use JSON. For instance, an IFC importer can persist
`cad_geometry` and `cad_transform` as separate properties. Those names
are conventions of the importer. `velr-ifc` writes supported native CAD
lengths and translations in metres and angles in radians. The IFC graph
supplies semantics, source units, placements, and exchange data.

Checked constructors and encoders report `EncodeError`. Readers report
`DecodeError` for malformed or unsupported inputs. Use the geometry
consumer's own validation and meshing APIs to determine whether stored
geometry is suitable for rendering or modeling.
