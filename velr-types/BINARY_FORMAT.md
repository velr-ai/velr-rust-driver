# Velr property binary format

This reference specifies the native property cell produced by
`encode_property_value` and consumed by `decode_property_value`. It covers
the storage formats implemented by `velr-types` 0.1.1, including CAD binary
version 1. The default Velr backend stores the cell using the corresponding
SQLite storage class. SQLite defines its own page and record layout. Driver
parameters and results also have their own framing. Use the driver when
reading or writing a graph.

## Storage classes and tags

| Property | Storage class and value |
| --- | --- |
| Null | Null cell, with no tag or payload |
| Integer | Native signed 64-bit integer |
| Float | Native IEEE 754 binary64 real, finite on write |
| String | Native UTF-8 text, with no Velr tag or terminator |
| Boolean, bytes, temporal, spatial, CAD, list, vector | Blob whose first byte is the type tag |

The size of the enclosing cell bounds the blob. There is no common length
prefix, padding, checksum or version field. The CAD tags define their own
version byte. In the descriptions below, offsets are zero-based, multi-byte
numbers are packed little-endian, signed integers use two's complement, and
`f32` and `f64` use IEEE 754 binary32 and binary64. Tables list fields in
wire order.

| Tag | Property | Bytes after the tag |
| --- | --- | --- |
| `00` | Boolean false | Empty |
| `01` | Boolean true | Empty |
| `02` | Bytes | Raw payload, including the empty sequence |
| `10` | Date | UTF-8 date |
| `11` | Local time | UTF-8 time |
| `12` | Zoned time | UTF-8 time and offset |
| `13` | Local datetime | UTF-8 date and time |
| `14` | Zoned datetime | UTF-8 date, time, offset and optional zone ID |
| `15` | Duration | UTF-8 duration |
| `20` | Point | EWKB Point |
| `21` | Geometry | EWKB geometry |
| `22` | Geography | EWKB geometry |
| `23` | CAD geometry | Version, geometry discriminator and record |
| `24` | CAD affine transform | Version and matrix |
| `30` | Generic list | Compact UTF-8 JSON array |
| `31` | String list | Compact UTF-8 JSON array of strings and nulls |
| `36` | Boolean list | List header, optional validity bitmap and value bitmap |
| `37` | Integer list | List header, optional validity bitmap and packed `i64` slots |
| `38` | Float list | List header, optional validity bitmap and packed `f64` slots |
| `40` | Vector | Coordinate type, count and packed coordinates |

Tags in this table are hexadecimal. Tag `03` is used for utility JSON.
Tags `32`–`35` carry map, node, relationship and path query values,
respectively. Runtime extension tags `80`–`85` are internal query
representations. The property codec rejects these and other unrecognized
tags. For example, the bytes value containing `23 01` is stored as
`02 23 01`. The leading tag remains part of the stored cell.

## Temporal text payloads

Text occupies the whole payload and has no length prefix or NUL terminator.
Canonical writes use the following forms.

| Tag | Text on write | Examples |
| --- | --- | --- |
| `10` | Calendar date with zero-padded month and day. Years 0 through 9999 use four digits. Negative years use `-` and six digits for the magnitude. | `2024-02-29`, `-000001-01-01` |
| `11` | `HH:MM`, with `:SS` added when seconds or nanoseconds are nonzero. Add a decimal fraction for nonzero nanoseconds, using nine digits with trailing zeroes dropped. | `12:34`, `12:34:00.000000001` |
| `12` | Local time followed immediately by its offset. UTC uses `Z`. Other offsets use signed `HH:MM`, adding `:SS` for nonzero offset seconds. | `12:34Z`, `12:34-05:30` |
| `13` | Date, uppercase `T`, local time. | `2024-02-29T12:34` |
| `14` | Local datetime followed immediately by an offset and, if present, a zone ID in square brackets. | `2024-02-29T12:34Z[Europe/Lisbon]` |
| `15` | `P`, then nonzero year, month and day fields, then `T` and nonzero hour, minute and second fields if any. | `P1Y2M3DT4H5M6.007S`, `PT0S` |

Durations retain separate totals for calendar months, calendar days and time
nanoseconds. The writer splits months into years and remaining months with
signed truncation toward zero. It writes the day total as-is, with no week
field. It splits the signed time total into hours, remaining minutes and
remaining seconds, with a fractional part formatted as for local time.
Hours can exceed 23. Negative fields carry their own minus sign, including
`-0` for negative subseconds, for example `P-1DT-0.5S`. Zero duration is
`PT0S`. Decoding requires UTF-8 and uses the named temporal type's text
parser, which accepts additional input forms.

## List encodings

The generic and string-list tags prefix one JSON array with no extra
framing. A generic array supports null, booleans, signed 64-bit integers,
finite floats, strings and recursively nested arrays. Nested arrays decode
as generic lists. When reading a JSON number, the codec tries `i64`
before `f64`. A string list accepts only strings and nulls. The writer
uses compact JSON without a BOM or terminator. The reader accepts JSON
whitespace.

The three binary lists use the following layout. Let `n` be the element
count and `b = ceil(n / 8)`. Let `v = 0` if the null count is zero or
`v = b` otherwise.

| Offset | Width | Field |
| --- | --- | --- |
| 0 | 1 | Tag `36`, `37` or `38` |
| 1 | 4 | `u32` element count `n` |
| 5 | 4 | `u32` count of null elements |
| 9 | `v` | Validity bitmap if present |
| `9 + v` | `b` for Boolean lists, `8n` for numeric lists | Value bitmap or slots |

Both bitmaps use the least significant bit for the first element in a byte.
Element `i` uses byte `i / 8` and bit `i % 8`. A validity bit of one
means present and a value bit of one means true. The writer sets unused
bitmap bits, Boolean value bits for null elements and numeric slots for null
elements to zero. A null element still has a slot in the numeric payload.
The `f64` writer preserves infinities and signed zero. It writes any NaN
using the canonical NaN bit pattern.

For example, the Boolean list `[true, null, false, true]` is
`36 04 00 00 00 01 00 00 00 0d 09`. The validity and value bitmaps are
`0d` and `09`, respectively.

## Vector encoding

| Offset | Width | Field |
| --- | --- | --- |
| 0 | 1 | Tag `40` |
| 1 | 1 | Coordinate type code |
| 2 | 2 | `u16` coordinate count |
| 4 | Count × coordinate width | Contiguous coordinates |

| Type code | Coordinate | Width in bytes |
| --- | --- | --- |
| `01` | `i8` | 1 |
| `02` | `i16` | 2 |
| `03` | `i32` | 4 |
| `04` | `i64` | 8 |
| `11` | `f32` | 4 |
| `12` | `f64` | 8 |

Vectors allow zero through 65,535 coordinates. Every element has the same
coordinate type. There is no null bitmap. Both writer and reader reject
non-finite coordinates and the reader requires the exact payload length.
An `i16` vector with coordinates `[-2, 256]` is
`40 02 02 00 fe ff 00 01`.

## Spatial EWKB encoding

Each spatial blob contains its tag followed by a little-endian EWKB
record. Every record starts with order byte `01` and a `u32` type word.
The word contains the geometry type and these flags.

| Flag | Meaning |
| --- | --- |
| `0x80000000` | Include Z in each position of this record |
| `0x20000000` | An SRID follows the type word as a `u32` |
| `0x40000000` | M dimension, rejected by Velr |

The writer sets the SRID flag only on the outer record. Its byte-order byte
is at offset 1, type word at offset 2, SRID at offset 6 and body at offset
10. Every nested record has its own byte-order byte and type word. The
decoder also accepts an explicit nested SRID if it matches the inherited
SRID. A position is `f64` X and Y, followed by `f64` Z if this record
has Z. Each count below is a `u32`.

| Base type | Record | Body after the header |
| --- | --- | --- |
| 1 | Point | One position |
| 2 | LineString | Position count and positions |
| 3 | Polygon | Ring count and rings. Each ring contains a position count and positions, with exterior first and holes after it. |
| 4 | MultiPoint | Member count and complete Point records |
| 5 | MultiLineString | Member count and complete LineString records |
| 6 | MultiPolygon | Member count and complete Polygon records |
| 7 | GeometryCollection | Member count and complete records of any supported type |

Repeat the first position as the final position in a nonempty polygon ring.
Use one coordinate dimension for the whole line or polygon. The encoder
checks dimensions within each polygon ring. Supply the same dimension
across rings for the record to decode. Nested records carry their own Z flags. The writer determines polygon Z
from the first position of its first ring. It determines the Z flag for
multi-geometries and collections from their first member, with an empty
first member yielding no Z. The decoder uses the individual member
headers for their coordinate widths. Tag `20` requires base type 1.

For example, Point with SRID 4326 and XY `(1, 2)` is
`20 01 01 00 00 20 e6 10 00 00 00 00 00 00 00 00 f0 3f 00 00 00 00 00 00 00 40`.

## CAD binary version 1

CAD arrays and records are independent of their JSON field names. The
binary payload contains no strings, unit codes, alignment padding or
terminators. The owning model supplies length units and coordinates.
The CAD values section of the usage guide (`GUIDE.md` in the source
checkout) describes the geometry and validation in more detail.

A CAD geometry blob begins with `23 01` (tag, version), followed by a
one-byte geometry discriminator and its record. Record starts at offset 3.

| Discriminator | Geometry record |
| --- | --- |
| 0 | `IndexedMesh` |
| 1 | `Brep` |
| 2 | `ProfileExtrusion` |
| 3 | `BoundedCurve` |
| 4 | `StandaloneSurface` |
| 5 | `SectionedSweep` |

An affine transform blob begins with `24 01` followed at offset 2 by
`[[f64; 4]; 3]`. It is 98 bytes in total. The matrix contains three rows
in order, each with three coefficients of the linear transform followed by
that row's translation. The implicit fourth row is `[0, 0, 0, 1]`.
The reader requires a finite invertible transform.

### Record notation

- `Xy` means `[f64; 2]` in X, Y order. `Xyz` means `[f64; 3]` in X, Y, Z order.
- `Range` means `[f64; 2]` in start, end order.
- `[T; N]` is exactly `N` consecutive records of type `T`, with no count.
- `seq<T>` is a `u32` count followed immediately by that many records of type `T`. Each inner sequence in a nested sequence has its own count.
- `bool` occupies one byte, `00` for false or `01` for true.
- Every variant in a discriminator table starts with its one-byte discriminator, then the fields shown. These discriminator values are decimal.
- Indices are zero-based within the corresponding sequence of the same mesh or B-rep.

### Mesh and extrusion

| Record | Fields in order |
| --- | --- |
| `IndexedMesh` | positions `seq<Xyz>`, faces `MeshFaces` |
| `PolygonFace` | outer `seq<u32>`, holes `seq<seq<u32>>` |
| `Frame3` | origin `Xyz`, x_axis `Xyz`, y_axis `Xyz` |
| `Profile2` | outer `seq<Xy>`, holes `seq<seq<Xy>>` |
| `ProfileExtrusion` | frame `Frame3`, profile `Profile2`, vector `Xyz` |

| `MeshFaces` discriminator | Variant and fields |
| --- | --- |
| 0 | Triangles with faces `seq<[u32; 3]>` |
| 1 | Polygons with faces `seq<PolygonFace>` |

Mesh and extrusion profile rings close implicitly. Store each ring without
a repeated closing index or position.

### Boundary representation

| Record | Fields in order |
| --- | --- |
| `Brep` | vertices `seq<BrepVertex>`, edges `seq<BrepEdge>`, coedges `seq<BrepCoedge>`, loops `seq<BrepLoop>`, faces `seq<BrepFace>`, shells `seq<BrepShell>`, root `BrepRoot` |
| `BrepVertex` | point `Xyz`, tolerance `f64` |
| `BrepEdge` | start `u32`, end `u32`, curve `EdgeCurve`, domain `Range` |
| `BrepCoedge` | edge `u32`, reversed `bool`, trim `UvTrim` |
| `BrepLoop` | kind `BrepLoopKind`, coedges `seq<u32>` |
| `BrepFace` | surface `Surface`, u_domain `Range`, v_domain `Range`, same_sense `bool`, loops `seq<u32>` |
| `BrepShell` | faces `seq<u32>` |

| Variant record | Discriminator | Variant and fields |
| --- | --- | --- |
| `BrepLoopKind` | 0 | Outer |
| `BrepLoopKind` | 1 | Inner |
| `BrepRoot` | 0 | Sheet with shells `seq<u32>` |
| `BrepRoot` | 1 | Solid with outer_shell `u32`, void_shells `seq<u32>` |
| `EdgeCurve` | 0 | Line |
| `EdgeCurve` | 1 | Degenerate |
| `EdgeCurve` | 2 | Circle with frame `Frame3`, radius `f64` |
| `EdgeCurve` | 3 | Nurbs with degree `u32`, control_points `seq<Xyz>`, weights `seq<f64>`, knots `seq<f64>`, multiplicities `seq<u32>` |
| `UvTrim` | 0 | Line with start `Xy`, end `Xy` |
| `UvTrim` | 1 | CircularArc with center `Xy`, radius `f64`, start_angle `f64`, end_angle `f64` |

### Surfaces

A standalone patch records surface `Surface`, u_domain `Range`,
v_domain `Range` and same_sense `bool`, in that order. Both a patch and
a B-rep face use the same supporting surface discriminators.

| `Surface` discriminator | Variant and fields |
| --- | --- |
| 0 | Plane with frame `Frame3` |
| 1 | Cylinder with frame `Frame3`, radius `f64` |
| 2 | Cone with frame `Frame3`, reference_radius `f64`, slope `f64` |
| 3 | Sphere with frame `Frame3`, radius `f64` |
| 4 | Torus with frame `Frame3`, major_radius `f64`, minor_radius `f64` |
| 5 | Nurbs with u_degree `u32`, v_degree `u32`, u_count `u32`, v_count `u32`, control_points `seq<Xyz>`, weights `seq<f64>`, u_knots `seq<f64>`, u_multiplicities `seq<u32>`, v_knots `seq<f64>`, v_multiplicities `seq<u32>` |

NURBS surface control points and weights use flat grids indexed by
`u * v_count + v`. Knot values are distinct and in ascending order,
with one multiplicity per knot.

### Bounded curves and alignments

| `BoundedCurve` discriminator | Variant and fields |
| --- | --- |
| 0 | Polycurve with segments `seq<CurveSegment3>` |
| 1 | CircularArc with frame `Frame3`, radius `f64`, start_angle `f64`, sweep_angle `f64` |
| 2 | EllipticalArc with frame `Frame3`, semi_axis_x `f64`, semi_axis_y `f64`, start_angle `f64`, sweep_angle `f64` |
| 3 | Nurbs with degree `u32`, control_points `seq<Xyz>`, weights `seq<f64>`, knots `seq<f64>`, multiplicities `seq<u32>`, domain `Range` |
| 4 | Gradient with horizontal_segments `seq<AlignmentSegment>`, vertical_segments `seq<AlignmentSegment>` |

An `AlignmentSegment` records start_station `f64`, length `f64`,
start_point `Xy`, direction `Xy` and kind `AlignmentSegmentKind`, in that
order. `CurveSegment3` stores its positions as `Xyz`. `CurveSegment2`
uses the same discriminators and field order with `Xy` positions.

| Discriminator | Segment variant and fields |
| --- | --- |
| 0 | Line with start, end |
| 1 | CircularArc with start, mid, end |

| `AlignmentSegmentKind` discriminator | Variant and fields |
| --- | --- |
| 0 | Line |
| 1 | GradeLine with grade `f64` |
| 2 | Circular with radius `f64`, turn_sign `f64` |
| 3 | VerticalCircular with radius `f64`, turn_sign `f64` |
| 4 | Clothoid with start_curvature `f64`, end_curvature `f64` |
| 5 | Parabolic with start_grade `f64`, grade_rate `f64` |

### Sectioned sweeps

| Record | Fields in order |
| --- | --- |
| `SectionedSweep` | directrix `BoundedCurve`, sections `seq<SweepSection>` |
| `SweepSection` | station `f64`, offset_lateral `f64`, offset_vertical `f64`, profile_x `Xyz`, profile_y `Xyz`, profile `CurveProfile2` |
| `CurveProfile2` | outer `seq<CurveSegment2>`, holes `seq<seq<CurveSegment2>>` |

Each sweep profile ring closes by sharing the first segment's start point
with the last segment's end point.

### CAD byte examples

A bounded polycurve of one line from `(0, 0, 0)` to `(1, 0, 0)` is 57
bytes. Line breaks only group fields in the hexadecimal listing.

```text
23 01 03 00 01 00 00 00 00
00 00 00 00 00 00 00 00
00 00 00 00 00 00 00 00
00 00 00 00 00 00 00 00
00 00 00 00 00 00 f0 3f
00 00 00 00 00 00 00 00
00 00 00 00 00 00 00 00
```

The first line gives the tag, version, geometry discriminator, bounded
curve discriminator, `u32` segment count and line discriminator. Its nine
bytes are followed by six eight-byte coordinates, for 57 bytes total.

An identity affine matrix translated by `(1, 2, 3)` has one line below for
the header and one line per row.

```text
24 01
00 00 00 00 00 00 f0 3f  00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 00  00 00 00 00 00 00 f0 3f
00 00 00 00 00 00 00 00  00 00 00 00 00 00 f0 3f  00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 40
00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 00  00 00 00 00 00 00 f0 3f  00 00 00 00 00 00 08 40
```

### CAD validation and compatibility

The codec checks each complete CAD value for structural validity. Checks
include finite numbers, valid ranges and topology references, and a
nonsingular transform. It rejects truncation, trailing bytes, unknown
versions and discriminators, and Boolean bytes other than `00` and `01`.
Sequence counts must fit the input. Geometric checks such as incidence,
self-intersection and shell certification belong to the geometry kernel.

The existing CAD version 1 layouts and discriminators stay fixed. New
variant layouts can use previously unused discriminators. A reader needs
support for the actual discriminator used as well as the version byte.

## Canonical writes and reader compatibility

Use the canonical layouts when writing. Some decoders accept additional
input. Boolean property decoding uses the first byte even if bytes follow.
The binary list decoder uses a nonzero null count to locate the validity
bitmap and takes validity from the bits within the element range. It
allows nonzero unused bits or null slots and does not verify the null
count against the bits. Native real and binary float list decoders can
accept non-finite values. Spatial reading accepts an explicit matching
nested SRID and does not certify geometric ring topology.
