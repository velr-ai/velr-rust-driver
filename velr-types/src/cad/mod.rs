//! Model-space CAD property values.
//!
//! Coordinates and distances use the caller's model length unit. Angles are in
//! radians. Instance placement, unit conversion, and georeferencing belong to
//! the owning model. All topology and mesh indices are zero-based and local to
//! the value.

mod binary;
mod extended;
pub use extended::{
    AlignmentSegment, AlignmentSegmentKind, BoundedCurve, CurveProfile2, CurveSegment2,
    CurveSegment3, GradientCurve, SectionedSweep, StandaloneSurface, SweepSection,
};
#[cfg(test)]
mod tests;

use crate::{DecodeError, EncodeError};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

const VERSION: u8 = 1;

type Xy = [f64; 2];
type Xyz = [f64; 3];

/// A self-contained, model-space CAD representation.
#[derive(Clone, Debug, PartialEq)]
pub enum CadGeometryValue {
    /// An indexed triangle or polygon mesh.
    IndexedMesh(IndexedMesh),
    /// An exact boundary representation with shared topology.
    Brep(Brep),
    /// An editable swept planar region with a linear displacement.
    ProfileExtrusion(ProfileExtrusion),
    /// An exact finite curve definition.
    BoundedCurve(BoundedCurve),
    /// A finite surface patch with explicit parameter bounds.
    Surface(StandaloneSurface),
    /// A swept solid defined by a bounded directrix and ordered sections.
    SectionedSweep(SectionedSweep),
}

impl CadGeometryValue {
    /// Returns the stable JSON discriminator for the representation.
    pub const fn kind_name(&self) -> &'static str {
        match self {
            Self::IndexedMesh(_) => "indexed_mesh",
            Self::Brep(_) => "brep",
            Self::ProfileExtrusion(_) => "profile_extrusion",
            Self::BoundedCurve(_) => "bounded_curve",
            Self::Surface(_) => "surface",
            Self::SectionedSweep(_) => "sectioned_sweep",
        }
    }

    /// Checks finite values, topology references and structural constraints.
    ///
    /// Surface incidence, self-intersections and shell certification are
    /// geometric kernel operations.
    pub fn validate(&self) -> Result<(), EncodeError> {
        match self {
            Self::IndexedMesh(mesh) => mesh.validate(),
            Self::Brep(brep) => brep.validate(),
            Self::ProfileExtrusion(extrusion) => extrusion.validate(),
            Self::BoundedCurve(curve) => curve.validate(),
            Self::Surface(surface) => surface.validate(),
            Self::SectionedSweep(sweep) => sweep.validate(),
        }
    }

    /// Writes the stable versioned JSON representation.
    pub fn to_json_string(&self) -> Result<String, EncodeError> {
        self.validate()?;
        match self {
            Self::IndexedMesh(value) => encode_json(self.kind_name(), value),
            Self::Brep(value) => encode_json(self.kind_name(), value),
            Self::ProfileExtrusion(value) => encode_json(self.kind_name(), value),
            Self::BoundedCurve(value) => encode_json(self.kind_name(), value),
            Self::Surface(value) => encode_json(self.kind_name(), value),
            Self::SectionedSweep(value) => encode_json(self.kind_name(), value),
        }
    }

    /// Reads the stable versioned JSON representation and checks the value.
    pub fn from_json_str(text: &str) -> Result<Self, DecodeError> {
        let envelope = decode_json(text)?;
        match envelope.kind.as_str() {
            "indexed_mesh" => Ok(Self::IndexedMesh(decode_json_value(envelope.value)?)),
            "brep" => Ok(Self::Brep(decode_json_value(envelope.value)?)),
            "profile_extrusion" => Ok(Self::ProfileExtrusion(decode_json_value(envelope.value)?)),
            "bounded_curve" => Self::BoundedCurve(decode_json_value(envelope.value)?).checked(),
            "surface" => Self::Surface(decode_json_value(envelope.value)?).checked(),
            "sectioned_sweep" => Self::SectionedSweep(decode_json_value(envelope.value)?).checked(),
            _ => Err(DecodeError::NonCanonical("unknown CAD geometry kind")),
        }
    }

    fn checked(self) -> Result<Self, DecodeError> {
        self.validate().map_err(decode_validation)?;
        Ok(self)
    }
}

/// A finite, invertible affine transform encoded as three row-major rows.
/// Each row is one row of the linear transform followed by its translation.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct AffineTransform3Value {
    matrix: [[f64; 4]; 3],
}

impl AffineTransform3Value {
    /// Creates a checked transform. Nonuniform scales and reflections are allowed.
    pub fn new(matrix: [[f64; 4]; 3]) -> Result<Self, EncodeError> {
        let value = Self { matrix };
        value.validate()?;
        Ok(value)
    }

    /// Returns the three row-major affine rows.
    pub const fn matrix(&self) -> &[[f64; 4]; 3] {
        &self.matrix
    }

    /// Checks for finite entries and an invertible linear part.
    pub fn validate(&self) -> Result<(), EncodeError> {
        for row in &self.matrix {
            finite(row)?;
        }
        let mut linear = [[0.0; 3]; 3];
        for (row, source) in linear.iter_mut().zip(self.matrix) {
            let scale = source[..3].iter().fold(0.0_f64, |max, x| max.max(x.abs()));
            check(scale > 0.0, "singular affine transform")?;
            for (entry, source) in row.iter_mut().zip(source) {
                *entry = source / scale;
            }
        }
        let [[a, b, c], [d, e, f], [g, h, i]] = linear;
        let determinant = a * (e * i - f * h) - b * (d * i - f * g) + c * (d * h - e * g);
        check(determinant != 0.0, "singular affine transform")
    }

    /// Writes the stable versioned JSON representation.
    pub fn to_json_string(&self) -> Result<String, EncodeError> {
        encode_json(
            "affine_transform3",
            &AffineTransformJson {
                matrix: self.matrix,
            },
        )
    }

    /// Reads the stable versioned JSON representation and checks the transform.
    pub fn from_json_str(text: &str) -> Result<Self, DecodeError> {
        let envelope = decode_json(text)?;
        if envelope.kind != "affine_transform3" {
            return Err(DecodeError::NonCanonical("expected an affine transform"));
        }
        let value: AffineTransformJson = decode_json_value(envelope.value)?;
        Self::new(value.matrix).map_err(decode_validation)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AffineTransformJson {
    matrix: [[f64; 4]; 3],
}

#[derive(Serialize)]
struct JsonEnvelope<'a, T> {
    version: u8,
    kind: &'a str,
    value: &'a T,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct JsonEnvelopeRef<'a> {
    version: u8,
    kind: String,
    #[serde(borrow)]
    value: &'a RawValue,
}

fn encode_json<T: Serialize>(kind: &str, value: &T) -> Result<String, EncodeError> {
    serde_json::to_string(&JsonEnvelope {
        version: VERSION,
        kind,
        value,
    })
    .map_err(|_| invalid("could not write CAD JSON"))
}

fn decode_json(text: &str) -> Result<JsonEnvelopeRef<'_>, DecodeError> {
    let envelope: JsonEnvelopeRef<'_> =
        serde_json::from_str(text).map_err(|error| DecodeError::InvalidJson(error.to_string()))?;
    if envelope.version != VERSION {
        return Err(DecodeError::NonCanonical("unsupported CAD JSON version"));
    }
    Ok(envelope)
}

fn decode_json_value<T: serde::de::DeserializeOwned>(value: &RawValue) -> Result<T, DecodeError> {
    serde_json::from_str(value.get()).map_err(|error| DecodeError::InvalidJson(error.to_string()))
}

macro_rules! checked_json_payload {
    ($type:ident, $unchecked:ident { $($field:ident: $field_type:ty),+ $(,)? }) => {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct $unchecked {
            $($field: $field_type),+
        }

        impl TryFrom<$unchecked> for $type {
            type Error = EncodeError;

            fn try_from(unchecked: $unchecked) -> Result<Self, Self::Error> {
                let value = Self { $($field: unchecked.$field),+ };
                value.validate()?;
                Ok(value)
            }
        }
    };
}

checked_json_payload!(IndexedMesh, IndexedMeshJson {
    positions: Vec<Xyz>,
    faces: MeshFaces,
});
checked_json_payload!(
    ProfileExtrusion,
    ProfileExtrusionJson {
        frame: Frame3,
        profile: Profile2,
        vector: Xyz,
    }
);
checked_json_payload!(Brep, BrepJson {
    vertices: Vec<BrepVertex>,
    edges: Vec<BrepEdge>,
    coedges: Vec<BrepCoedge>,
    loops: Vec<BrepLoop>,
    faces: Vec<BrepFace>,
    shells: Vec<BrepShell>,
    root: BrepRoot,
});

/// A mesh with double-precision positions and indexed faces.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "IndexedMeshJson")]
pub struct IndexedMesh {
    pub positions: Vec<Xyz>,
    pub faces: MeshFaces,
}

impl IndexedMesh {
    /// Creates a structurally valid mesh.
    pub fn new(positions: Vec<Xyz>, faces: MeshFaces) -> Result<Self, EncodeError> {
        let mesh = Self { positions, faces };
        mesh.validate()?;
        Ok(mesh)
    }

    fn validate(&self) -> Result<(), EncodeError> {
        for point in &self.positions {
            finite(point)?;
        }
        match &self.faces {
            MeshFaces::Triangles(triangles) => {
                check(!triangles.is_empty(), "mesh has no faces")?;
                for triangle in triangles {
                    validate_ring(triangle, self.positions.len())?;
                }
            }
            MeshFaces::Polygons(polygons) => {
                check(!polygons.is_empty(), "mesh has no faces")?;
                for polygon in polygons {
                    validate_ring(&polygon.outer, self.positions.len())?;
                    for hole in &polygon.holes {
                        validate_ring(hole, self.positions.len())?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// The face array of an indexed mesh.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "faces",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum MeshFaces {
    Triangles(Vec<[u32; 3]>),
    Polygons(Vec<PolygonFace>),
}

/// A mesh polygon with implicitly closed exterior and interior rings.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolygonFace {
    pub outer: Vec<u32>,
    pub holes: Vec<Vec<u32>>,
}

fn validate_ring(ring: &[u32], count: usize) -> Result<(), EncodeError> {
    check(ring.len() >= 3, "a face ring needs at least three indices")?;
    check(
        ring.first() != ring.last(),
        "face rings are implicitly closed",
    )?;
    check(
        !ring.windows(2).any(|pair| pair[0] == pair[1]),
        "face ring contains consecutive duplicate indices",
    )?;
    check_indices(ring, count)
}

/// A right-handed frame with unit and orthogonal X and Y axes. Z is X cross Y.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Frame3 {
    pub origin: Xyz,
    pub x_axis: Xyz,
    pub y_axis: Xyz,
}

impl Frame3 {
    fn validate(&self) -> Result<(), EncodeError> {
        finite(&self.origin)?;
        finite(&self.x_axis)?;
        finite(&self.y_axis)?;
        let tolerance = 1.0e-10;
        check(
            (dot(self.x_axis, self.x_axis) - 1.0).abs() <= tolerance
                && (dot(self.y_axis, self.y_axis) - 1.0).abs() <= tolerance
                && dot(self.x_axis, self.y_axis).abs() <= tolerance,
            "frame axes must be orthogonal unit vectors",
        )
    }
}

/// A polygonal planar region in local XY, with implicitly closed rings.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Profile2 {
    pub outer: Vec<Xy>,
    pub holes: Vec<Vec<Xy>>,
}

impl Profile2 {
    fn validate(&self) -> Result<(), EncodeError> {
        for ring in std::iter::once(&self.outer).chain(&self.holes) {
            check(
                ring.len() >= 3,
                "a profile ring needs at least three points",
            )?;
            for point in ring {
                finite(point)?;
            }
            check(
                ring.first() != ring.last(),
                "profile rings are implicitly closed",
            )?;
            check(
                !ring.windows(2).any(|pair| pair[0] == pair[1]),
                "profile ring contains consecutive duplicate points",
            )?;
        }
        Ok(())
    }
}

/// A planar section and the vector that displaces it in model coordinates.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "ProfileExtrusionJson")]
pub struct ProfileExtrusion {
    pub frame: Frame3,
    pub profile: Profile2,
    pub vector: Xyz,
}

impl ProfileExtrusion {
    fn validate(&self) -> Result<(), EncodeError> {
        self.frame.validate()?;
        self.profile.validate()?;
        finite(&self.vector)?;
        let [x, y, z] = self.frame.x_axis;
        let [u, v, w] = self.frame.y_axis;
        let normal = [y * w - z * v, z * u - x * w, x * v - y * u];
        let scale = self.vector.iter().fold(0.0_f64, |max, x| max.max(x.abs()));
        check(scale > 0.0, "extrusion vector is zero")?;
        check(
            dot(normal, self.vector.map(|coordinate| coordinate / scale)) != 0.0,
            "extrusion vector is parallel to the profile plane",
        )
    }
}

/// A topological vertex in model coordinates, with its positional tolerance.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrepVertex {
    pub point: Xyz,
    pub tolerance: f64,
}

/// A 3D supporting curve with a bounded edge parameter domain.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrepEdge {
    pub start: u32,
    pub end: u32,
    pub curve: EdgeCurve,
    pub domain: [f64; 2],
}

/// Exact curve families supported by the boundary representation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum EdgeCurve {
    /// Straight line defined by the edge endpoints.
    Line,
    /// The edge collapses to a single vertex while retaining a UV trim.
    Degenerate,
    Circle {
        frame: Frame3,
        radius: f64,
    },
    Nurbs {
        degree: u32,
        control_points: Vec<Xyz>,
        weights: Vec<f64>,
        knots: Vec<f64>,
        multiplicities: Vec<u32>,
    },
}

/// A directed use of one shared edge, with the path it takes in the face's UV space.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrepCoedge {
    pub edge: u32,
    pub reversed: bool,
    pub trim: UvTrim,
}

/// A supported parameter-space trim in directed traversal order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum UvTrim {
    Line {
        start: Xy,
        end: Xy,
    },
    CircularArc {
        center: Xy,
        radius: f64,
        start_angle: f64,
        end_angle: f64,
    },
}

/// A face loop's role.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BrepLoopKind {
    Outer,
    Inner,
}

/// A boundary loop in directed coedge order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrepLoop {
    pub kind: BrepLoopKind,
    pub coedges: Vec<u32>,
}

/// One supporting surface with its trimming loops and geometric orientation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrepFace {
    pub surface: Surface,
    pub u_domain: [f64; 2],
    pub v_domain: [f64; 2],
    pub same_sense: bool,
    pub loops: Vec<u32>,
}

/// Exact surface families supported by the boundary representation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Surface {
    Plane {
        frame: Frame3,
    },
    Cylinder {
        frame: Frame3,
        radius: f64,
    },
    Cone {
        frame: Frame3,
        reference_radius: f64,
        slope: f64,
    },
    Sphere {
        frame: Frame3,
        radius: f64,
    },
    Torus {
        frame: Frame3,
        major_radius: f64,
        minor_radius: f64,
    },
    /// Control points and weights are flat U-major grids indexed as
    /// `u * v_count + v`. Knot values are distinct and in ascending order.
    Nurbs {
        u_degree: u32,
        v_degree: u32,
        u_count: u32,
        v_count: u32,
        control_points: Vec<Xyz>,
        weights: Vec<f64>,
        u_knots: Vec<f64>,
        u_multiplicities: Vec<u32>,
        v_knots: Vec<f64>,
        v_multiplicities: Vec<u32>,
    },
}

/// A shell consisting of faces in the same body.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrepShell {
    pub faces: Vec<u32>,
}

/// The role of the shells in a boundary representation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BrepRoot {
    Sheet {
        shells: Vec<u32>,
    },
    Solid {
        outer_shell: u32,
        void_shells: Vec<u32>,
    },
}

/// Self-contained CAD topology referencing records by their zero-based offsets.
/// The solid variant describes an intended solid, subject to kernel validation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "BrepJson")]
pub struct Brep {
    pub vertices: Vec<BrepVertex>,
    pub edges: Vec<BrepEdge>,
    pub coedges: Vec<BrepCoedge>,
    pub loops: Vec<BrepLoop>,
    pub faces: Vec<BrepFace>,
    pub shells: Vec<BrepShell>,
    pub root: BrepRoot,
}

impl Brep {
    fn validate(&self) -> Result<(), EncodeError> {
        for vertex in &self.vertices {
            finite(&vertex.point)?;
            check(
                vertex.tolerance.is_finite() && vertex.tolerance >= 0.0,
                "invalid vertex tolerance",
            )?;
        }
        for edge in &self.edges {
            check_indices(&[edge.start, edge.end], self.vertices.len())?;
            domain(edge.domain)?;
            match &edge.curve {
                EdgeCurve::Line => {
                    check(edge.start != edge.end, "line has coincident endpoint IDs")?
                }
                EdgeCurve::Degenerate => check(
                    edge.start == edge.end,
                    "degenerate edge has different endpoint IDs",
                )?,
                EdgeCurve::Circle { frame, radius } => {
                    frame.validate()?;
                    positive(*radius)?;
                }
                EdgeCurve::Nurbs {
                    degree,
                    control_points,
                    weights,
                    knots,
                    multiplicities,
                } => {
                    nurbs_grid(control_points, weights)?;
                    nurbs_knots(*degree, control_points.len(), knots, multiplicities)?;
                }
            }
        }
        for coedge in &self.coedges {
            check_index(coedge.edge, self.edges.len())?;
            match &coedge.trim {
                UvTrim::Line { start, end } => {
                    finite(start)?;
                    finite(end)?;
                }
                UvTrim::CircularArc {
                    center,
                    radius,
                    start_angle,
                    end_angle,
                } => {
                    finite(center)?;
                    positive(*radius)?;
                    finite(&[*start_angle, *end_angle])?;
                    check(start_angle != end_angle, "UV arc has a zero angular span")?;
                }
            }
        }
        for boundary in &self.loops {
            check(!boundary.coedges.is_empty(), "BRep loop has no coedges")?;
            check_indices(&boundary.coedges, self.coedges.len())?;
            let oriented_vertices = |index: u32| {
                let coedge = &self.coedges[index as usize];
                let edge = &self.edges[coedge.edge as usize];
                if coedge.reversed {
                    (edge.end, edge.start)
                } else {
                    (edge.start, edge.end)
                }
            };
            let last = *boundary.coedges.last().expect("checked nonempty loop");
            let mut end = oriented_vertices(last).1;
            for &index in &boundary.coedges {
                let (next_start, next_end) = oriented_vertices(index);
                check(end == next_start, "disconnected coedges in BRep loop")?;
                end = next_end;
            }
        }
        for face in &self.faces {
            face.surface.validate()?;
            domain(face.u_domain)?;
            domain(face.v_domain)?;
            check_indices(&face.loops, self.loops.len())?;
            let outer_count = face
                .loops
                .iter()
                .filter(|&&index| self.loops[index as usize].kind == BrepLoopKind::Outer)
                .count();
            check(outer_count == 1, "BRep face needs one exterior loop")?;
        }
        unique_owners(
            self.loops
                .iter()
                .map(|boundary| boundary.coedges.as_slice()),
            self.coedges.len(),
        )?;
        unique_owners(
            self.faces.iter().map(|face| face.loops.as_slice()),
            self.loops.len(),
        )?;
        for shell in &self.shells {
            check(!shell.faces.is_empty(), "BRep shell has no faces")?;
        }
        unique_owners(
            self.shells.iter().map(|shell| shell.faces.as_slice()),
            self.faces.len(),
        )?;
        match &self.root {
            BrepRoot::Sheet { shells } => {
                check(!shells.is_empty(), "BRep sheet has no shells")?;
                unique_owners([shells.as_slice()], self.shells.len())?;
            }
            BrepRoot::Solid {
                outer_shell,
                void_shells,
            } => {
                unique_owners(
                    [std::slice::from_ref(outer_shell), void_shells],
                    self.shells.len(),
                )?;
            }
        }
        Ok(())
    }
}

impl Surface {
    fn validate(&self) -> Result<(), EncodeError> {
        match self {
            Self::Plane { frame } => frame.validate(),
            Self::Cylinder { frame, radius } | Self::Sphere { frame, radius } => {
                frame.validate()?;
                positive(*radius)
            }
            Self::Cone {
                frame,
                reference_radius,
                slope,
            } => {
                frame.validate()?;
                check(
                    reference_radius.is_finite()
                        && *reference_radius >= 0.0
                        && slope.is_finite()
                        && slope.abs() > f64::EPSILON,
                    "invalid cone radius or slope",
                )
            }
            Self::Torus {
                frame,
                major_radius,
                minor_radius,
            } => {
                frame.validate()?;
                positive(*minor_radius)?;
                check(
                    major_radius.is_finite() && major_radius > minor_radius,
                    "ring torus major radius must exceed its minor radius",
                )
            }
            Self::Nurbs {
                u_degree,
                v_degree,
                u_count,
                v_count,
                control_points,
                weights,
                u_knots,
                u_multiplicities,
                v_knots,
                v_multiplicities,
            } => {
                let (u_count, v_count) = (*u_count as usize, *v_count as usize);
                check(
                    u_count.checked_mul(v_count) == Some(control_points.len()),
                    "NURBS surface dimensions do not match its control net",
                )?;
                nurbs_grid(control_points, weights)?;
                nurbs_knots(*u_degree, u_count, u_knots, u_multiplicities)?;
                nurbs_knots(*v_degree, v_count, v_knots, v_multiplicities)
            }
        }
    }
}

fn nurbs_grid(control_points: &[Xyz], weights: &[f64]) -> Result<(), EncodeError> {
    check(
        control_points.len() == weights.len(),
        "NURBS weight count does not match control point count",
    )?;
    for (point, &weight) in control_points.iter().zip(weights) {
        finite(point)?;
        positive(weight)?;
    }
    Ok(())
}

fn nurbs_knots(
    degree: u32,
    count: usize,
    knots: &[f64],
    multiplicities: &[u32],
) -> Result<(), EncodeError> {
    check(
        degree > 0 && (degree as usize) < count,
        "invalid NURBS degree",
    )?;
    check(
        knots.len() == multiplicities.len() && knots.len() >= 2,
        "invalid NURBS knots and multiplicities",
    )?;
    check(
        knots.iter().all(|knot| knot.is_finite()) && knots.windows(2).all(|pair| pair[0] < pair[1]),
        "NURBS knots must be finite and strictly increasing",
    )?;
    let degree = u64::from(degree);
    check(
        multiplicities
            .iter()
            .all(|&count| u64::from(count) <= degree + 1 && count > 0),
        "invalid NURBS knot multiplicity",
    )?;
    let expanded_count: u64 = multiplicities.iter().map(|&count| u64::from(count)).sum();
    check(
        expanded_count == count as u64 + degree + 1,
        "invalid expanded NURBS knot count",
    )
}

fn unique_owners<'a>(
    records: impl IntoIterator<Item = &'a [u32]>,
    count: usize,
) -> Result<(), EncodeError> {
    let mut owned = vec![false; count];
    for indices in records {
        for &index in indices {
            check_index(index, count)?;
            check(
                !std::mem::replace(&mut owned[index as usize], true),
                "BRep record has multiple owners",
            )?;
        }
    }
    check(
        owned.into_iter().all(|value| value),
        "BRep record has no owner",
    )
}

fn check_indices(indices: &[u32], count: usize) -> Result<(), EncodeError> {
    for &index in indices {
        check_index(index, count)?;
    }
    Ok(())
}

fn check_index(index: u32, count: usize) -> Result<(), EncodeError> {
    check(
        (index as usize) < count,
        "CAD record index is out of bounds",
    )
}

fn domain(domain: [f64; 2]) -> Result<(), EncodeError> {
    finite(&domain)?;
    check(
        domain[0] < domain[1],
        "CAD parameter domain has no positive span",
    )
}

fn dot(left: Xyz, right: Xyz) -> f64 {
    left.into_iter().zip(right).map(|(x, y)| x * y).sum()
}

fn finite(coordinates: &[f64]) -> Result<(), EncodeError> {
    check(
        coordinates.iter().all(|coordinate| coordinate.is_finite()),
        "CAD coordinate must be finite",
    )
}

fn positive(value: f64) -> Result<(), EncodeError> {
    check(
        value.is_finite() && value > 0.0,
        "CAD measure must be finite and positive",
    )
}

fn check(condition: bool, message: &'static str) -> Result<(), EncodeError> {
    if condition {
        Ok(())
    } else {
        Err(invalid(message))
    }
}

fn invalid(message: &'static str) -> EncodeError {
    EncodeError::NonCanonicalValue(message)
}

fn decode_validation(error: EncodeError) -> DecodeError {
    match error {
        EncodeError::NonCanonicalValue(message) => DecodeError::NonCanonical(message),
        _ => DecodeError::NonCanonical("invalid CAD value"),
    }
}
