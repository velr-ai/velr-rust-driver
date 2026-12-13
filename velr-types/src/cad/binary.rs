//! Version 1 uses explicit one-byte discriminators, little-endian numeric
//! fields, and u32 sequence lengths. Arrays have no length prefix. Record field
//! order and variant discriminators are part of the stored format. New kinds
//! take previously unused discriminator values. Existing layouts stay fixed.

use crate::tag;

use super::*;

impl CadGeometryValue {
    /// Encodes the validated value with its Velr property tag and format version.
    pub fn encode_blob(&self) -> Result<Vec<u8>, EncodeError> {
        self.validate()?;
        let mut writer = Writer(vec![tag::CAD_GEOMETRY, VERSION]);
        match self {
            Self::IndexedMesh(mesh) => {
                writer.0.push(0);
                mesh.write(&mut writer)?;
            }
            Self::Brep(brep) => {
                writer.0.push(1);
                brep.write(&mut writer)?;
            }
            Self::ProfileExtrusion(extrusion) => {
                writer.0.push(2);
                extrusion.write(&mut writer)?;
            }
            Self::BoundedCurve(curve) => {
                writer.0.push(3);
                curve.write(&mut writer)?;
            }
            Self::Surface(surface) => {
                writer.0.push(4);
                surface.write(&mut writer)?;
            }
            Self::SectionedSweep(sweep) => {
                writer.0.push(5);
                sweep.write(&mut writer)?;
            }
        }
        Ok(writer.0)
    }

    /// Decodes a tagged CAD property and checks its contents.
    pub fn decode_blob(blob: &[u8]) -> Result<Self, DecodeError> {
        let mut reader = Reader::from_blob(blob, tag::CAD_GEOMETRY)?;
        let value = match reader.discriminator()? {
            0 => Self::IndexedMesh(reader.record()?),
            1 => Self::Brep(reader.record()?),
            2 => Self::ProfileExtrusion(reader.record()?),
            3 => Self::BoundedCurve(reader.record()?),
            4 => Self::Surface(reader.record()?),
            5 => Self::SectionedSweep(reader.record()?),
            _ => {
                return Err(DecodeError::NonCanonical(
                    "unknown CAD geometry discriminator",
                ))
            }
        };
        reader.finish()?;
        value.checked()
    }
}

impl AffineTransform3Value {
    /// Encodes the affine value with its Velr property tag and format version.
    pub fn encode_blob(&self) -> Result<Vec<u8>, EncodeError> {
        let mut writer = Writer(vec![tag::AFFINE_TRANSFORM3, VERSION]);
        self.matrix.write(&mut writer)?;
        Ok(writer.0)
    }

    /// Decodes a tagged affine property and checks its contents.
    pub fn decode_blob(blob: &[u8]) -> Result<Self, DecodeError> {
        let mut reader = Reader::from_blob(blob, tag::AFFINE_TRANSFORM3)?;
        let matrix = reader.record()?;
        reader.finish()?;
        Self::new(matrix).map_err(decode_validation)
    }
}

struct Writer(Vec<u8>);

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn from_blob(blob: &'a [u8], tag: u8) -> Result<Self, DecodeError> {
        let mut reader = Self(blob);
        match reader.discriminator()? {
            actual if actual == tag => {}
            actual => {
                return Err(DecodeError::UnexpectedTag {
                    expected: "CAD property",
                    actual,
                })
            }
        }
        if reader.discriminator()? != VERSION {
            return Err(DecodeError::NonCanonical("unsupported CAD blob version"));
        }
        Ok(reader)
    }

    fn take<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        let (head, tail) = self.0.split_at_checked(N).ok_or(DecodeError::Truncated)?;
        self.0 = tail;
        Ok(head.try_into().expect("fixed-width field"))
    }

    fn discriminator(&mut self) -> Result<u8, DecodeError> {
        Ok(self.take::<1>()?[0])
    }

    fn record<T: Record>(&mut self) -> Result<T, DecodeError> {
        T::read(self)
    }

    fn finish(self) -> Result<(), DecodeError> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(DecodeError::NonCanonical("trailing bytes in CAD property"))
        }
    }
}

trait Record: Sized {
    /// The minimum on-wire size for one item, used to reject impossible
    /// sequence lengths before allocating.
    const MIN_SIZE: usize;
    fn write(&self, writer: &mut Writer) -> Result<(), EncodeError>;
    fn read(reader: &mut Reader<'_>) -> Result<Self, DecodeError>;
}

impl Record for f64 {
    const MIN_SIZE: usize = 8;

    fn write(&self, writer: &mut Writer) -> Result<(), EncodeError> {
        writer.0.extend_from_slice(&self.to_le_bytes());
        Ok(())
    }

    fn read(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(f64::from_le_bytes(reader.take()?))
    }
}

impl Record for u32 {
    const MIN_SIZE: usize = 4;

    fn write(&self, writer: &mut Writer) -> Result<(), EncodeError> {
        writer.0.extend_from_slice(&self.to_le_bytes());
        Ok(())
    }

    fn read(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(u32::from_le_bytes(reader.take()?))
    }
}

impl Record for bool {
    const MIN_SIZE: usize = 1;

    fn write(&self, writer: &mut Writer) -> Result<(), EncodeError> {
        writer.0.push(u8::from(*self));
        Ok(())
    }

    fn read(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match reader.discriminator()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(DecodeError::NonCanonical("invalid boolean in CAD property")),
        }
    }
}

impl<T: Record + Copy + Default, const N: usize> Record for [T; N] {
    const MIN_SIZE: usize = T::MIN_SIZE * N;

    fn write(&self, writer: &mut Writer) -> Result<(), EncodeError> {
        for entry in self {
            entry.write(writer)?;
        }
        Ok(())
    }

    fn read(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let mut out = [T::default(); N];
        for entry in &mut out {
            *entry = reader.record()?;
        }
        Ok(out)
    }
}

impl<T: Record> Record for Vec<T> {
    const MIN_SIZE: usize = u32::MIN_SIZE;

    fn write(&self, writer: &mut Writer) -> Result<(), EncodeError> {
        u32::try_from(self.len())
            .map_err(|_| invalid("CAD array is too large"))?
            .write(writer)?;
        for entry in self {
            entry.write(writer)?;
        }
        Ok(())
    }

    fn read(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let len = reader.record::<u32>()? as usize;
        if len > reader.0.len() / T::MIN_SIZE {
            return Err(DecodeError::Truncated);
        }
        let mut entries = Vec::new();
        // Keep preallocation proportional to both the wire bytes and the
        // in-memory size of the record, especially for variant arrays.
        let initial_capacity = len.min(reader.0.len() / std::mem::size_of::<T>().max(1));
        entries
            .try_reserve_exact(initial_capacity)
            .map_err(|_| DecodeError::NonCanonical("CAD array allocation failed"))?;
        for _ in 0..len {
            if entries.len() == entries.capacity() {
                entries
                    .try_reserve(1)
                    .map_err(|_| DecodeError::NonCanonical("CAD array allocation failed"))?;
            }
            entries.push(reader.record()?);
        }
        Ok(entries)
    }
}

macro_rules! record {
    ($type:ty { $($field:ident : $field_type:ty),+ $(,)? }) => {
        impl Record for $type {
            const MIN_SIZE: usize = 0 $(+ <$field_type as Record>::MIN_SIZE)+;

            fn write(&self, writer: &mut Writer) -> Result<(), EncodeError> {
                $(self.$field.write(writer)?;)+
                Ok(())
            }

            fn read(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
                Ok(Self { $($field: reader.record()?),+ })
            }
        }
    };
}

record!(IndexedMesh { positions: Vec<Xyz>, faces: MeshFaces });
record!(PolygonFace { outer: Vec<u32>, holes: Vec<Vec<u32>> });
record!(Frame3 {
    origin: Xyz,
    x_axis: Xyz,
    y_axis: Xyz
});
record!(Profile2 { outer: Vec<Xy>, holes: Vec<Vec<Xy>> });
record!(ProfileExtrusion {
    frame: Frame3,
    profile: Profile2,
    vector: Xyz
});
record!(BrepVertex {
    point: Xyz,
    tolerance: f64
});
record!(BrepEdge {
    start: u32,
    end: u32,
    curve: EdgeCurve,
    domain: [f64; 2]
});
record!(BrepCoedge {
    edge: u32,
    reversed: bool,
    trim: UvTrim
});
record!(BrepLoop { kind: BrepLoopKind, coedges: Vec<u32> });
record!(BrepFace { surface: Surface, u_domain: [f64; 2], v_domain: [f64; 2], same_sense: bool, loops: Vec<u32> });
record!(BrepShell { faces: Vec<u32> });
record!(Brep {
    vertices: Vec<BrepVertex>, edges: Vec<BrepEdge>, coedges: Vec<BrepCoedge>,
    loops: Vec<BrepLoop>, faces: Vec<BrepFace>, shells: Vec<BrepShell>, root: BrepRoot,
});

record!(StandaloneSurface {
    surface: Surface,
    u_domain: [f64; 2],
    v_domain: [f64; 2],
    same_sense: bool,
});
record!(GradientCurve {
    horizontal_segments: Vec<AlignmentSegment>,
    vertical_segments: Vec<AlignmentSegment>,
});
record!(AlignmentSegment {
    start_station: f64,
    length: f64,
    start_point: Xy,
    direction: Xy,
    kind: AlignmentSegmentKind,
});
record!(SectionedSweep {
    directrix: BoundedCurve,
    sections: Vec<SweepSection>,
});
record!(SweepSection {
    station: f64,
    offset_lateral: f64,
    offset_vertical: f64,
    profile_x: Xyz,
    profile_y: Xyz,
    profile: CurveProfile2,
});
record!(CurveProfile2 {
    outer: Vec<CurveSegment2>,
    holes: Vec<Vec<CurveSegment2>>,
});

impl Record for MeshFaces {
    const MIN_SIZE: usize = 1 + u32::MIN_SIZE;

    fn write(&self, writer: &mut Writer) -> Result<(), EncodeError> {
        match self {
            Self::Triangles(triangles) => {
                writer.0.push(0);
                triangles.write(writer)
            }
            Self::Polygons(polygons) => {
                writer.0.push(1);
                polygons.write(writer)
            }
        }
    }

    fn read(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match reader.discriminator()? {
            0 => Ok(Self::Triangles(reader.record()?)),
            1 => Ok(Self::Polygons(reader.record()?)),
            _ => Err(DecodeError::NonCanonical(
                "unknown CAD mesh face discriminator",
            )),
        }
    }
}

macro_rules! variants {
    ($type:ty {$($number:literal => $variant:ident $({$($field:ident),+})? $(($inner:ident))?),+ $(,)?}) => {
        impl Record for $type {
            const MIN_SIZE: usize = 1;

            fn write(&self, writer: &mut Writer) -> Result<(), EncodeError> {
                match self {
                    $(Self::$variant $({$($field),+})? $(($inner))? => {
                        writer.0.push($number);
                        $($($field.write(writer)?;)+)?
                        $($inner.write(writer)?;)?
                    })+
                }
                Ok(())
            }

            fn read(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
                match reader.discriminator()? {
                    $($number => Ok(Self::$variant $({$($field: reader.record()?),+})? $(({ let $inner = reader.record()?; $inner }))?),)+
                    _ => Err(DecodeError::NonCanonical(concat!("unknown CAD ", stringify!($type), " discriminator"))),
                }
            }
        }
    };
}

variants!(BrepLoopKind { 0 => Outer, 1 => Inner });

variants!(BrepRoot {
    0 => Sheet { shells },
    1 => Solid { outer_shell, void_shells },
});

variants!(EdgeCurve {
    0 => Line,
    1 => Degenerate,
    2 => Circle { frame, radius },
    3 => Nurbs { degree, control_points, weights, knots, multiplicities },
});

variants!(UvTrim {
    0 => Line { start, end },
    1 => CircularArc { center, radius, start_angle, end_angle },
});

variants!(Surface {
    0 => Plane { frame },
    1 => Cylinder { frame, radius },
    2 => Cone { frame, reference_radius, slope },
    3 => Sphere { frame, radius },
    4 => Torus { frame, major_radius, minor_radius },
    5 => Nurbs {
        u_degree, v_degree, u_count, v_count, control_points, weights,
        u_knots, u_multiplicities, v_knots, v_multiplicities
    },
});

variants!(BoundedCurve {
    0 => Polycurve { segments },
    1 => CircularArc { frame, radius, start_angle, sweep_angle },
    2 => EllipticalArc { frame, semi_axis_x, semi_axis_y, start_angle, sweep_angle },
    3 => Nurbs { degree, control_points, weights, knots, multiplicities, domain },
    4 => Gradient(curve),
});

variants!(CurveSegment3 {
    0 => Line { start, end },
    1 => CircularArc { start, mid, end },
});

variants!(CurveSegment2 {
    0 => Line { start, end },
    1 => CircularArc { start, mid, end },
});

variants!(AlignmentSegmentKind {
    0 => Line,
    1 => GradeLine { grade },
    2 => Circular { radius, turn_sign },
    3 => VerticalCircular { radius, turn_sign },
    4 => Clothoid { start_curvature, end_curvature },
    5 => Parabolic { start_grade, grade_rate },
});
