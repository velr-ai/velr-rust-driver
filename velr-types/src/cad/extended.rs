use super::{
    check, domain, finite, nurbs_grid, nurbs_knots, positive, EncodeError, Frame3, Surface, Xy, Xyz,
};
use serde::{Deserialize, Serialize};

/// A finite curve in model space. Arc angles are in radians, and polycurve
/// segments traverse in their declared order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BoundedCurve {
    Polycurve {
        segments: Vec<CurveSegment3>,
    },
    CircularArc {
        frame: Frame3,
        radius: f64,
        start_angle: f64,
        sweep_angle: f64,
    },
    /// The semi-axes follow the frame's X and Y directions, respectively.
    EllipticalArc {
        frame: Frame3,
        semi_axis_x: f64,
        semi_axis_y: f64,
        start_angle: f64,
        sweep_angle: f64,
    },
    /// Distinct knots with multiplicities and a bounded parameter domain.
    Nurbs {
        degree: u32,
        control_points: Vec<Xyz>,
        weights: Vec<f64>,
        knots: Vec<f64>,
        multiplicities: Vec<u32>,
        domain: [f64; 2],
    },
    /// A civil alignment with independent horizontal and vertical pieces.
    Gradient(GradientCurve),
}

impl BoundedCurve {
    /// Checks the finite curve representation and its declared bounds.
    pub fn validate(&self) -> Result<(), EncodeError> {
        match self {
            Self::Polycurve { segments } => {
                check(!segments.is_empty(), "CAD polycurve needs a segment")?;
                let mut end = None;
                for segment in segments {
                    let (start, mid, next) = segment.points();
                    validate_segment(start, mid, next)?;
                    check(
                        end.is_none_or(|end| end == start),
                        "CAD polycurve segments are disconnected",
                    )?;
                    end = Some(next);
                }
                Ok(())
            }
            Self::CircularArc {
                frame,
                radius,
                start_angle,
                sweep_angle,
            } => {
                positive(*radius)?;
                validate_conic(frame, *start_angle, *sweep_angle)
            }
            Self::EllipticalArc {
                frame,
                semi_axis_x,
                semi_axis_y,
                start_angle,
                sweep_angle,
            } => {
                positive(*semi_axis_x)?;
                positive(*semi_axis_y)?;
                validate_conic(frame, *start_angle, *sweep_angle)
            }
            Self::Nurbs {
                degree,
                control_points,
                weights,
                knots,
                multiplicities,
                domain: limits,
            } => {
                nurbs_grid(control_points, weights)?;
                nurbs_knots(*degree, control_points.len(), knots, multiplicities)?;
                validate_nurbs_domain(
                    *limits,
                    *degree,
                    control_points.len(),
                    knots,
                    multiplicities,
                )
            }
            Self::Gradient(curve) => curve.validate(),
        }
    }
}

fn validate_conic(frame: &Frame3, start: f64, sweep: f64) -> Result<(), EncodeError> {
    frame.validate()?;
    finite(&[start, sweep])?;
    check(
        sweep != 0.0 && sweep.abs() <= std::f64::consts::TAU,
        "CAD conic sweep must be nonzero and at most one revolution",
    )
}

/// A line or a circular arc through its start, intermediate and end points.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CurveSegment3 {
    Line { start: Xyz, end: Xyz },
    CircularArc { start: Xyz, mid: Xyz, end: Xyz },
}

impl CurveSegment3 {
    fn points(&self) -> (Xyz, Option<Xyz>, Xyz) {
        match *self {
            Self::Line { start, end } => (start, None, end),
            Self::CircularArc { start, mid, end } => (start, Some(mid), end),
        }
    }
}

/// A directed 2D segment in a section profile's local XY plane.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CurveSegment2 {
    Line { start: Xy, end: Xy },
    CircularArc { start: Xy, mid: Xy, end: Xy },
}

impl CurveSegment2 {
    fn points(&self) -> (Xy, Option<Xy>, Xy) {
        match *self {
            Self::Line { start, end } => (start, None, end),
            Self::CircularArc { start, mid, end } => (start, Some(mid), end),
        }
    }
}

fn validate_segment<const D: usize>(
    start: [f64; D],
    mid: Option<[f64; D]>,
    end: [f64; D],
) -> Result<(), EncodeError> {
    finite(&start)?;
    finite(&end)?;
    check(start != end, "CAD segment has coincident endpoints")?;
    if let Some(mid) = mid {
        finite(&mid)?;
        let a = segment_direction(start, mid)?;
        let b = segment_direction(start, end)?;
        check(
            (0..D).any(|i| (i + 1..D).any(|j| a[i] * b[j] != a[j] * b[i])),
            "CAD circular arc has collinear points",
        )?;
    }
    Ok(())
}

fn segment_direction<const D: usize>(
    start: [f64; D],
    end: [f64; D],
) -> Result<[f64; D], EncodeError> {
    let displacement: [f64; D] = std::array::from_fn(|i| end[i] - start[i]);
    let scale = displacement.iter().fold(0.0_f64, |max, x| max.max(x.abs()));
    positive(scale)?;
    Ok(displacement.map(|coordinate| coordinate / scale))
}

/// A civil alignment where both component curves use horizontal station.
/// Its ordered segment definitions carry authored positions and directions.
/// Geometric continuity is checked by the consuming kernel at its tolerance.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GradientCurve {
    pub horizontal_segments: Vec<AlignmentSegment>,
    pub vertical_segments: Vec<AlignmentSegment>,
}

impl GradientCurve {
    fn validate(&self) -> Result<(), EncodeError> {
        validate_alignment_segments(&self.horizontal_segments, false)?;
        validate_alignment_segments(&self.vertical_segments, true)
    }
}

/// One component of a civil alignment. Horizontal start points use model XY.
/// Vertical start points are (horizontal station, elevation). Directions are
/// unit vectors in the respective 2D plane, and length is a station span.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlignmentSegment {
    pub start_station: f64,
    pub length: f64,
    pub start_point: Xy,
    pub direction: Xy,
    pub kind: AlignmentSegmentKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AlignmentSegmentKind {
    Line,
    GradeLine {
        grade: f64,
    },
    Circular {
        radius: f64,
        turn_sign: f64,
    },
    VerticalCircular {
        radius: f64,
        turn_sign: f64,
    },
    Clothoid {
        start_curvature: f64,
        end_curvature: f64,
    },
    Parabolic {
        start_grade: f64,
        grade_rate: f64,
    },
}

fn validate_alignment_segments(
    segments: &[AlignmentSegment],
    vertical: bool,
) -> Result<(), EncodeError> {
    check(
        !segments.is_empty(),
        "CAD alignment needs horizontal and vertical segments",
    )?;
    let mut previous_station = None;
    for segment in segments {
        finite(&[
            segment.start_station,
            segment.start_station + segment.length,
        ])?;
        positive(segment.length)?;
        finite(&segment.start_point)?;
        finite(&segment.direction)?;
        let [x, y] = segment.direction;
        check(
            (x * x + y * y - 1.0).abs() <= 1.0e-10,
            "CAD alignment direction must have unit length",
        )?;
        check(
            previous_station.is_none_or(|station| station < segment.start_station),
            "CAD alignment segments must be ordered by increasing station",
        )?;
        let kind_is_vertical = matches!(
            segment.kind,
            AlignmentSegmentKind::GradeLine { .. }
                | AlignmentSegmentKind::VerticalCircular { .. }
                | AlignmentSegmentKind::Parabolic { .. }
        );
        check(
            kind_is_vertical == vertical,
            "CAD alignment segment belongs to the other component",
        )?;
        match segment.kind {
            AlignmentSegmentKind::Line => {}
            AlignmentSegmentKind::GradeLine { grade } => finite(&[grade])?,
            AlignmentSegmentKind::Circular { radius, turn_sign }
            | AlignmentSegmentKind::VerticalCircular { radius, turn_sign } => {
                positive(radius)?;
                check(
                    turn_sign == -1.0 || turn_sign == 1.0,
                    "CAD alignment turn sign must be -1 or 1",
                )?;
            }
            AlignmentSegmentKind::Clothoid {
                start_curvature,
                end_curvature,
            } => {
                finite(&[start_curvature, end_curvature])?;
            }
            AlignmentSegmentKind::Parabolic {
                start_grade,
                grade_rate,
            } => {
                finite(&[start_grade, grade_rate])?;
            }
        }
        previous_station = Some(segment.start_station);
    }
    Ok(())
}

/// A standalone bounded surface with an explicit rectangular parameter range.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StandaloneSurface {
    pub surface: Surface,
    pub u_domain: [f64; 2],
    pub v_domain: [f64; 2],
    /// Whether the surface uses the natural orientation of its parameterization.
    pub same_sense: bool,
}

impl StandaloneSurface {
    /// Checks the supporting surface and that its finite parameter range is valid.
    pub fn validate(&self) -> Result<(), EncodeError> {
        self.surface.validate()?;
        if let Surface::Nurbs {
            u_degree,
            v_degree,
            u_count,
            v_count,
            u_knots,
            u_multiplicities,
            v_knots,
            v_multiplicities,
            ..
        } = &self.surface
        {
            validate_nurbs_domain(
                self.u_domain,
                *u_degree,
                *u_count as usize,
                u_knots,
                u_multiplicities,
            )?;
            validate_nurbs_domain(
                self.v_domain,
                *v_degree,
                *v_count as usize,
                v_knots,
                v_multiplicities,
            )
        } else {
            domain(self.u_domain)?;
            domain(self.v_domain)
        }
    }
}

fn validate_nurbs_domain(
    limits: [f64; 2],
    degree: u32,
    count: usize,
    knots: &[f64],
    multiplicities: &[u32],
) -> Result<(), EncodeError> {
    domain(limits)?;
    let expanded_knot = |index: usize| {
        let mut next = 0;
        knots
            .iter()
            .zip(multiplicities)
            .find_map(|(&knot, &multiplicity)| {
                next += multiplicity as usize;
                (next > index).then_some(knot)
            })
    };
    let allowed = expanded_knot(degree as usize).zip(expanded_knot(count));
    check(
        allowed.is_some_and(|(start, end)| start <= limits[0] && limits[1] <= end),
        "CAD NURBS domain is outside its knot span",
    )
}

/// An editable sweep through ordered planar cross-sections along a bounded
/// directrix. Sections carry the local ingredients for kernel reconstruction.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SectionedSweep {
    pub directrix: BoundedCurve,
    pub sections: Vec<SweepSection>,
}

impl SectionedSweep {
    /// Checks the curve and the ordered, closed cross-section definitions.
    pub fn validate(&self) -> Result<(), EncodeError> {
        self.directrix.validate()?;
        check(
            self.sections.len() >= 2,
            "CAD sweep needs at least two sections",
        )?;

        let mut previous_station = None;
        for section in &self.sections {
            finite(&[
                section.station,
                section.offset_lateral,
                section.offset_vertical,
            ])?;
            check(
                previous_station.is_none_or(|station| station < section.station),
                "CAD sweep sections must be ordered by increasing station",
            )?;
            Frame3 {
                origin: [0.0; 3],
                x_axis: section.profile_x,
                y_axis: section.profile_y,
            }
            .validate()?;
            section.profile.validate()?;
            previous_station = Some(section.station);
        }
        Ok(())
    }
}

/// One planar profile located on the directrix. The axes are expressed in the
/// local forward/lateral/normal path basis. Forward is the unit tangent,
/// lateral is model Z crossed with forward and normalized, and normal is
/// forward crossed with lateral. Offsets are along lateral and normal.
/// Stations are measured from the start by arc length, except gradient
/// curves use their authored horizontal station.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SweepSection {
    pub station: f64,
    pub offset_lateral: f64,
    pub offset_vertical: f64,
    pub profile_x: Xyz,
    pub profile_y: Xyz,
    pub profile: CurveProfile2,
}

/// A planar section with one exterior and zero or more interior rings. Rings
/// explicitly close by sharing the first start and last end points.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CurveProfile2 {
    pub outer: Vec<CurveSegment2>,
    pub holes: Vec<Vec<CurveSegment2>>,
}

impl CurveProfile2 {
    /// Checks traversal, closure and supported 2D segments.
    pub fn validate(&self) -> Result<(), EncodeError> {
        for ring in std::iter::once(&self.outer).chain(&self.holes) {
            let Some(first) = ring.first() else {
                return check(false, "CAD profile ring needs at least two segments");
            };
            check(
                ring.len() >= 3
                    || (ring.len() == 2
                        && ring
                            .iter()
                            .any(|segment| matches!(segment, CurveSegment2::CircularArc { .. }))),
                "CAD profile ring needs at least three lines or two segments with an arc",
            )?;
            let first = first.points().0;
            let mut end = first;
            for segment in ring {
                let (start, mid, next) = segment.points();
                check(start == end, "CAD profile ring segments are disconnected")?;
                validate_segment(start, mid, next)?;
                end = next;
            }
            check(end == first, "CAD profile ring does not close")?;
        }
        Ok(())
    }
}
