use super::*;
use crate::{
    decode_property_value, encode_property_value, property_value_to_json_text, PropertyValue,
};

const TRIANGLE_JSON: &str = concat!(
    r#"{"version":1,"kind":"indexed_mesh","value":{"positions":"#,
    r#"[[0.0,0.0,-0.0],[1.0,0.0,0.0],[0.0,0.43466662183008076,0.0]],"#,
    r#""faces":{"kind":"triangles","faces":[[0,1,2]]}}}"#
);
const AFFINE_JSON: &str = concat!(
    r#"{"version":1,"kind":"affine_transform3","value":{"matrix":"#,
    r#"[[2.0,0.0,0.0,1.0],[0.0,3.0,0.0,-0.0],[0.0,0.0,-4.0,0.43466662183008076]]}}"#
);

fn assert_geometry_round_trip(value: CadGeometryValue) {
    let binary = value.encode_blob().unwrap();
    let json = value.to_json_string().unwrap();
    assert_eq!(CadGeometryValue::decode_blob(&binary).unwrap(), value);
    assert_eq!(CadGeometryValue::from_json_str(&json).unwrap(), value);
    let property = PropertyValue::from(value);
    let stored = encode_property_value(&property).unwrap();
    assert_eq!(decode_property_value(stored.as_ref()).unwrap(), property);
    assert_eq!(property_value_to_json_text(&property).unwrap(), json);
}

#[test]
fn triangle_json_and_binary_preserve_coordinate_bits() {
    let value = CadGeometryValue::from_json_str(TRIANGLE_JSON).unwrap();
    assert_eq!(value.to_json_string().unwrap(), TRIANGLE_JSON);
    let blob = value.encode_blob().unwrap();
    assert_eq!(&blob[..7], &[crate::tag::CAD_GEOMETRY, 1, 0, 3, 0, 0, 0]);
    assert_eq!(&blob[23..31], &(-0.0f64).to_le_bytes());
    assert_eq!(&blob[63..71], &(0.434_666_621_830_080_76_f64).to_le_bytes());
    let CadGeometryValue::IndexedMesh(mesh) = CadGeometryValue::decode_blob(&blob).unwrap() else {
        panic!("expected mesh");
    };
    assert_eq!(mesh.positions[0][2].to_bits(), (-0.0f64).to_bits());
    assert_eq!(
        mesh.positions[2][1].to_bits(),
        0.434_666_621_830_080_76_f64.to_bits()
    );
    assert_geometry_round_trip(value);
}

#[test]
fn polygon_mesh_keeps_void_rings() {
    let positions = vec![
        [0.0, 0.0, 0.0],
        [4.0, 0.0, 0.0],
        [4.0, 4.0, 0.0],
        [0.0, 4.0, 0.0],
        [1.0, 1.0, 0.0],
        [1.0, 2.0, 0.0],
        [2.0, 2.0, 0.0],
        [2.0, 1.0, 0.0],
    ];
    let mesh = IndexedMesh::new(
        positions,
        MeshFaces::Polygons(vec![PolygonFace {
            outer: vec![0, 1, 2, 3],
            holes: vec![vec![4, 5, 6, 7]],
        }]),
    )
    .unwrap();
    assert_geometry_round_trip(CadGeometryValue::IndexedMesh(mesh));
}

#[test]
fn affine_json_and_binary_are_versioned_and_checked() {
    let affine = AffineTransform3Value::from_json_str(AFFINE_JSON).unwrap();
    assert_eq!(affine.to_json_string().unwrap(), AFFINE_JSON);
    let blob = affine.encode_blob().unwrap();
    assert_eq!(&blob[..2], &[crate::tag::AFFINE_TRANSFORM3, 1]);
    let restored = AffineTransform3Value::decode_blob(&blob).unwrap();
    assert_eq!(restored, affine);
    assert_eq!(restored.matrix()[1][3].to_bits(), (-0.0f64).to_bits());
    let property = PropertyValue::from(affine);
    let stored = encode_property_value(&property).unwrap();
    assert_eq!(decode_property_value(stored.as_ref()).unwrap(), property);
    assert_eq!(property_value_to_json_text(&property).unwrap(), AFFINE_JSON);
    assert!(AffineTransform3Value::new([[0.0; 4]; 3]).is_err());
    assert!(AffineTransform3Value::from_json_str(
        &AFFINE_JSON.replace("\"version\":1", "\"version\":2")
    )
    .is_err());
    assert!(AffineTransform3Value::decode_blob(&blob[..blob.len() - 1]).is_err());
}

fn world_frame() -> Frame3 {
    Frame3 {
        origin: [0.0, 0.0, 0.0],
        x_axis: [1.0, 0.0, 0.0],
        y_axis: [0.0, 1.0, 0.0],
    }
}

#[test]
fn extrusion_keeps_profile_holes_and_displacement() {
    let extrusion = ProfileExtrusion {
        frame: world_frame(),
        profile: Profile2 {
            outer: vec![[0.0, 0.0], [4.0, 0.0], [4.0, 4.0], [0.0, 4.0]],
            holes: vec![vec![[1.0, 1.0], [1.0, 2.0], [2.0, 2.0], [2.0, 1.0]]],
        },
        vector: [0.25, 0.0, 2.0],
    };
    assert_geometry_round_trip(CadGeometryValue::ProfileExtrusion(extrusion));
}

fn circular_sheet() -> Brep {
    Brep {
        vertices: vec![BrepVertex {
            point: [1.0, 0.0, 0.0],
            tolerance: 1.0e-9,
        }],
        edges: vec![BrepEdge {
            start: 0,
            end: 0,
            curve: EdgeCurve::Circle {
                frame: world_frame(),
                radius: 1.0,
            },
            domain: [0.0, std::f64::consts::TAU],
        }],
        coedges: vec![BrepCoedge {
            edge: 0,
            reversed: false,
            trim: UvTrim::CircularArc {
                center: [0.0, 0.0],
                radius: 1.0,
                start_angle: 0.0,
                end_angle: std::f64::consts::TAU,
            },
        }],
        loops: vec![BrepLoop {
            kind: BrepLoopKind::Outer,
            coedges: vec![0],
        }],
        faces: vec![BrepFace {
            surface: Surface::Plane {
                frame: world_frame(),
            },
            u_domain: [-1.0, 1.0],
            v_domain: [-1.0, 1.0],
            same_sense: true,
            loops: vec![0],
        }],
        shells: vec![BrepShell { faces: vec![0] }],
        root: BrepRoot::Sheet { shells: vec![0] },
    }
}

#[test]
fn brep_preserves_analytic_curve_surface_trim_and_shell() {
    let sheet = circular_sheet();
    assert_geometry_round_trip(CadGeometryValue::Brep(sheet));
}

#[test]
fn rejects_brep_with_out_of_range_shared_edge() {
    let mut sheet = circular_sheet();
    sheet.coedges[0].edge = 1;
    let value = CadGeometryValue::Brep(sheet);
    assert!(value.encode_blob().is_err());
    assert!(value.to_json_string().is_err());
}

#[test]
fn rejects_malformed_binary_and_json_before_exposing_values() {
    let value = CadGeometryValue::from_json_str(TRIANGLE_JSON).unwrap();
    let binary = value.encode_blob().unwrap();
    for length in 0..binary.len() {
        assert!(CadGeometryValue::decode_blob(&binary[..length]).is_err());
    }
    let mut oversized = binary.clone();
    oversized[3..7].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(CadGeometryValue::decode_blob(&oversized).is_err());
    let mut invalid_reference = binary.clone();
    invalid_reference[binary.len() - 4..].copy_from_slice(&3_u32.to_le_bytes());
    assert!(CadGeometryValue::decode_blob(&invalid_reference).is_err());
    let mut trailing = binary;
    trailing.push(0);
    assert!(CadGeometryValue::decode_blob(&trailing).is_err());
    for corrupt in [
        TRIANGLE_JSON.replace("\"version\":1", "\"version\":2"),
        TRIANGLE_JSON.replace("[0,1,2]", "[0,1,3]"),
        TRIANGLE_JSON.replace("\"indexed_mesh\"", "\"mesh\""),
        TRIANGLE_JSON.replace("\"positions\":", "\"excess\":true,\"positions\":"),
        TRIANGLE_JSON.replace("0.43466662183008076", "1e400"),
    ] {
        assert!(
            CadGeometryValue::from_json_str(&corrupt).is_err(),
            "{corrupt}"
        );
    }
}

#[test]
fn brep_preserves_rational_curve_and_tensor_product_surface() {
    let mut brep = circular_sheet();
    brep.edges[0].domain = [0.0, 4.0];
    brep.edges[0].curve = EdgeCurve::Nurbs {
        degree: 2,
        control_points: vec![
            [1.0, 0.0, 0.0],
            [1.0, 1.0, 0.0],
            [0.0, 1.0, 0.0],
            [-1.0, 1.0, 0.0],
            [-1.0, 0.0, 0.0],
            [-1.0, -1.0, 0.0],
            [0.0, -1.0, 0.0],
            [1.0, -1.0, 0.0],
            [1.0, 0.0, 0.0],
        ],
        weights: (0..9)
            .map(|index| {
                if index % 2 == 0 {
                    1.0
                } else {
                    std::f64::consts::FRAC_1_SQRT_2
                }
            })
            .collect(),
        knots: vec![0.0, 1.0, 2.0, 3.0, 4.0],
        multiplicities: vec![3, 2, 2, 2, 3],
    };
    brep.faces[0].surface = Surface::Nurbs {
        u_degree: 1,
        v_degree: 1,
        u_count: 2,
        v_count: 2,
        control_points: vec![
            [-1.0, -1.0, 0.0],
            [-1.0, 1.0, 0.0],
            [1.0, -1.0, 0.0],
            [1.0, 1.0, 0.0],
        ],
        weights: vec![1.0; 4],
        u_knots: vec![-1.0, 1.0],
        v_knots: vec![-1.0, 1.0],
        u_multiplicities: vec![2, 2],
        v_multiplicities: vec![2, 2],
    };
    assert_geometry_round_trip(CadGeometryValue::Brep(brep));
}

#[test]
fn direct_payload_json_cannot_skip_geometry_validation() {
    let mut brep = circular_sheet();
    brep.coedges[0].edge = 1;
    let payload = serde_json::to_string(&brep).unwrap();
    assert!(serde_json::from_str::<Brep>(&payload).is_err());
}

#[test]
fn bounded_curve_layout_and_json_discriminators_are_stable() {
    let curve = CadGeometryValue::BoundedCurve(BoundedCurve::Polycurve {
        segments: vec![CurveSegment3::Line {
            start: [0.0, 0.0, 0.0],
            end: [1.0, 0.0, 0.0],
        }],
    });
    let stable_json = concat!(
        r#"{"version":1,"kind":"bounded_curve","value":{"kind":"polycurve","segments":"#,
        r#"[{"kind":"line","start":[0.0,0.0,0.0],"end":[1.0,0.0,0.0]}]}}"#
    );
    let stable_blob: Vec<u8> = [crate::tag::CAD_GEOMETRY, 1, 3, 0, 1, 0, 0, 0, 0]
        .into_iter()
        .chain(
            [0.0_f64, 0.0, 0.0, 1.0, 0.0, 0.0]
                .into_iter()
                .flat_map(f64::to_le_bytes),
        )
        .collect();
    assert_eq!(curve.to_json_string().unwrap(), stable_json);
    assert_eq!(curve.encode_blob().unwrap(), stable_blob);
    assert_geometry_round_trip(curve);

    for curve in [
        BoundedCurve::CircularArc {
            frame: world_frame(),
            radius: 5.0,
            start_angle: 0.25,
            sweep_angle: -std::f64::consts::TAU,
        },
        BoundedCurve::EllipticalArc {
            frame: world_frame(),
            semi_axis_x: 3.0,
            semi_axis_y: 1.0,
            start_angle: 0.25,
            sweep_angle: std::f64::consts::FRAC_PI_2,
        },
        BoundedCurve::Nurbs {
            degree: 2,
            control_points: vec![[1.0, 0.0, 0.0], [1.0, 1.0, 0.0], [0.0, 1.0, 0.0]],
            weights: vec![1.0, std::f64::consts::FRAC_1_SQRT_2, 1.0],
            knots: vec![0.0, 1.0],
            multiplicities: vec![3, 3],
            domain: [0.1, 0.8],
        },
    ] {
        assert_geometry_round_trip(CadGeometryValue::BoundedCurve(curve));
    }
}

fn rational_surface() -> StandaloneSurface {
    StandaloneSurface {
        surface: Surface::Nurbs {
            u_degree: 1,
            v_degree: 1,
            u_count: 2,
            v_count: 2,
            control_points: vec![
                [0.0, 0.0, 0.0],
                [0.0, 3.0, 0.0],
                [3.0, 0.0, 0.0],
                [3.0, 3.0, 1.0],
            ],
            weights: vec![1.0, 1.0, 1.0, 2.0],
            u_knots: vec![0.0, 4.0],
            u_multiplicities: vec![2, 2],
            v_knots: vec![-1.0, 2.0],
            v_multiplicities: vec![2, 2],
        },
        u_domain: [0.5, 3.5],
        v_domain: [0.0, 1.0],
        same_sense: false,
    }
}

#[test]
fn standalone_surface_preserves_independent_domains_and_sense() {
    let surface = CadGeometryValue::Surface(rational_surface());
    assert_eq!(
        &surface.encode_blob().unwrap()[..4],
        &[crate::tag::CAD_GEOMETRY, 1, 4, 5]
    );
    assert!(surface
        .to_json_string()
        .unwrap()
        .starts_with(r#"{"version":1,"kind":"surface","value":{"surface":{"kind":"nurbs","#,));
    assert_geometry_round_trip(surface);
}

fn sectioned_sweep() -> SectionedSweep {
    let profile = CurveProfile2 {
        outer: vec![
            CurveSegment2::CircularArc {
                start: [-2.0, 0.0],
                mid: [0.0, 2.0],
                end: [2.0, 0.0],
            },
            CurveSegment2::CircularArc {
                start: [2.0, 0.0],
                mid: [0.0, -2.0],
                end: [-2.0, 0.0],
            },
        ],
        holes: vec![vec![
            CurveSegment2::Line {
                start: [-1.0, 0.0],
                end: [0.0, -1.0],
            },
            CurveSegment2::Line {
                start: [0.0, -1.0],
                end: [0.0, 1.0],
            },
            CurveSegment2::Line {
                start: [0.0, 1.0],
                end: [-1.0, 0.0],
            },
        ]],
    };
    let section = |station| SweepSection {
        station,
        offset_lateral: 0.125,
        offset_vertical: -0.5,
        profile_x: [0.0, 1.0, 0.0],
        profile_y: [0.0, 0.0, 1.0],
        profile: profile.clone(),
    };
    SectionedSweep {
        directrix: BoundedCurve::Gradient(GradientCurve {
            horizontal_segments: vec![
                AlignmentSegment {
                    start_station: 0.0,
                    length: 10.0,
                    start_point: [0.0, 0.0],
                    direction: [1.0, 0.0],
                    kind: AlignmentSegmentKind::Line,
                },
                AlignmentSegment {
                    start_station: 10.0,
                    length: 10.0,
                    start_point: [10.001, 0.0],
                    direction: [1.0, 0.0],
                    kind: AlignmentSegmentKind::Clothoid {
                        start_curvature: 0.0,
                        end_curvature: 0.025,
                    },
                },
            ],
            vertical_segments: vec![AlignmentSegment {
                start_station: 0.0,
                length: 20.0,
                start_point: [0.0, 1.0],
                direction: [1.0, 0.0],
                kind: AlignmentSegmentKind::Parabolic {
                    start_grade: 0.0,
                    grade_rate: 0.01,
                },
            }],
        }),
        sections: vec![section(3.0), section(13.0)],
    }
}

#[test]
fn sectioned_sweep_preserves_exact_profiles_and_authored_alignments() {
    let value = CadGeometryValue::SectionedSweep(sectioned_sweep());
    assert_eq!(
        &value.encode_blob().unwrap()[..4],
        &[crate::tag::CAD_GEOMETRY, 1, 5, 4]
    );
    assert!(value.to_json_string().unwrap().starts_with(
        r#"{"version":1,"kind":"sectioned_sweep","value":{"directrix":{"kind":"gradient","#,
    ));
    assert_geometry_round_trip(value);
}

#[test]
fn extended_cad_decoders_check_bounds_and_section_connectivity() {
    let surface = CadGeometryValue::Surface(rational_surface());
    let json = surface.to_json_string().unwrap();
    let outside = json.replace(r#""u_domain":[0.5,3.5]"#, r#""u_domain":[0.5,4.5]"#);
    assert_ne!(outside, json);
    assert!(CadGeometryValue::from_json_str(&outside).is_err());
    let mut surface = surface.encode_blob().unwrap();
    let last = surface.len() - 1;
    surface[last] = 2;
    assert!(CadGeometryValue::decode_blob(&surface).is_err());

    let mut sweep = sectioned_sweep();
    sweep.sections[1].station = sweep.sections[0].station;
    assert!(CadGeometryValue::SectionedSweep(sweep)
        .encode_blob()
        .is_err());

    let mut sweep = sectioned_sweep();
    sweep.sections[0].profile.holes[0].pop();
    assert!(CadGeometryValue::SectionedSweep(sweep)
        .to_json_string()
        .is_err());

    let value = CadGeometryValue::SectionedSweep(sectioned_sweep());
    let mut blob = value.encode_blob().unwrap();
    assert!(CadGeometryValue::decode_blob(&blob[..blob.len() - 1]).is_err());
    blob[3] = 255;
    assert!(CadGeometryValue::decode_blob(&blob).is_err());
    let json = value.to_json_string().unwrap();
    assert!(CadGeometryValue::from_json_str(&json.replace(
        r#""horizontal_segments":"#,
        r#""unknown":true,"horizontal_segments":"#,
    ))
    .is_err());
}

#[test]
fn extended_cad_rejects_collinear_arcs_and_disconnected_paths() {
    let arc = CurveSegment3::CircularArc {
        start: [0.0, 0.0, 0.0],
        mid: [1.0, 1.0, 1.0],
        end: [2.0, 2.0, 2.0],
    };
    let curve = BoundedCurve::Polycurve {
        segments: vec![arc],
    };
    assert!(curve.validate().is_err());

    let segments = vec![
        CurveSegment3::Line {
            start: [0.0, 0.0, 0.0],
            end: [1.0, 0.0, 0.0],
        },
        CurveSegment3::CircularArc {
            start: [1.0, 0.0, 0.0],
            mid: [2.0, 1.0, 0.0],
            end: [1.0, 2.0, 0.0],
        },
    ];
    assert_geometry_round_trip(CadGeometryValue::BoundedCurve(BoundedCurve::Polycurve {
        segments: segments.clone(),
    }));
    let mut disconnected = segments;
    disconnected.swap(0, 1);
    assert!(BoundedCurve::Polycurve {
        segments: disconnected
    }
    .validate()
    .is_err());
}
