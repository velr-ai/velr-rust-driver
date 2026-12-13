use std::collections::BTreeSet;

use serde_json::{value::RawValue, Value};
use velr_types::{
    decode_property_value, encode_property_value, property_value_to_json_text,
    storage_value_to_json_text, AffineTransform3Value, CadGeometryValue, DecodeError, EncodeError,
    ListValue, PropertyValue, StorageValue, StorageValueRef,
};

// These fixtures are written as independent inputs for the public v1 schema.
// Comparing JSON values leaves object key order and whitespace unconstrained.
const GEOMETRY_FIXTURES: &str = include_str!("fixtures/cad-geometry-v1.json");
// These bytes capture the v1 property layout for the paired JSON records.
// Keep existing records fixed when adding coverage for a new shape.
const NATIVE_FIXTURES: &str = include_str!("fixtures/cad-property-v1.hex");
const AFFINE_FIXTURE: &str = r#"{
    "version": 1,
    "kind": "affine_transform3",
    "value": {"matrix": [[2.0, 0.125, 0.0, 7.0], [0.0, 3.0, 0.0, -0.0], [0.0, 0.0, -4.0, 0.43466662183008076]]}
}"#;

fn assert_storage_and_json(value: PropertyValue, blob: &[u8], expected: &Value, label: &str) {
    let stored = encode_property_value(&value).expect("a fixture should encode as a property");
    let frozen = StorageValueRef::Blob(blob);
    assert_eq!(stored.as_ref(), frozen, "{label}: native CAD BLOB bytes");
    let recovered = decode_property_value(frozen).expect("read frozen native CAD property");
    assert_eq!(recovered, value, "{label}: typed property readback");

    let query_json =
        storage_value_to_json_text(frozen).expect("render frozen native value as JSON");
    let property_json =
        property_value_to_json_text(&recovered).expect("render typed value as JSON");
    assert_eq!(query_json, property_json, "{label}: two JSON render paths");
    let emitted: Value = serde_json::from_str(&query_json).expect("rendered JSON");
    assert_eq!(&emitted, expected, "{label}: stable JSON schema and values");
}

#[test]
fn cad_geometry_v1_json_and_native_fixtures_round_trip() {
    let fixtures: Vec<&RawValue> = serde_json::from_str(GEOMETRY_FIXTURES).expect("fixture table");
    let native_lines: Vec<_> = NATIVE_FIXTURES.lines().collect();
    let native_fixtures: Vec<_> = native_lines.split(|line| line.is_empty()).collect();
    assert_eq!(
        native_fixtures.len(),
        fixtures.len(),
        "paired fixture counts"
    );

    let mut kinds = BTreeSet::new();
    for (index, (fixture, native)) in fixtures.iter().zip(native_fixtures).enumerate() {
        let (name, hex) = native.split_first().expect("named binary fixture");
        let name = name.strip_prefix("# ").expect("binary fixture name");
        let label = format!("fixture {index} ({name})");
        let blob: Vec<_> = hex
            .iter()
            .flat_map(|line| line.split_ascii_whitespace())
            .map(|pair| u8::from_str_radix(pair, 16).expect("fixture byte in hex"))
            .collect();
        let expected: Value = serde_json::from_str(fixture.get()).expect("fixture JSON");
        let value = CadGeometryValue::from_json_str(fixture.get())
            .unwrap_or_else(|error| panic!("geometry fixture {index} did not decode: {error}"));
        let kind = value.kind_name();
        assert_eq!(expected["kind"], kind, "{label}: JSON discriminator");
        assert_eq!(
            name.split_ascii_whitespace().next(),
            Some(kind),
            "{label}: native fixture kind"
        );
        kinds.insert(kind);

        let json = value.to_json_string().expect("public JSON encoder");
        let decoded = CadGeometryValue::from_json_str(&json).expect("public JSON decoder");
        assert_eq!(decoded, value, "{label}: typed JSON readback");
        let emitted: Value = serde_json::from_str(&json).expect("encoded JSON");
        assert_eq!(emitted, expected, "{label}: direct versioned JSON");
        assert_storage_and_json(value.into(), &blob, &expected, &label);
    }

    assert_eq!(
        kinds,
        BTreeSet::from([
            "bounded_curve",
            "brep",
            "indexed_mesh",
            "profile_extrusion",
            "sectioned_sweep",
            "surface",
        ])
    );
}

#[test]
fn affine_transform_json_v1_preserves_row_order_and_native_kind() {
    let expected: Value = serde_json::from_str(AFFINE_FIXTURE).expect("affine fixture");
    let value = AffineTransform3Value::from_json_str(AFFINE_FIXTURE).expect("read affine JSON");
    let expected_matrix = [
        [2.0, 0.125, 0.0, 7.0],
        [0.0, 3.0, 0.0, -0.0],
        [0.0, 0.0, -4.0, 0.434_666_621_830_080_76],
    ];
    assert_eq!(value.matrix(), &expected_matrix);
    assert_eq!(value.matrix()[1][3].to_bits(), (-0.0_f64).to_bits());
    let json = value.to_json_string().expect("write affine JSON");
    let restored = AffineTransform3Value::from_json_str(&json).expect("read affine JSON again");
    assert_eq!(restored, value);
    assert_eq!(restored.matrix()[1][3].to_bits(), (-0.0_f64).to_bits());
    let v1_blob: Vec<u8> = [0x24, 1]
        .into_iter()
        .chain(
            expected_matrix
                .into_iter()
                .flatten()
                .flat_map(f64::to_le_bytes),
        )
        .collect();
    assert_eq!(restored.encode_blob().expect("encode affine BLOB"), v1_blob);
    let emitted: Value = serde_json::from_str(&json).expect("encoded affine JSON");
    assert_eq!(emitted, expected);
    assert_storage_and_json(value.into(), &v1_blob, &expected, "affine_transform3");
}

#[test]
fn version_one_mesh_blob_renders_as_current_geometry_json() {
    // Independent v1 layout: CAD tag, version, mesh discriminator, then
    // positions, triangle-face discriminator and the indexed face array.
    let mut blob = vec![0x23, 1, 0];
    blob.extend_from_slice(&3_u32.to_le_bytes());
    let flattened_xyz: [f64; 9] = [
        0.0,
        0.0,
        -0.0,
        1.0,
        0.0,
        0.0,
        0.0,
        0.434_666_621_830_080_76,
        0.0,
    ];
    for coordinate in flattened_xyz {
        blob.extend_from_slice(&coordinate.to_le_bytes());
    }
    blob.push(0);
    for count_or_index in [1_u32, 0, 1, 2] {
        blob.extend_from_slice(&count_or_index.to_le_bytes());
    }

    let stored = StorageValueRef::Blob(&blob);
    let PropertyValue::CadGeometry(geometry) =
        decode_property_value(stored).expect("read version 1 mesh")
    else {
        panic!("expected typed CAD property");
    };
    let CadGeometryValue::IndexedMesh(mesh) = geometry.as_ref() else {
        panic!("expected indexed CAD mesh");
    };
    assert_eq!(mesh.positions[0][2].to_bits(), (-0.0_f64).to_bits());
    assert_eq!(mesh.positions[2][1].to_bits(), flattened_xyz[7].to_bits());

    let json = storage_value_to_json_text(stored).expect("render version 1 CAD BLOB as JSON");
    let fixtures: Vec<Value> = serde_json::from_str(GEOMETRY_FIXTURES).expect("fixture table");
    let emitted: Value = serde_json::from_str(&json).expect("rendered mesh JSON");
    assert_eq!(emitted, fixtures[0]);
    let restored = CadGeometryValue::from_json_str(&json).expect("read the rendered JSON");
    assert_eq!(restored.encode_blob().expect("encode mesh"), blob);
}

#[test]
fn json_text_and_generic_json_are_not_native_cad_properties() {
    let fixtures: Vec<&RawValue> = serde_json::from_str(GEOMETRY_FIXTURES).expect("fixture table");
    let cad = CadGeometryValue::from_json_str(fixtures[0].get()).expect("read CAD fixture");
    let json = cad.to_json_string().expect("write CAD JSON");
    let text_property = PropertyValue::String(json.clone());
    let text = encode_property_value(&text_property).expect("store as text");
    assert_eq!(text, StorageValue::Text(json.clone()));
    assert_eq!(decode_property_value(text.as_ref()).unwrap(), text_property);
    assert_eq!(
        storage_value_to_json_text(text.as_ref()).unwrap(),
        serde_json::to_string(&json).unwrap()
    );

    let mut generic_json = vec![0x03];
    generic_json.extend_from_slice(json.as_bytes());
    let generic = StorageValueRef::Blob(&generic_json);
    assert_eq!(storage_value_to_json_text(generic).unwrap(), json);
    assert!(matches!(
        decode_property_value(generic),
        Err(DecodeError::UnexpectedTag { actual: 0x03, .. })
    ));

    let list = PropertyValue::List(ListValue::Generic(vec![cad.into()]));
    assert_eq!(
        property_value_to_json_text(&list).unwrap(),
        format!("[{json}]")
    );
    assert!(matches!(
        encode_property_value(&list),
        Err(EncodeError::InvalidList(_))
    ));
}

#[test]
fn rejects_malformed_or_unsupported_cad_json() {
    let fixtures: Vec<Value> = serde_json::from_str(GEOMETRY_FIXTURES).expect("fixture table");
    let triangle = &fixtures[0];

    let mutate = |key: &str, replacement: Value| {
        let mut fixture = triangle.clone();
        fixture[key] = replacement;
        fixture
    };
    let unsupported_version = mutate("version", Value::from(2));
    assert!(matches!(
        CadGeometryValue::from_json_str(&unsupported_version.to_string()),
        Err(DecodeError::NonCanonical(_))
    ));

    let unknown_kind = mutate("kind", Value::from("unknown_geometry"));
    let unknown_key = mutate("metadata", Value::Bool(true));
    let bad_vertex = mutate(
        "value",
        serde_json::json!({
            "positions": [[0.0, 0.0, 0.0], [1.0, 0.0, 0.0], [0.0, 1.0, 0.0]],
            "faces": {"kind": "triangles", "faces": [[0, 1, 3]]}
        }),
    );
    for (label, malformed) in [
        ("unknown kind", unknown_kind),
        ("unknown envelope field", unknown_key),
        ("out-of-range vertex", bad_vertex),
    ] {
        assert!(
            CadGeometryValue::from_json_str(&malformed.to_string()).is_err(),
            "accepted {label}"
        );
    }

    for (label, malformed) in [
        ("missing version", r#"{"kind":"indexed_mesh","value":{}}"#),
        (
            "duplicate discriminator",
            r#"{"version":1,"kind":"indexed_mesh","kind":"brep","value":{}}"#,
        ),
        (
            "unknown segment field",
            r#"{
            "version":1, "kind":"bounded_curve",
            "value":{"kind":"polycurve","segments":[
                {"kind":"line","start":[0.0,0.0,0.0],"end":[1.0,0.0,0.0],"radius":1.0}
            ]}
        }"#,
        ),
        (
            "nonfinite coordinate",
            r#"{
            "version":1, "kind":"bounded_curve",
            "value":{"kind":"polycurve","segments":[
                {"kind":"line","start":[0.0,0.0,0.0],"end":[1e400,0.0,0.0]}
            ]}
        }"#,
        ),
    ] {
        assert!(
            CadGeometryValue::from_json_str(malformed).is_err(),
            "accepted {label}"
        );
    }

    let singular = r#"{"version":1,"kind":"affine_transform3","value":{
        "matrix":[[1.0,0.0,0.0,0.0],[0.0,2.0,0.0,0.0],[0.0,0.0,0.0,1.0]]
    }}"#;
    assert!(AffineTransform3Value::from_json_str(singular).is_err());
    assert!(AffineTransform3Value::from_json_str(&triangle.to_string()).is_err());
    assert!(CadGeometryValue::from_json_str(AFFINE_FIXTURE).is_err());
}
