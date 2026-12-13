use serde_json::Value;
use velr_types::{
    decode_property_value, encode_property_value, property_value_to_json_text,
    storage_value_to_json_text, DateValue, GeographyValue, GeometryValue, ListValue, PointValue,
    PropertyValue, StorageValue, StorageValueRef, VectorStorage, VectorType, VectorValue,
};

fn assert_projection(value: &PropertyValue, expected: &str) -> StorageValue {
    let storage = encode_property_value(value).expect("encode property");
    let decoded = decode_property_value(storage.as_ref()).expect("decode stored property");
    assert_eq!(&decoded, value);

    let json = property_value_to_json_text(&decoded).expect("render decoded property");
    assert_eq!(
        storage_value_to_json_text(storage.as_ref()).expect("render stored property"),
        json
    );
    assert_eq!(
        serde_json::from_str::<Value>(&json).expect("parse rendered JSON"),
        serde_json::from_str::<Value>(expected).expect("parse expected JSON"),
        "projection of {value:?}"
    );
    storage
}

#[test]
fn scalar_storage_round_trips_into_json() {
    for (value, storage, json) in [
        (PropertyValue::Null, StorageValue::Null, "null"),
        (
            PropertyValue::Bool(false),
            StorageValue::Blob(vec![0x00]),
            "false",
        ),
        (
            PropertyValue::Bool(true),
            StorageValue::Blob(vec![0x01]),
            "true",
        ),
        (
            PropertyValue::Integer(i64::MAX),
            StorageValue::Integer(i64::MAX),
            "9223372036854775807",
        ),
        (PropertyValue::Float(-0.0), StorageValue::Real(-0.0), "-0.0"),
        (
            PropertyValue::String("ação\n".into()),
            StorageValue::Text("ação\n".into()),
            r#""ação\n""#,
        ),
        (
            PropertyValue::Bytes(vec![0x00, 0xab, 0xff]),
            StorageValue::Blob(vec![0x02, 0x00, 0xab, 0xff]),
            r#""0x00ABFF""#,
        ),
    ] {
        assert_eq!(assert_projection(&value, json), storage);
    }

    assert!(encode_property_value(&PropertyValue::Float(f64::INFINITY)).is_err());
    assert!(property_value_to_json_text(&PropertyValue::Float(f64::NAN)).is_err());
}

#[test]
fn typed_properties_survive_storage_with_documented_binary_and_json() {
    let cases: &[(PropertyValue, &[u8], &str)] = &[
        (
            PropertyValue::Date(DateValue::new(2026, 4, 6).unwrap()),
            b"\x102026-04-06",
            r#""2026-04-06""#,
        ),
        (
            PropertyValue::LocalTime("21:40:32.142".parse().unwrap()),
            b"\x1121:40:32.142",
            r#""21:40:32.142""#,
        ),
        (
            PropertyValue::ZonedTime("12:00:00+01:00".parse().unwrap()),
            b"\x1212:00+01:00",
            r#""12:00+01:00""#,
        ),
        (
            PropertyValue::LocalDateTime("2026-04-06T12:00:01.12".parse().unwrap()),
            b"\x132026-04-06T12:00:01.12",
            r#""2026-04-06T12:00:01.12""#,
        ),
        (
            PropertyValue::ZonedDateTime("2026-04-06T12:00:00+01:00".parse().unwrap()),
            b"\x142026-04-06T12:00+01:00",
            r#""2026-04-06T12:00+01:00""#,
        ),
        (
            PropertyValue::Duration("P2M10DT2H30M".parse().unwrap()),
            b"\x15P2M10DT2H30M",
            r#""P2M10DT2H30M""#,
        ),
        (
            PropertyValue::Point(
                PointValue::from_wkt_str("SRID=4979;POINT Z(12.5 55.75 3)").unwrap(),
            ),
            &[
                0x20, 0x01, 0x01, 0x00, 0x00, 0xa0, 0x73, 0x13, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0x29, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0xe0, 0x4b, 0x40, 0x00, 0x00,
                0x00, 0x00, 0x00, 0x00, 0x08, 0x40,
            ],
            r#"{"type":"Point","coordinates":[12.5,55.75,3.0]}"#,
        ),
        (
            PropertyValue::Geometry(GeometryValue::from_wkt_str("LINESTRING(0 0,1 1)").unwrap()),
            &[
                0x21, 0x01, 0x02, 0x00, 0x00, 0x20, 0xe6, 0x10, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00,
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xf0, 0x3f, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0xf0, 0x3f,
            ],
            r#"{"type":"LineString","coordinates":[[0.0,0.0],[1.0,1.0]]}"#,
        ),
        (
            PropertyValue::Geography(
                GeographyValue::from_wkt_str("SRID=4326;POINT(12.5 55.75)").unwrap(),
            ),
            &[
                0x22, 0x01, 0x01, 0x00, 0x00, 0x20, 0xe6, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0x29, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0xe0, 0x4b, 0x40,
            ],
            r#"{"type":"Point","coordinates":[12.5,55.75]}"#,
        ),
        (
            PropertyValue::List(ListValue::Generic(vec![
                PropertyValue::String("a".into()),
                PropertyValue::List(ListValue::Generic(vec![
                    PropertyValue::Null,
                    PropertyValue::Integer(1),
                ])),
            ])),
            b"\x30[\"a\",[null,1]]",
            r#"["a",[null,1]]"#,
        ),
        (
            PropertyValue::List(ListValue::String(vec![Some("a".into()), None])),
            b"\x31[\"a\",null]",
            r#"["a",null]"#,
        ),
        (
            PropertyValue::List(ListValue::Bool(vec![Some(true), None, Some(false)])),
            &[
                0x36, 0x03, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x05, 0x01,
            ],
            "[true,null,false]",
        ),
        (
            PropertyValue::List(ListValue::Int64(vec![Some(1), None])),
            &[
                0x37, 0x02, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x01, 0x00, 0x00, 0x00,
                0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            ],
            "[1,null]",
        ),
        (
            PropertyValue::List(ListValue::Float64(vec![Some(1.0), None])),
            &[
                0x38, 0x02, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x00, 0xf0, 0x3f, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            ],
            "[1.0,null]",
        ),
        (
            PropertyValue::Vector(VectorValue {
                coord_type: VectorType::Integer16,
                values: VectorStorage::I16(vec![1, -2]),
            }),
            &[0x40, 0x02, 0x02, 0x00, 0x01, 0x00, 0xfe, 0xff],
            "[1,-2]",
        ),
    ];

    for (value, bytes, json) in cases {
        let expected = StorageValueRef::Blob(bytes);
        assert_eq!(
            assert_projection(value, json).as_ref(),
            expected,
            "storage bytes for {value:?}"
        );
        assert_eq!(
            decode_property_value(expected).unwrap(),
            *value,
            "read frozen bytes for {value:?}"
        );
    }
}

#[test]
fn an_identical_json_projection_does_not_make_two_values_the_same_type() {
    let list = PropertyValue::List(ListValue::Int64(vec![Some(1), Some(-2)]));
    let vector = PropertyValue::Vector(VectorValue {
        coord_type: VectorType::Integer16,
        values: VectorStorage::I16(vec![1, -2]),
    });
    let list_storage = assert_projection(&list, "[1,-2]");
    let vector_storage = assert_projection(&vector, "[1,-2]");
    assert_ne!(list_storage, vector_storage);

    let date = PropertyValue::Date("2026-04-06".parse().unwrap());
    let text = PropertyValue::String("2026-04-06".into());
    let date_storage = assert_projection(&date, r#""2026-04-06""#);
    let text_storage = assert_projection(&text, r#""2026-04-06""#);
    assert_ne!(date_storage, text_storage);
}
