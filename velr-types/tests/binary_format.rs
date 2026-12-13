use velr_types::{
    decode_property_value, encode_property_value, AffineTransform3Value, BoundedCurve,
    CadGeometryValue, CurveSegment3, ListValue, PointValue, PropertyValue, StorageValue,
    StorageValueRef, VectorStorage, VectorType, VectorValue,
};

#[test]
fn documented_native_bytes_round_trip() {
    let boolean_list = PropertyValue::List(ListValue::Bool(vec![
        Some(true),
        None,
        Some(false),
        Some(true),
    ]));
    let vector = PropertyValue::Vector(VectorValue {
        coord_type: VectorType::Integer16,
        values: VectorStorage::I16(vec![-2, 256]),
    });
    let point = PropertyValue::Point(PointValue::from_wkt_str("SRID=4326;POINT(1 2)").unwrap());
    let curve = CadGeometryValue::BoundedCurve(BoundedCurve::Polycurve {
        segments: vec![CurveSegment3::Line {
            start: [0.0, 0.0, 0.0],
            end: [1.0, 0.0, 0.0],
        }],
    });
    let placement = AffineTransform3Value::new([
        [1.0, 0.0, 0.0, 1.0],
        [0.0, 1.0, 0.0, 2.0],
        [0.0, 0.0, 1.0, 3.0],
    ])
    .unwrap();
    for (value, hex) in [
        (boolean_list, "36 04 00 00 00 01 00 00 00 0d 09"),
        (vector, "40 02 02 00 fe ff 00 01"),
        (
            point,
            "20 01 01 00 00 20 e6 10 00 00 00 00 00 00 00 00 f0 3f 00 00 00 00 00 00 00 40",
        ),
        (
            curve.into(),
            "23 01 03 00 01 00 00 00 00
             00 00 00 00 00 00 00 00
             00 00 00 00 00 00 00 00
             00 00 00 00 00 00 00 00
             00 00 00 00 00 00 f0 3f
             00 00 00 00 00 00 00 00
             00 00 00 00 00 00 00 00",
        ),
        (
            placement.into(),
            "24 01
             00 00 00 00 00 00 f0 3f  00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 00  00 00 00 00 00 00 f0 3f
             00 00 00 00 00 00 00 00  00 00 00 00 00 00 f0 3f  00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 40
             00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 00  00 00 00 00 00 00 f0 3f  00 00 00 00 00 00 08 40",
        ),
    ] {
        let bytes: Vec<u8> = hex
            .split_ascii_whitespace()
            .map(|pair| u8::from_str_radix(pair, 16).unwrap())
            .collect();
        assert_eq!(decode_property_value(StorageValueRef::Blob(&bytes)).unwrap(), value);
        assert_eq!(encode_property_value(&value).unwrap(), StorageValue::Blob(bytes));
    }
}
