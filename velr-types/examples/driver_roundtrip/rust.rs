//! CAD round trip with the source-linked `velr =0.2.69` driver and `velr-types =0.1.1`.
//! Run against a CAD-enabled runtime built from this Velr source checkout.

use velr::{CadCell, QueryParams, Velr};
use velr_types::{AffineTransform3Value, BoundedCurve, CadGeometryValue, CurveSegment3};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = Velr::open(None)?;
    if !(db.supports_cad_parameters()
        && db.supports_cad_values()
        && db.supports_extended_cad_values())
    {
        return Err(
            std::io::Error::other("this example needs CAD runtime capability revision 2").into(),
        );
    }

    let vertices = [[0.0, 0.0, 0.0], [2.0, 0.0, 0.0], [2.0, 1.0, 0.0]];
    let curve = CadGeometryValue::BoundedCurve(BoundedCurve::Polycurve {
        segments: vertices
            .windows(2)
            .map(|ends| CurveSegment3::Line {
                start: ends[0],
                end: ends[1],
            })
            .collect(),
    });
    let placement = AffineTransform3Value::new([
        [1.0, 0.0, 0.0, 10.0],
        [0.0, 1.0, 0.0, 0.0],
        [0.0, 0.0, 1.0, 0.0],
    ])?;

    let parameters = QueryParams::new()
        .with("name", "walkway")?
        .with_cad_geometry("curve", &curve)?
        .with_affine_transform3("placement", &placement)?;
    db.run_with_params(
        "CREATE (:Part {name: $name, cad_geometry: $curve, cad_transform: $placement})",
        parameters,
    )?;

    let mut result = db.exec_one_with_params(
        "MATCH (p:Part {name: $name}) RETURN p.cad_geometry AS geometry, p.cad_transform AS placement",
        QueryParams::new().with("name", "walkway")?,
    )?;
    let mut rows = result.rows()?;
    assert!(rows.next_with_cad(|row| {
        assert!(matches!(&row[0], CadCell::Geometry(value) if value == &curve));
        assert!(matches!(&row[1], CadCell::AffineTransform3(value) if value == &placement));
        Ok(())
    })?);
    assert!(!rows.next_with_cad(|_| Ok(()))?);
    println!("{}", curve.to_json_string()?);
    Ok(())
}
