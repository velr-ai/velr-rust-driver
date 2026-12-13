"""CAD round trip with the embedded Python driver `velr==0.2.69`.

Use the driver and its CAD-enabled runtime built from this Velr source checkout.
"""

import json

from velr import Velr


def main() -> None:
    vertices = [[0.0, 0.0, 0.0], [2.0, 0.0, 0.0], [2.0, 1.0, 0.0]]
    geometry = {
        "version": 1,
        "kind": "bounded_curve",
        "value": {
            "kind": "polycurve",
            "segments": [
                {"kind": "line", "start": start, "end": end}
                for start, end in zip(vertices, vertices[1:])
            ],
        },
    }
    placement = {
        "version": 1,
        "kind": "affine_transform3",
        "value": {
            "matrix": [
                [1.0, 0.0, 0.0, 10.0],
                [0.0, 1.0, 0.0, 0.0],
                [0.0, 0.0, 1.0, 0.0],
            ],
        },
    }

    with Velr.open() as db:
        db.run(
            """CREATE (:Part {name: $name,
                     cad_geometry: cadGeometry($geometry_json),
                     cad_transform: affineTransform3($placement_json)})""",
            params={
                "name": "walkway",
                "geometry_json": json.dumps(geometry, allow_nan=False),
                "placement_json": json.dumps(placement, allow_nan=False),
            },
        )
        with db.exec_one(
            """MATCH (p:Part {name: $name})
               RETURN cadToJson(p.cad_geometry) AS geometry,
                      cadToJson(p.cad_transform) AS placement""",
            params={"name": "walkway"},
        ) as table:
            (record,) = table.to_records()

    assert json.loads(record["geometry"]) == geometry
    assert json.loads(record["placement"]) == placement
    print(record["geometry"])


if __name__ == "__main__":
    main()
