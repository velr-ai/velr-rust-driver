"""CAD round trip with `velr-client==0.0.0` and `velr-server` 0.1.0.

Use a local server built from the same Velr source checkout.
"""

import argparse
import json
from uuid import uuid4

from velr_client import VelrClient


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("port", type=int, help="port of a local Velr Server")
    args = parser.parse_args()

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

    name = f"walkway-{uuid4()}"
    with VelrClient.connect("127.0.0.1", args.port) as client:
        inserted = client.run(
            """CREATE (p:Part {name: $name,
                     cad_geometry: cadGeometry($geometry_json),
                     cad_transform: affineTransform3($placement_json)})
               RETURN p.name AS name""",
            params={
                "name": name,
                "geometry_json": json.dumps(geometry, allow_nan=False),
                "placement_json": json.dumps(placement, allow_nan=False),
            },
        ).collect()
        assert inserted == [[name]]
        (row,) = client.run(
            """MATCH (p:Part {name: $name})
               RETURN cadToJson(p.cad_geometry) AS geometry,
                      cadToJson(p.cad_transform) AS placement""",
            params={"name": name},
        ).collect()

    assert json.loads(row[0]) == geometry
    assert json.loads(row[1]) == placement
    print(row[0])


if __name__ == "__main__":
    main()
