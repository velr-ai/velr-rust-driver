import Foundation
import Velr

// Local Velr Swift package from this checkout and the CAD-enabled 0.2.69 runtime.
let geometry: [String: Any] = [
    "version": 1,
    "kind": "bounded_curve",
    "value": [
        "kind": "polycurve",
        "segments": [
            ["kind": "line", "start": [0, 0, 0], "end": [2, 0, 0]],
            ["kind": "line", "start": [2, 0, 0], "end": [2, 1, 0]],
        ],
    ],
]
let placement: [String: Any] = [
    "version": 1,
    "kind": "affine_transform3",
    "value": ["matrix": [[1, 0, 0, 10], [0, 1, 0, 0], [0, 0, 1, 0]]],
]

func jsonText(_ value: [String: Any]) throws -> String {
    String(decoding: try JSONSerialization.data(withJSONObject: value), as: UTF8.self)
}

func matches(_ text: String, _ expected: [String: Any]) throws -> Bool {
    let decoded = try JSONSerialization.jsonObject(with: Data(text.utf8)) as? NSDictionary
    return decoded?.isEqual(to: expected) == true
}

let db = try Velr.open()
defer { db.close() }
try db.run(
    "CREATE (:Part {geometry: cadGeometry($g), placement: affineTransform3($p)})",
    options: QueryOptions(params: [
        "g": .string(try jsonText(geometry)),
        "p": .string(try jsonText(placement)),
    ])
)
let rows = try db.query(
    "MATCH (n:Part) RETURN cadToJson(n.geometry) AS geometry, cadToJson(n.placement) AS placement"
)
precondition(rows.count == 1)
let geometryMatches = try matches(rows[0]["geometry"] as! String, geometry)
let placementMatches = try matches(rows[0]["placement"] as! String, placement)
precondition(geometryMatches && placementMatches)
