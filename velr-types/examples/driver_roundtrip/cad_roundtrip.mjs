import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Velr } from "@velr-ai/velr";

const geometry = {
  version: 1,
  kind: "bounded_curve",
  value: {
    kind: "polycurve",
    segments: [
      { kind: "line", start: [0, 0, 0], end: [2, 0, 0] },
      { kind: "line", start: [2, 0, 0], end: [2, 1, 0] },
    ],
  },
};
const placement = {
  version: 1,
  kind: "affine_transform3",
  value: { matrix: [[1, 0, 0, 10], [0, 1, 0, 0], [0, 0, 1, 0]] },
};

const directory = mkdtempSync(join(tmpdir(), "velr-cad-"));
const path = join(directory, "cad.db");
try {
  const writer = Velr.open(path);
  try {
    writer.run(
      `CREATE (:CadShape {geometry: cadGeometry($geometry_json),
                          placement: affineTransform3($transform_json)})`,
      {
        params: {
          geometry_json: JSON.stringify(geometry),
          transform_json: JSON.stringify(placement),
        },
      },
    );
  } finally {
    writer.close();
  }

  const reader = Velr.openReadonly(path);
  try {
    const rows = reader.query(
      `MATCH (shape:CadShape)
       RETURN cadToJson(shape.geometry) AS geometry,
              cadToJson(shape.placement) AS placement`,
    );
    assert.equal(rows.length, 1);
    assert.deepEqual(JSON.parse(rows[0].geometry), geometry);
    assert.deepEqual(JSON.parse(rows[0].placement), placement);
    console.log("CAD geometry and placement round-tripped");
  } finally {
    reader.close();
  }
} finally {
  rmSync(directory, { recursive: true, force: true });
}
