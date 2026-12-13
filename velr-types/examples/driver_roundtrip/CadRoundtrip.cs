using System;
using System.IO;
using System.Text.Json;
using Velr;

const string geometry = """
    {
      "version": 1,
      "kind": "bounded_curve",
      "value": {
        "kind": "polycurve",
        "segments": [
          {"kind": "line", "start": [0, 0, 0], "end": [2, 0, 0]},
          {"kind": "line", "start": [2, 0, 0], "end": [2, 1, 0]}
        ]
      }
    }
    """;
const string placement = """
    {
      "version": 1,
      "kind": "affine_transform3",
      "value": {"matrix": [[1, 0, 0, 10], [0, 1, 0, 0], [0, 0, 1, 0]]}
    }
    """;

var directory = Directory.CreateTempSubdirectory("velr-cad-");
var path = Path.Combine(directory.FullName, "cad.db");
try
{
    using (var writer = VelrConnection.Open(path))
    {
        writer.Run(
            """
            CREATE (:CadShape {geometry: cadGeometry($geometry_json),
                               placement: affineTransform3($transform_json)})
            """,
            QueryOptions.Builder()
                .Param("geometry_json", geometry)
                .Param("transform_json", placement)
                .Build());
    }

    using (var reader = VelrConnection.OpenReadonly(path))
    {
        var rows = reader.Query("""
            MATCH (shape:CadShape)
            RETURN cadToJson(shape.geometry) AS geometry,
                   cadToJson(shape.placement) AS placement
            """);
        if (rows.Count != 1)
            throw new InvalidOperationException($"Expected one row, got {rows.Count}");
        AssertJson("geometry", rows[0]["geometry"], geometry);
        AssertJson("placement", rows[0]["placement"], placement);
    }

    Console.WriteLine("CAD geometry and placement round-tripped");
}
finally
{
    directory.Delete(recursive: true);
}

static void AssertJson(string name, object? stored, string expected)
{
    if (stored is not string storedText)
        throw new InvalidOperationException($"Expected JSON text for {name}");

    using var storedDocument = JsonDocument.Parse(storedText);
    using var expectedDocument = JsonDocument.Parse(expected);
    if (!JsonElement.DeepEquals(storedDocument.RootElement, expectedDocument.RootElement))
        throw new InvalidOperationException($"Stored {name} differs from the original");
}
