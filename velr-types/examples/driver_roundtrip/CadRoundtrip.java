import ai.velr.QueryOptions;
import ai.velr.Velr;
import java.util.List;
import java.util.Map;

// ai.velr:velr-java-driver:0.2.69 release line, with the JNI runtime built from this checkout.
public final class CadRoundtrip {
    public static void main(String[] args) {
        String geometry = "{\"version\":1,\"kind\":\"bounded_curve\",\"value\":{\"kind\":\"polycurve\",\"segments\":["
                + "{\"kind\":\"line\",\"start\":[0.0,0.0,0.0],\"end\":[2.0,0.0,0.0]},"
                + "{\"kind\":\"line\",\"start\":[2.0,0.0,0.0],\"end\":[2.0,1.0,0.0]}]}}";
        String placement = "{\"version\":1,\"kind\":\"affine_transform3\",\"value\":{\"matrix\":"
                + "[[1.0,0.0,0.0,10.0],[0.0,1.0,0.0,0.0],[0.0,0.0,1.0,0.0]]}}";
        QueryOptions options = QueryOptions.builder().param("g", geometry).param("p", placement).build();
        try (Velr db = Velr.open()) {
            db.run("CREATE (:Part {geometry: cadGeometry($g), placement: affineTransform3($p)})", options);
            // Render the inputs with the same codec so formatting can vary.
            List<Map<String, Object>> rows = db.query("MATCH (n:Part) RETURN "
                    + "cadToJson(n.geometry) AS geometry, cadToJson(n.placement) AS placement, "
                    + "cadToJson(cadGeometry($g)) AS expectedGeometry, "
                    + "cadToJson(affineTransform3($p)) AS expectedPlacement", options);
            if (rows.size() != 1) {
                throw new IllegalStateException("Expected one stored CAD value pair: " + rows);
            }
            Map<String, Object> row = rows.get(0);
            if (!(row.get("geometry") instanceof String) || !(row.get("placement") instanceof String)
                    || !row.get("geometry").equals(row.get("expectedGeometry"))
                    || !row.get("placement").equals(row.get("expectedPlacement"))) {
                throw new IllegalStateException("CAD round trip did not match: " + row);
            }
        }
    }
}
