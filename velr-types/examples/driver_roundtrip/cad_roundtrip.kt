import ai.velr.QueryOptions
import ai.velr.velr

// ai.velr:velr-kotlin-driver:0.2.69 release line, with the JNI runtime built from this checkout.
fun main() {
    val geometry = """{"version":1,"kind":"bounded_curve","value":{"kind":"polycurve","segments":[""" +
        """{"kind":"line","start":[0.0,0.0,0.0],"end":[2.0,0.0,0.0]},""" +
        """{"kind":"line","start":[2.0,0.0,0.0],"end":[2.0,1.0,0.0]}]}}"""
    val placement = """{"version":1,"kind":"affine_transform3","value":{"matrix":""" +
        """[[1.0,0.0,0.0,10.0],[0.0,1.0,0.0,0.0],[0.0,0.0,1.0,0.0]]}}"""
    val options = QueryOptions.builder().param("g", geometry).param("p", placement).build()
    velr().use { db ->
        db.run("CREATE (:Part {geometry: cadGeometry(\$g), placement: affineTransform3(\$p)})", options)
        // Render the inputs with the same codec so formatting can vary.
        val row = db.query(
            "MATCH (n:Part) RETURN cadToJson(n.geometry) AS geometry, cadToJson(n.placement) AS placement, " +
                "cadToJson(cadGeometry(\$g)) AS expectedGeometry, " +
                "cadToJson(affineTransform3(\$p)) AS expectedPlacement",
            options,
        ).single()
        check(row["geometry"] is String && row["geometry"] == row["expectedGeometry"])
        check(row["placement"] is String && row["placement"] == row["expectedPlacement"])
    }
}
