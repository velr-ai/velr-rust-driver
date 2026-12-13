#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "velr.h"

/* Build with velr.h and the CAD-enabled libvelrc from the 0.2.69 checkout. */
static velr_strview text(const char *s) {
    return (velr_strview){(const uint8_t *)s, strlen(s)};
}

int main(void) {
    const char *geometry = "{\"version\":1,\"kind\":\"bounded_curve\",\"value\":{\"kind\":\"polycurve\",\"segments\":["
        "{\"kind\":\"line\",\"start\":[0.0,0.0,0.0],\"end\":[2.0,0.0,0.0]},"
        "{\"kind\":\"line\",\"start\":[2.0,0.0,0.0],\"end\":[2.0,1.0,0.0]}]}}";
    const char *placement = "{\"version\":1,\"kind\":\"affine_transform3\",\"value\":{\"matrix\":"
        "[[1.0,0.0,0.0,10.0],[0.0,1.0,0.0,0.0],[0.0,0.0,1.0,0.0]]}}";
    velr_db *db = NULL;
    velr_table *table = NULL;
    velr_rows *rows = NULL;
    char *error = NULL;
    int status = EXIT_FAILURE;
    velr_query_params *params = velr_query_params_new();
    velr_query_options options = {.params = params};

    if (!params || velr_open(NULL, &db, &error) != VELR_OK
        || velr_query_params_set_text(params, text("g"), text(geometry), &error) != VELR_OK
        || velr_query_params_set_text(params, text("p"), text(placement), &error) != VELR_OK
        || velr_run_with_control(db,
            "CREATE (:Part {geometry: cadGeometry($g), placement: affineTransform3($p)})",
            &options, NULL, &error) != VELR_OK
        || velr_exec_one(db,
            "MATCH (n:Part) RETURN cadToJson(n.geometry) AS geometry, cadToJson(n.placement) AS placement",
            &table, &error) != VELR_OK
        || velr_table_rows_open(table, &rows, &error) != VELR_OK) {
        goto done;
    }
    velr_cell cells[2];
    size_t written = 0;
    if (velr_rows_next(rows, cells, 2, &written, &error) != 1 || written != 2
        || cells[0].ty != VELR_TEXT || cells[1].ty != VELR_TEXT) {
        goto done;
    }
    for (size_t i = 0; i < written; ++i) {
        fwrite(cells[i].ptr, 1, cells[i].len, stdout);
        fputc('\n', stdout);
    }
    if (velr_rows_next(rows, cells, 2, &written, &error) != 0) {
        goto done;
    }
    velr_rows_close(rows);
    rows = NULL;
    velr_table_close(table);
    table = NULL;

    /* Read the native bytes as well. Unlisted bytes in these v1 fixtures are zero. */
    const uint8_t geometry_v1[106] = {
        [0] = 0x23, [1] = 0x01, [2] = 0x03, [4] = 0x02,
        [40] = 0x40, [65] = 0x40, [89] = 0x40, [96] = 0xf0, [97] = 0x3f,
    };
    const uint8_t placement_v1[98] = {
        [0] = 0x24, [1] = 0x01, [8] = 0xf0, [9] = 0x3f, [32] = 0x24, [33] = 0x40,
        [48] = 0xf0, [49] = 0x3f, [88] = 0xf0, [89] = 0x3f,
    };
    uint8_t cad[2];
    if (velr_exec_one(db, "MATCH (n:Part) RETURN n.geometry, n.placement", &table, &error) == VELR_OK
        && velr_table_rows_open(table, &rows, &error) == VELR_OK
        && velr_rows_next_with_cad(rows, cells, 2, cad, &written, &error) == 1
        && written == 2 && cad[0] == 1 && cad[1] == 1
        && cells[0].len == sizeof geometry_v1 && cells[1].len == sizeof placement_v1
        && memcmp(cells[0].ptr, geometry_v1, sizeof geometry_v1) == 0
        && memcmp(cells[1].ptr, placement_v1, sizeof placement_v1) == 0
        && velr_rows_next_with_cad(rows, cells, 2, cad, &written, &error) == 0) {
        status = EXIT_SUCCESS;
    }
done:
    if (status != EXIT_SUCCESS) {
        fprintf(stderr, "%s\n", error ? error : "CAD round trip did not match");
    }
    if (error) velr_string_free(error);
    if (rows) velr_rows_close(rows);
    if (table) velr_table_close(table);
    if (params) velr_query_params_free(params);
    if (db) velr_close(db);
    return status;
}
