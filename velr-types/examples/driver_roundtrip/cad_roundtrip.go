package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"

	velr "github.com/velr-ai/velr-go-driver"
)

const geometry = `{
  "version": 1,
  "kind": "bounded_curve",
  "value": {
    "kind": "polycurve",
    "segments": [
      {"kind": "line", "start": [0, 0, 0], "end": [2, 0, 0]},
      {"kind": "line", "start": [2, 0, 0], "end": [2, 1, 0]}
    ]
  }
}`
const placement = `{
  "version": 1,
  "kind": "affine_transform3",
  "value": {"matrix": [[1, 0, 0, 10], [0, 1, 0, 0], [0, 0, 1, 0]]}
}`

func store(path string) error {
	db, err := velr.Open(path)
	if err != nil {
		return err
	}
	defer db.Close()

	return db.RunWithParams(
		`CREATE (:CadShape {geometry: cadGeometry($geometry_json),
		                    placement: affineTransform3($transform_json)})`,
		velr.Params{"geometry_json": geometry, "transform_json": placement},
	)
}

func verify(path string) error {
	db, err := velr.OpenReadonly(path)
	if err != nil {
		return err
	}
	defer db.Close()

	rows, err := db.Query(`MATCH (shape:CadShape)
		RETURN cadToJson(shape.geometry) AS geometry,
		       cadToJson(shape.placement) AS placement`)
	if err != nil {
		return err
	}
	if len(rows) != 1 {
		return fmt.Errorf("expected 1 row, got %d", len(rows))
	}
	for name, expected := range map[string]string{"geometry": geometry, "placement": placement} {
		storedText, ok := rows[0][name].(string)
		if !ok {
			return fmt.Errorf("expected JSON text for %s, got %T", name, rows[0][name])
		}
		var stored, original any
		if err := json.Unmarshal([]byte(storedText), &stored); err != nil {
			return err
		}
		if err := json.Unmarshal([]byte(expected), &original); err != nil {
			return err
		}
		if !reflect.DeepEqual(stored, original) {
			return fmt.Errorf("stored %s differs from the original", name)
		}
	}
	return nil
}

func roundTrip() error {
	directory, err := os.MkdirTemp("", "velr-cad-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(directory)

	path := filepath.Join(directory, "cad.db")
	if err := store(path); err != nil {
		return err
	}
	return verify(path)
}

func main() {
	if err := roundTrip(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println("CAD geometry and placement round-tripped")
}
