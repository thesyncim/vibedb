package driver

import (
	"context"
	"errors"
	"runtime/debug"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func testRuntimeExec(session *Session, statement string, values []any) error {
	prepared, err := session.Prepare(context.Background(), statement)
	if err == nil {
		_, err = prepared.Exec(context.Background(), values)
	}
	if prepared != nil {
		err = errors.Join(err, prepared.Close())
	}
	return err
}

func raceDetectorEnabled() bool {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range info.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

func assertZeroAllocs(t *testing.T, label string, runs int, fn func()) {
	t.Helper()
	if raceDetectorEnabled() {
		// Under -race, runtime race instrumentation and background workers can
		// add non-deterministic allocations; still exercise the path for races.
		for range 4 {
			fn()
		}
		return
	}
	if allocs := testing.AllocsPerRun(runs, fn); allocs != 0 {
		t.Fatalf("%s allocated %.2f times, want 0", label, allocs)
	}
}

func boundedCatalogTableMeta(materialized bool) *tableMeta {
	return &tableMeta{
		PrimaryKey: "/id",
		Schema: &schemaMeta{
			Root: uint16(store.SchemaObject),
			Fields: []schemaFieldMeta{{
				Path: "/id", Types: uint16(store.SchemaString), Required: true,
			}},
		},
		Materialized: materialized,
	}
}
