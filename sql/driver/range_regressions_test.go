//go:build !noext

package driver

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb-corpus/rangeidx"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func TestCoreRegressionRangeExcludeUnsupportedOperator(t *testing.T) {
	def := sqlast.ExcludeConstraintDef{
		Name: "bad_excl",
		Elements: []sqlast.ExcludeElement{
			{Path: &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "a"}}}, Operator: "<>"},
		},
	}
	_, err := buildExcludeMeta("t", def, sidecarEntrySlice[rangeIndexEntry]{})
	if err == nil {
		t.Fatal("expected unsupported EXCLUDE operator error")
	}
	var featErr *sqlast.FeatureNotSupportedError
	if !errors.As(err, &featErr) {
		t.Fatalf("expected FeatureNotSupportedError (0A000), got %T: %v", err, err)
	}
}

func TestCoreRegressionRangeIndexDeleteEmptyPartAndGiSTEmpty(t *testing.T) {
	dir := t.TempDir()
	meta := rangeIndexMeta{
		Kind:        "exclude",
		Table:       "t",
		Name:        "excl_t",
		RangeColumn: "/r",
		FileBase:    "excl_t",
	}
	e, err := newRangeIndexEntry(dir, meta, &tableMeta{})
	if err != nil {
		t.Fatal(err)
	}
	doc := []byte(`{"id":1,"r":"[2026-01-01,2026-01-10)"}`)
	e.upsertDocLocked("k1", doc)
	e.deleteKeyLocked("k1")
	dr, err := rangeidx.ParseDateRange([]byte("[2026-01-01,2026-01-10)"))
	if err != nil {
		t.Fatal(err)
	}
	if _, conflict := e.partIdx.CheckExclude(nil, dr, 0); conflict {
		t.Fatal("ghost exclusion remained after deleting empty-partition row")
	}

	gistMeta := rangeIndexMeta{
		Kind:        "gist",
		Table:       "t",
		Name:        "gist_t",
		RangeColumn: "/r",
		FileBase:    "gist_t",
	}
	ge, err := newRangeIndexEntry(dir, gistMeta, &tableMeta{})
	if err != nil {
		t.Fatal(err)
	}
	_, gotDR, inc, err := ge.extractTuple([]byte(`{"r":"empty"}`))
	if err != nil || !inc || !gotDR.IsEmpty() {
		t.Fatalf("GiST extractTuple(empty) = (dr=%v, inc=%v, err=%v), want empty & included", gotDR, inc, err)
	}
}
