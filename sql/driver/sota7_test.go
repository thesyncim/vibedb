package driver

import (
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestSOTA7ParityAndZeroAllocs(t *testing.T) {
	// 1. json_patch single-pass size calculation parity incl. duplicate keys, shadowed patches, missing keys, and size cap.
	doc := []byte(`{"id":1,"name":"alice","a":10,"a":222,"score":42}`)
	dst := make([]byte, 0, 128)
	patches := []jsonObjectPatch{
		{column: "name", value: []byte(`"bob"`)},
		{column: "a", value: []byte(`9`)},
		{column: "name", value: []byte(`"carol"`)},
		{column: "extra", value: []byte(`true`)},
	}
	got, err := patchJSONObjectInto(dst, doc, patches, 1024)
	if err != nil {
		t.Fatalf("patchJSONObjectInto failed: %v", err)
	}
	want := `{"id":1,"name":"carol","a":10,"a":9,"score":42,"extra":true}`
	if string(got) != want {
		t.Fatalf("got %s, want %s", got, want)
	}
	if _, err := patchJSONObjectInto(dst, doc, patches, len(want)-1); err == nil {
		t.Fatal("expected ErrDocumentTooLarge")
	}

	// 12-patch path (<= linearPatchLimit = 16, zero maps!).
	doc12 := []byte(`{"c0":0,"c1":1,"c2":2,"c3":3,"c4":4,"c5":5,"c6":6,"c7":7,"c8":8,"c9":9,"c10":10,"c11":11}`)
	p12 := make([]jsonObjectPatch, 12)
	for i := range p12 {
		p12[i] = jsonObjectPatch{column: "c" + string(rune('0'+i%10)), value: []byte(`99`)}
	}
	p12[10].column = "c10"
	p12[11].column = "c11"
	if _, err := patchJSONObjectInto(dst, doc12, p12, 1024); err != nil {
		t.Fatalf("patchJSONObjectInto(12) failed: %v", err)
	}

	// 2. Static zero-pointer check on transitionGroupEntry.
	et := reflect.TypeOf(transitionGroupEntry{})
	for i := 0; i < et.NumField(); i++ {
		if et.Field(i).Type.Kind() == reflect.Pointer {
			t.Fatalf("transitionGroupEntry.%s must not be a pointer", et.Field(i).Name)
		}
	}

	// 3. Helper parity.
	for _, s := range []string{"", "public", "PUBLIC", "Public", "pg_catalog", "public2"} {
		want := s == "public" || s == "PUBLIC" || s == "Public"
		if got := eqPublicASCII(s); got != want {
			t.Fatalf("eqPublicASCII(%q) = %v, want %v", s, got, want)
		}
	}
	for _, tc := range []struct {
		s    string
		want bool
	}{
		{"vibedb_foo", true}, {"VIBEDB_BAR", true}, {"ViBeDb_", true}, {"vibedb", false}, {"orders", false},
	} {
		if got := hasPrefixFoldVibeDB(tc.s); got != tc.want {
			t.Fatalf("hasPrefixFoldVibeDB(%q) = %v, want %v", tc.s, got, tc.want)
		}
	}

	// 4. validateGeneratedColumnDefsWithResolver fast path (no generated columns).
	cols := []sqlast.ColumnDef{
		{Path: &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "id"}}}},
		{Path: &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "name"}}}},
		{Path: &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "score"}}}},
	}
	if err := validateGeneratedColumnDefsWithResolver(cols, nil); err != nil {
		t.Fatalf("validateGeneratedColumnDefsWithResolver failed: %v", err)
	}

	// 5. Warm zero-alloc gates.
	vBob := []byte(`"bob"`)
	vNine := []byte(`9`)
	vCarol := []byte(`"carol"`)
	vTrue := []byte(`true`)
	gates := []struct {
		name string
		fn   func()
	}{
		{"patch_json_4", func() {
			patches[0] = jsonObjectPatch{column: "name", value: vBob}
			patches[1] = jsonObjectPatch{column: "a", value: vNine}
			patches[2] = jsonObjectPatch{column: "name", value: vCarol}
			patches[3] = jsonObjectPatch{column: "extra", value: vTrue}
			_, _ = patchJSONObjectInto(dst, doc, patches, 1024)
		}},
		{"validate_gen_none", func() { _ = validateGeneratedColumnDefsWithResolver(cols, nil) }},
		{"eq_public_ascii", func() { _ = eqPublicASCII("Public") }},
		{"has_prefix_vibedb", func() { _ = hasPrefixFoldVibeDB("VIBEDB_jobs") }},
	}
	for _, g := range gates {
		if allocs := testing.AllocsPerRun(100, g.fn); allocs != 0 {
			t.Fatalf("zero-alloc gate %s failed: %.2f allocs/run", g.name, allocs)
		}
	}
	// Ensure sqlfunc import check stays honest when referencing TransitionAggregates.
	var agg TransitionAggregates
	g := agg.groupSet(0)
	if g == nil {
		t.Fatal("nil groupSet")
	}
	var _ *sqlfunc.Trigger
	agg.resetGroups()
}
