package query

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/bytemap"
)

func TestExtAggWholeRowNamesOrderedSlab(t *testing.T) {
	var slab bytemap.OrderedSlab
	cols := []string{"tenant_id", "entity_id", "label_utf8", ""}
	for _, c := range cols {
		slab.Append([]byte(c))
	}
	if slab.Len() != len(cols) {
		t.Fatalf("slab.Len() = %d, want %d", slab.Len(), len(cols))
	}
	for i, want := range cols {
		if got := string(slab.Get(i)); got != want {
			t.Fatalf("slab.Get(%d) = %q, want %q", i, got, want)
		}
	}

	var spec extAggColumnSpec
	spec.wholeRowNames = slab
	var out []byte
	allocs := alloctest.PerRun(500, func() {
		out = out[:0]
		out = append(out, '{')
		for k := range spec.wholeRowNames.Len() {
			if k > 0 {
				out = append(out, ',')
			}
			out = append(out, '"')
			out, _ = appendJSONStringContent(out, spec.wholeRowNames.Get(k))
			out = append(out, '"', ':', '1')
		}
		out = append(out, '}')
	})
	if allocs != 0 {
		t.Fatalf("wholeRowNames.Get warm allocs = %.2f, want 0", allocs)
	}
	wantJSON := `{"tenant_id":1,"entity_id":1,"label_utf8":1,"":1}`
	if string(out) != wantJSON {
		t.Fatalf("rendered = %s, want %s", out, wantJSON)
	}
}
