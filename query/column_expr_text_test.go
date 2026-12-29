package query

import (
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func TestSQLFoldNames(t *testing.T) {
	for k := sqlast.AggNone; k <= sqlast.AggBoolOr; k++ {
		if !strings.EqualFold(aggName(k), k.String()) || strings.IndexAny(aggName(k), "ABCDEFGHIJKLMNOPQRSTUVWXYZ") >= 0 {
			t.Fatalf("aggregate %s has output name %q", k, aggName(k))
		}
	}
	for k := sqlast.WindowRowNumber; k <= sqlast.WindowNthValue; k++ {
		if !strings.EqualFold(windowOutputName(k), k.String()) || strings.IndexAny(windowOutputName(k), "ABCDEFGHIJKLMNOPQRSTUVWXYZ") >= 0 {
			t.Fatalf("window function %s has output name %q", k, windowOutputName(k))
		}
	}
}

func TestColumnFoldAndIdentifiersZeroAlloc(t *testing.T) {
	var e colExpr
	var arena []byte
	src := []byte("AbCdEfGhİıKÉπ")
	check := func() {
		grew := false
		e.foldBuf = e.foldBuf[:0]
		e.foldRefs = e.foldRefs[:0]
		lower := e.foldOne(0, src, false, &grew)
		upper := e.foldOne(1, src, true, &grew)
		if string(lower.text) != "abcdefghiıkéπ" || string(upper.text) != "ABCDEFGHİIKÉΠ" {
			t.Fatalf("lower=%q upper=%q", lower.text, upper.text)
		}
		if len(lower.text) != cap(lower.text) || len(upper.text) != cap(upper.text) {
			t.Fatal("folded values expose adjacent dictionary data")
		}
		arena = arena[:0]
		for _, tc := range [...]struct{ input, want string }{
			{"public.Mixed_CASE", "mixed_case"},
			{"public.İD", "id"},
			{"\"public\".\"Mixed\"\"Case\"", "Mixed\"Case"},
		} {
			if got, err := normalizePGIdentArg(tc.input, &arena, nil, nil); err != nil || got != tc.want {
				t.Fatalf("identifier %q got %q, %v", tc.input, got, err)
			}
		}
	}
	if allocs := testing.AllocsPerRun(100, check); allocs != 0 {
		t.Fatalf("warm case mapping allocated %g times", allocs)
	}
}
