package query

import (
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestDirectPointRawParityAndZeroAllocs(t *testing.T) {
	runPair := func(sql string, raw []byte, args []any, wantCompiled, wantHandled bool) {
		t.Helper()
		st, err := PrepareStatement(sql)
		if err != nil {
			t.Fatalf("PrepareStatement(%q): %v", sql, err)
		}
		defer st.Release()
		if st.IsDirectPoint() != wantCompiled {
			t.Fatalf("IsDirectPoint(%q) = %v, want %v", sql, st.IsDirectPoint(), wantCompiled)
		}
		var src ValidatedRawSource
		src.Bind(raw)
		var eFast, eRef Exec
		curFast, handled, errFast := st.RunDirectPointRaw(&eFast, raw, args, FromValidatedRaw(&src))
		if handled != wantHandled {
			t.Fatalf("RunDirectPointRaw(%q, %s) handled=%v, want %v (err=%v)", sql, raw, handled, wantHandled, errFast)
		}
		if errFast != nil {
			t.Fatalf("RunDirectPointRaw(%q, %s) err=%v", sql, raw, errFast)
		}
		if !handled {
			return
		}
		curRef, errRef := st.RunInto(&eRef, FromValidatedRaw(&src), args)
		if errRef != nil {
			t.Fatalf("RunInto(%q, %s) err=%v", sql, raw, errRef)
		}
		if !curFast.Next() || !curRef.Next() {
			t.Fatalf("missing row for %q", sql)
		}
		if curFast.Width() != curRef.Width() {
			t.Fatalf("width mismatch: %d vs %d", curFast.Width(), curRef.Width())
		}
		for i := 0; i < curFast.Width(); i++ {
			cf, cr := curFast.Cell(i), curRef.Cell(i)
			if cf.Kind() != cr.Kind() {
				t.Fatalf("col %d kind mismatch: %v vs %v", i, cf.Kind(), cr.Kind())
			}
			switch cf.Kind() {
			case TypeNumber:
				vf, okf := cf.Int64()
				vr, okr := cr.Int64()
				if okf != okr || vf != vr {
					t.Fatalf("col %d int mismatch: (%d,%v) vs (%d,%v)", i, vf, okf, vr, okr)
				}
			case TypeString:
				sf, _ := cf.Text()
				sr, _ := cr.Text()
				if sf != sr {
					t.Fatalf("col %d string mismatch: %q vs %q", i, sf, sr)
				}
			case TypeBool:
				bf, _ := cf.Bool()
				br, _ := cr.Bool()
				if bf != br {
					t.Fatalf("col %d bool mismatch: %v vs %v", i, bf, br)
				}
			}
		}
		if curFast.Next() || curRef.Next() {
			t.Fatalf("expected single row for %q", sql)
		}
	}

	// Matching shapes across int64, string, bool, null, missing col, alias, MinInt64/MaxInt64, skipped nested.
	runPair("SELECT score FROM scores WHERE id=?", []byte(`{"id":7,"score":42,"team":"core"}`), []any{int64(7)}, true, true)
	runPair("SELECT score AS s, team, ok, note, absent FROM scores WHERE id=?", []byte(`{"id":7,"nested":{"k":[1,2,"a\"b"]},"score":42,"team":"core","ok":true,"note":null}`), []any{int64(7)}, true, true)
	runPair("SELECT id, score FROM scores WHERE id=?", []byte(`{"id":-9223372036854775808,"score":9223372036854775807}`), []any{int64(math.MinInt64)}, true, true)
	runPair("SELECT score FROM scores WHERE id=?", []byte(`{"id":"item-9","score":123}`), []any{"item-9"}, true, true)
	runPair("SELECT score FROM scores WHERE id=?", []byte(`{"id":true,"score":5}`), []any{true}, true, true)
	runPair("SELECT score FROM scores WHERE id=?", []byte(`{"id":7,"huge":1e400,"frac":-0.25e+3,"score":42}`), []any{int64(7)}, true, true)

	// Fallback cases (must safely return handled=false).
	runPair("SELECT score FROM scores WHERE id=?", []byte(`{"id":7,"score":42}`), []any{int64(8)}, true, false)            // mismatch
	runPair("SELECT score FROM scores WHERE id=?", []byte(`{"id":7,"score":42,"score":99}`), []any{int64(7)}, true, false) // duplicate proj key
	runPair("SELECT score FROM scores WHERE id=?", []byte(`{"id":7,"score":1.5}`), []any{int64(7)}, true, false)           // float
	runPair("SELECT score FROM scores WHERE id=?", []byte(`{"id":7,"score":"a\nb"}`), []any{int64(7)}, true, false)        // escape
	runPair("SELECT score FROM scores WHERE id=?", []byte(`{"id":-0,"score":1}`), []any{int64(0)}, true, false)            // -0
	runPair("SELECT score FROM scores WHERE id=? LIMIT 1", []byte(`{"id":7,"score":42}`), []any{int64(7)}, false, false)   // LIMIT excluded
	runPair("SELECT COUNT(*) FROM scores WHERE id=?", []byte(`{"id":7,"score":42}`), []any{int64(7)}, false, false)        // aggregate excluded

	// Warm zero-alloc gate.
	st, err := PrepareStatement("SELECT score FROM scores WHERE id=?")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Release()
	raw := []byte(`{"id":42,"score":99,"team":"blue"}`)
	var src ValidatedRawSource
	src.Bind(raw)
	var e Exec
	args := []any{int64(42)}
	if allocs := alloctest.PerRun(100, func() {
		_, ok, err := st.RunDirectPointRaw(&e, raw, args, FromValidatedRaw(&src))
		if !ok || err != nil {
			t.Fatalf("ok=%v err=%v", ok, err)
		}
	}); allocs != 0 {
		t.Fatalf("RunDirectPointRaw allocated %.2f allocs/run", allocs)
	}
}
