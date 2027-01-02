package query

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb-ext/alloctest"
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

func TestDirectPoint32ColsAndMultiInZeroAlloc(t *testing.T) {
	// 32-column DirectPoint verifies uint32 projMask covers bits 0..31.
	names := make([]string, 32)
	fields := make([]string, 32)
	names[0] = "id"
	fields[0] = `"id":42`
	for i := 1; i < 32; i++ {
		names[i] = fmt.Sprintf("c%d", i)
		fields[i] = fmt.Sprintf(`"c%d":%d`, i, 1000+i)
	}
	sql32 := fmt.Sprintf("SELECT %s FROM wide WHERE id = ?", strings.Join(names, ", "))
	st, err := PrepareStatement(sql32)
	if err != nil {
		t.Fatalf("PrepareStatement(32 cols): %v", err)
	}
	defer st.Release()
	if !st.IsDirectPoint() {
		t.Fatalf("expected 32-column SELECT to compile DirectPoint")
	}
	raw := []byte("{" + strings.Join(fields, ",") + "}")
	var src ValidatedRawSource
	src.Bind(raw)
	var eFast, eRef Exec
	args := []any{int64(42)}
	curFast, handled, err := st.RunDirectPointRaw(&eFast, raw, args, FromValidatedRaw(&src))
	if err != nil || !handled {
		t.Fatalf("32-col RunDirectPointRaw handled=%v err=%v", handled, err)
	}
	curRef, err := st.RunInto(&eRef, FromValidatedRaw(&src), args)
	if err != nil {
		t.Fatalf("32-col RunInto err=%v", err)
	}
	if !curFast.Next() || !curRef.Next() || curFast.Width() != 32 || curRef.Width() != 32 {
		t.Fatalf("unexpected row/width for 32-col DirectPoint")
	}
	for i := range 32 {
		vf, okf := curFast.Cell(i).Int64()
		vr, okr := curRef.Cell(i).Int64()
		if !okf || !okr || vf != vr {
			t.Fatalf("col %d mismatch: (%d,%v) vs (%d,%v)", i, vf, okf, vr, okr)
		}
	}
	if allocs := alloctest.PerRun(100, func() {
		_, ok, err := st.RunDirectPointRaw(&eFast, raw, args, FromValidatedRaw(&src))
		if !ok || err != nil {
			t.Fatalf("ok=%v err=%v", ok, err)
		}
	}); allocs != 0 {
		t.Fatalf("32-col RunDirectPointRaw allocated %.2f allocs/run", allocs)
	}

	// DirectInPointSpec + FillDirectMultiPointColumnar parity & zero-alloc.
	inStmt, err := PrepareStatement("SELECT id, c1, c31 FROM wide WHERE id IN (?, ?, ?)")
	if err != nil {
		t.Fatalf("PrepareStatement IN: %v", err)
	}
	defer inStmt.Release()
	whereKey, projKeys, ok := inStmt.DirectInPointSpec()
	if !ok || whereKey != "id" || len(projKeys) != 3 {
		t.Fatalf("DirectInPointSpec = (%q, %v, %v)", whereKey, projKeys, ok)
	}
	if allocs := alloctest.PerRun(100, func() {
		wk, pk, ok := inStmt.DirectInPointSpec()
		if !ok || wk != "id" || len(pk) != 3 {
			t.Fatalf("DirectInPointSpec = (%q, %v, %v)", wk, pk, ok)
		}
	}); allocs != 0 {
		t.Fatalf("DirectInPointSpec allocated %.2f allocs/run", allocs)
	}
	var batch columnbatch.Batch
	batch.Cols = make([]columnbatch.Column, 3)
	batch.Cols[0].Init(columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64})
	batch.Cols[1].Init(columnbatch.ColSpec{Name: "c1", Type: columnbatch.TypeInt64})
	batch.Cols[2].Init(columnbatch.ColSpec{Name: "c31", Type: columnbatch.TypeBytes})
	batch.Cols[0].AppendInt64(1)
	batch.Cols[1].AppendInt64(10)
	batch.Cols[2].AppendString("alpha")
	batch.Cols[0].AppendInt64(2)
	batch.Cols[1].AppendInt64(20)
	batch.Cols[2].AppendString("beta")
	batch.Rows = 2
	inArgs := []any{int64(1), int64(2), int64(3)}
	projPos := []int{0, 1, 2}
	var eMulti Exec
	cur, filled, err := inStmt.FillDirectMultiPointColumnar(&eMulti, &batch, projPos, inArgs)
	if err != nil || !filled {
		t.Fatalf("FillDirectMultiPointColumnar filled=%v err=%v", filled, err)
	}
	if !cur.Next() {
		t.Fatal("missing row 0")
	}
	if v, _ := cur.Cell(0).Int64(); v != 1 {
		t.Fatalf("row 0 id=%d", v)
	}
	if s, _ := cur.Cell(2).Text(); s != "alpha" {
		t.Fatalf("row 0 c31=%q", s)
	}
	if !cur.Next() {
		t.Fatal("missing row 1")
	}
	if v, _ := cur.Cell(0).Int64(); v != 2 {
		t.Fatalf("row 1 id=%d", v)
	}
	if s, _ := cur.Cell(2).Text(); s != "beta" {
		t.Fatalf("row 1 c31=%q", s)
	}
	if cur.Next() {
		t.Fatal("expected exactly 2 rows")
	}
	if allocs := alloctest.PerRun(100, func() {
		_, filled, err := inStmt.FillDirectMultiPointColumnar(&eMulti, &batch, projPos, inArgs)
		if !filled || err != nil {
			t.Fatalf("filled=%v err=%v", filled, err)
		}
	}); allocs != 0 {
		t.Fatalf("FillDirectMultiPointColumnar allocated %.2f allocs/run", allocs)
	}
}

func TestScanDirectPointValueBoundaries(t *testing.T) {
	cases := []struct {
		raw  string
		want int64
		ok   bool
	}{
		{"0", 0, true},
		{"-0", 0, false},
		{"1", 1, true},
		{"-1", -1, true},
		{"9223372036854775807", math.MaxInt64, true},
		{"9223372036854775808", 0, false},
		{"-9223372036854775808", math.MinInt64, true},
		{"-9223372036854775809", 0, false},
		{"92233720368547758070", 0, false},
		{"01", 0, false},
	}
	for _, tc := range cases {
		_, _, kind, iv, _, _, ok := scanDirectPointValue([]byte(tc.raw), 0)
		if ok != tc.ok {
			t.Fatalf("scanDirectPointValue(%q) ok=%v, want %v", tc.raw, ok, tc.ok)
		}
		if ok && (kind != 1 || iv != tc.want) {
			t.Fatalf("scanDirectPointValue(%q) = (kind=%d, iv=%d), want (1, %d)", tc.raw, kind, iv, tc.want)
		}
	}
}

func BenchmarkDirectPointRaw(b *testing.B) {
	makeCase := func(nCols int) (*Statement, []byte, []any) {
		names := make([]string, nCols)
		fields := make([]string, nCols)
		names[0] = "id"
		fields[0] = `"id":123456789012345`
		for i := 1; i < nCols; i++ {
			names[i] = fmt.Sprintf("c%d", i)
			fields[i] = fmt.Sprintf(`"c%d":%d`, i, 10000000+i*97)
		}
		// Add extra unprojected fields to exercise field scanning.
		fields = append(fields, `"extra1":"payload-value-alpha"`, `"extra2":987654321`)
		sql := fmt.Sprintf("SELECT %s FROM wide WHERE id = ?", strings.Join(names, ", "))
		st, err := PrepareStatement(sql)
		if err != nil {
			b.Fatal(err)
		}
		return st, []byte("{" + strings.Join(fields, ",") + "}"), []any{int64(123456789012345)}
	}
	for _, nCols := range []int{1, 8, 32} {
		b.Run(fmt.Sprintf("cols=%d", nCols), func(b *testing.B) {
			st, raw, args := makeCase(nCols)
			defer st.Release()
			var src ValidatedRawSource
			src.Bind(raw)
			vsrc := FromValidatedRaw(&src)
			var e Exec
			if _, ok, err := st.RunDirectPointRaw(&e, raw, args, vsrc); !ok || err != nil {
				b.Fatalf("warmup ok=%v err=%v", ok, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, ok, err := st.RunDirectPointRaw(&e, raw, args, vsrc); !ok || err != nil {
					b.Fatalf("ok=%v err=%v", ok, err)
				}
			}
		})
	}
}

func BenchmarkDirectInPointSpec(b *testing.B) {
	st, err := PrepareStatement("SELECT id, c1, c2, c3, c4, c5, c6, c7 FROM wide WHERE id IN (?, ?, ?, ?)")
	if err != nil {
		b.Fatal(err)
	}
	defer st.Release()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_, proj, ok := st.DirectInPointSpec()
		if !ok || len(proj) != 8 {
			b.Fatalf("ok=%v len=%d", ok, len(proj))
		}
	}
}

func BenchmarkFillDirectMultiPointColumnar(b *testing.B) {
	st, err := PrepareStatement("SELECT id, c1, c2, c3, c4, c5 FROM wide WHERE id IN (?, ?, ?, ?)")
	if err != nil {
		b.Fatal(err)
	}
	defer st.Release()
	const rows = 64
	var batch columnbatch.Batch
	batch.Cols = make([]columnbatch.Column, 6)
	batch.Cols[0].Init(columnbatch.ColSpec{Name: "id", Type: columnbatch.TypeInt64})
	batch.Cols[1].Init(columnbatch.ColSpec{Name: "c1", Type: columnbatch.TypeInt64})
	batch.Cols[2].Init(columnbatch.ColSpec{Name: "c2", Type: columnbatch.TypeFloat64})
	batch.Cols[3].Init(columnbatch.ColSpec{Name: "c3", Type: columnbatch.TypeBool})
	batch.Cols[4].Init(columnbatch.ColSpec{Name: "c4", Type: columnbatch.TypeBytes})
	batch.Cols[5].Init(columnbatch.ColSpec{Name: "c5", Type: columnbatch.TypeInt64})
	for r := range rows {
		batch.Cols[0].AppendInt64(int64(r))
		batch.Cols[1].AppendInt64(int64(r * 10))
		batch.Cols[2].AppendFloat64(float64(r) * 0.5)
		batch.Cols[3].AppendBool(r%2 == 0)
		batch.Cols[4].AppendString("service-alpha")
		batch.Cols[5].AppendInt64(int64(r + 100))
	}
	batch.Rows = rows
	args := []any{int64(1), int64(2), int64(3), int64(4)}
	projPos := []int{0, 1, 2, 3, 4, 5}
	var e Exec
	if _, filled, err := st.FillDirectMultiPointColumnar(&e, &batch, projPos, args); !filled || err != nil {
		b.Fatalf("warmup filled=%v err=%v", filled, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, filled, err := st.FillDirectMultiPointColumnar(&e, &batch, projPos, args); !filled || err != nil {
			b.Fatalf("filled=%v err=%v", filled, err)
		}
	}
}
