package durable

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

func makeDurableAggRichDocs(n int) [][]byte {
	rng := rand.New(rand.NewSource(42))
	hosts := []string{"api.example.com", "cdn.vibedb.io", "auth.internal.net", "metrics.prod.local"}
	endpoints := []string{"/v1/users/profile", "/v2/orders/checkout", "/assets/js/bundle.min.js", "/api/events/ingest", "/healthz/ready"}
	tenants := []string{"acme", "globex", "initech", "umbrella"}
	docs := make([][]byte, n)
	for i := range n {
		sec := (i * 17) % 60
		mn := ((i * 17) / 60) % 60
		hr := ((i * 17) / 3600) % 24
		day := 1 + ((i * 17) / 86400)
		ms := (i * 137) % 1000
		ts := fmt.Sprintf("2026-01-%02dT%02d:%02d:%02d.%03dZ", day, hr, mn, sec, ms)
		uid := fmt.Sprintf("%08x-%04x-4%03x-a%03x-%012x",
			rng.Uint32(), rng.Uint32()&0xffff, rng.Uint32()&0xfff, rng.Uint32()&0xfff, rng.Uint64()&0xffffffffffff)
		ip := fmt.Sprintf("10.%d.%d.%d", (i*3)%256, (i*7)%256, (i*13)%256)
		cents := int64(50 + rng.Intn(99950))
		price := fmt.Sprintf("%d.%02d", cents/100, cents%100)
		signed := int64(i) - int64(n/2)
		url := fmt.Sprintf("https://%s%s?req=%08x&ts=%d", hosts[i%len(hosts)], endpoints[rng.Intn(len(endpoints))], rng.Uint32(), 1700000000+i)
		note := `"ok"`
		if i%5 == 0 {
			note = "null"
		}
		docs[i] = fmt.Appendf(nil,
			`{"id":%d,"ip":"%s","note":%s,"price":%s,"signed":%d,"tenant":"%s","ts":"%s","uid":"%s","url":"%s"}`,
			i, ip, note, price, signed, tenants[i%len(tenants)], ts, uid, url,
		)
	}
	return docs
}

func openDurableAggTable(tb testing.TB, name string, docs [][]byte) (*Table, *os.File) {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), name+".vjc")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		tb.Fatal(err)
	}
	col, err := Create(f, Options{Durability: DurabilityBufferedVisible})
	if err != nil {
		f.Close()
		tb.Fatal(err)
	}
	for base := 0; base < len(docs); base += 64 {
		end := min(base+64, len(docs))
		if err := col.Update(func(b *WriteBatch) error {
			for i := base; i < end; i++ {
				if err := b.Put(fmt.Appendf(nil, "k%08d", i), docs[i]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = col.Close()
			_ = f.Close()
			tb.Fatal(err)
		}
	}
	if _, err := col.CompactOnline(); err != nil {
		_ = col.Close()
		_ = f.Close()
		tb.Fatal(err)
	}
	if err := col.Flush(); err != nil {
		_ = col.Close()
		_ = f.Close()
		tb.Fatal(err)
	}
	return col, f
}

func parseSimpleDec2(raw []byte) int64 {
	s := string(raw)
	parts := strings.Split(s, ".")
	var v int64
	for _, ch := range parts[0] {
		v = v*10 + int64(ch-'0')
	}
	sc := 0
	if len(parts) == 2 {
		for _, ch := range parts[1] {
			v = v*10 + int64(ch-'0')
			sc++
		}
	}
	for sc < 2 {
		v *= 10
		sc++
	}
	return v
}

func oracleDurableAgg(t *testing.T, col *Table, q *storeio.LeafQuery, specs []storeio.LeafAggSpec) ([]storeio.LeafAggAcc, int) {
	t.Helper()
	snap, err := col.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	want := make([]storeio.LeafAggAcc, len(specs))
	matched := 0
	var tapeBuf [128]vibejson.IndexEntry
	if err := snap.RangeRaw(func(k, v []byte) error {
		tape, err := vibejson.BuildIndex(v, tapeBuf[:])
		if err != nil {
			return err
		}
		fields := make(map[string][]byte)
		entries := tape.Entries
		child := 1
		for range int(entries[0].Count()) {
			val := child + 1
			fields[string(v[entries[child].Start+1:entries[child].End-1])] = v[entries[val].Start:entries[val].End]
			child = val + int(entries[val].Next)
		}
		if q != nil {
			for i := range q.Preds {
				raw, ok := fields[string(q.Preds[i].Key)]
				if !evalDurablePred(&q.Preds[i], raw, ok) {
					return nil
				}
			}
			if len(q.OrPreds) > 0 {
				hit := false
				for i := range q.OrPreds {
					raw, ok := fields[string(q.OrPreds[i].Key)]
					if evalDurablePred(&q.OrPreds[i], raw, ok) {
						hit = true
						break
					}
				}
				if !hit {
					return nil
				}
			}
		}
		matched++
		for a, sp := range specs {
			if sp.Op == storeio.LeafAggCountStar {
				want[a].Count++
				continue
			}
			raw, ok := fields[string(sp.Key)]
			if !ok || bytes.Equal(raw, []byte("null")) {
				continue
			}
			switch sp.Op {
			case storeio.LeafAggCount:
				want[a].Count++
			case storeio.LeafAggSumInt:
				iv, _ := storeio.CanonicalIntValue(raw)
				want[a].HasValue = true
				want[a].IntVal += iv
			case storeio.LeafAggMinInt:
				iv, _ := storeio.CanonicalIntValue(raw)
				if !want[a].HasValue || iv < want[a].IntVal {
					want[a].HasValue, want[a].IntVal = true, iv
				}
			case storeio.LeafAggMaxInt:
				iv, _ := storeio.CanonicalIntValue(raw)
				if !want[a].HasValue || iv > want[a].IntVal {
					want[a].HasValue, want[a].IntVal = true, iv
				}
			case storeio.LeafAggSumDecimal:
				dv := parseSimpleDec2(raw)
				want[a].HasValue, want[a].Scale = true, sp.Scale
				want[a].IntVal += dv
			case storeio.LeafAggMinDecimal:
				dv := parseSimpleDec2(raw)
				if !want[a].HasValue || dv < want[a].IntVal {
					want[a].HasValue, want[a].Scale, want[a].IntVal = true, sp.Scale, dv
				}
			case storeio.LeafAggMaxDecimal:
				dv := parseSimpleDec2(raw)
				if !want[a].HasValue || dv > want[a].IntVal {
					want[a].HasValue, want[a].Scale, want[a].IntVal = true, sp.Scale, dv
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return want, matched
}

func TestDurableLateMatAggParity(t *testing.T) {
	const n = 4096
	col, f := openDurableAggTable(t, "agg4k", makeDurableAggRichDocs(n))
	defer func() { _ = col.Close(); _ = f.Close() }()

	allSpecs := []storeio.LeafAggSpec{
		{Op: storeio.LeafAggCountStar},
		{Op: storeio.LeafAggCount, Key: []byte("note")},
		{Op: storeio.LeafAggSumInt, Key: []byte("id")},
		{Op: storeio.LeafAggMinInt, Key: []byte("id")},
		{Op: storeio.LeafAggMaxInt, Key: []byte("id")},
		{Op: storeio.LeafAggSumInt, Key: []byte("signed")},
		{Op: storeio.LeafAggMinInt, Key: []byte("signed")},
		{Op: storeio.LeafAggMaxInt, Key: []byte("signed")},
		{Op: storeio.LeafAggSumDecimal, Key: []byte("price"), Scale: 2},
		{Op: storeio.LeafAggMinDecimal, Key: []byte("price"), Scale: 2},
		{Op: storeio.LeafAggMaxDecimal, Key: []byte("price"), Scale: 2},
	}

	check := func(name string, table *Table, q *storeio.LeafQuery, specs []storeio.LeafAggSpec) DurableLateMatResult {
		t.Helper()
		want, wantM := oracleDurableAgg(t, table, q, specs)
		got := make([]storeio.LeafAggAcc, len(specs))
		var sc DurableLateMatScratch
		defer sc.Close()
		res, err := table.ExecuteLateMatAgg(q, specs, got, &sc)
		if err != nil {
			t.Fatalf("%s: unexpected err: %v", name, err)
		}
		if !res.Handled || res.Matched != wantM {
			t.Fatalf("%s: res=%+v wantM=%d", name, res, wantM)
		}
		for i := range specs {
			if got[i] != want[i] {
				t.Fatalf("%s: agg[%d] got=%+v want=%+v", name, i, got[i], want[i])
			}
		}
		return res
	}

	t.Run("full_leaf_all_ones", func(t *testing.T) {
		check("full_leaf", col, nil, allSpecs)
	})

	t.Run("compound_and_signed_alp", func(t *testing.T) {
		check("compound", col, &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{
				{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 500, IntHi: 2500, LoIncl: true, HiIncl: true},
				{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
			},
		}, allSpecs)
	})

	t.Run("or_null_negate", func(t *testing.T) {
		check("or_null_negate", col, &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{
				{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("umbrella"), Negate: true},
			},
			OrPreds: []storeio.LeafPredicate{
				{Key: []byte("note"), Op: storeio.LeafPredIsNull},
				{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 0, IntHi: 50, LoIncl: true, HiIncl: true},
			},
		}, allSpecs)
	})

	t.Run("empty_0match_short_circuit", func(t *testing.T) {
		res := check("empty", col, &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{{Key: []byte("id"), Op: storeio.LeafPredEqInt, IntLo: 999999}},
		}, allSpecs)
		if res.ShortCircuitLeaves != res.Leaves || res.Leaves < 2 {
			t.Fatalf("expected all leaves short-circuited, got %+v", res)
		}
	})

	t.Run("absent_key_skip", func(t *testing.T) {
		res := check("absent", col, &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{{Key: []byte("missing_col"), Op: storeio.LeafPredEqInt, IntLo: 1}},
		}, allSpecs)
		if res.SkippedLeaves != res.Leaves || res.Leaves < 2 {
			t.Fatalf("expected all leaves skipped, got %+v", res)
		}
	})

	t.Run("opt24_union", func(t *testing.T) {
		uCol, uFile := openDurableAggTable(t, "opt24agg", makeDurableLateMatOpt24Docs(n))
		defer func() { _ = uCol.Close(); _ = uFile.Close() }()
		check("opt24", uCol, &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{{Key: []byte("k00"), Op: storeio.LeafPredIsMissing}},
		}, []storeio.LeafAggSpec{
			{Op: storeio.LeafAggCountStar},
			{Op: storeio.LeafAggCount, Key: []byte("k00")},
			{Op: storeio.LeafAggCount, Key: []byte("k01")},
			{Op: storeio.LeafAggSumInt, Key: []byte("id")},
			{Op: storeio.LeafAggMinInt, Key: []byte("id")},
			{Op: storeio.LeafAggMaxInt, Key: []byte("id")},
		})
	})

	t.Run("dirty_overlay_declines", func(t *testing.T) {
		dCol, dFile := openDurableAggTable(t, "dirtyagg", makeDurableAggRichDocs(128))
		defer func() { _ = dCol.Close(); _ = dFile.Close() }()
		if err := dCol.Update(func(b *WriteBatch) error {
			return b.Put([]byte("k00000000"), []byte(`{"id":0,"signed":0,"price":1.00}`))
		}); err != nil {
			t.Fatal(err)
		}
		acc := []storeio.LeafAggAcc{{Count: 123}}
		var sc DurableLateMatScratch
		defer sc.Close()
		res, err := dCol.ExecuteLateMatAgg(nil, []storeio.LeafAggSpec{{Op: storeio.LeafAggCountStar}}, acc, &sc)
		if err != nil || res.Handled || acc[0].Count != 123 {
			t.Fatalf("expected clean decline with untouched acc, got res=%+v err=%v acc=%+v", res, err, acc[0])
		}
	})
}

func TestDurableLateMatAggZeroAllocs(t *testing.T) {
	col, f := openDurableAggTable(t, "aggzalloc", makeDurableAggRichDocs(4096))
	defer func() { _ = col.Close(); _ = f.Close() }()
	specs := []storeio.LeafAggSpec{
		{Op: storeio.LeafAggCountStar},
		{Op: storeio.LeafAggCount, Key: []byte("note")},
		{Op: storeio.LeafAggSumInt, Key: []byte("id")},
		{Op: storeio.LeafAggMinInt, Key: []byte("id")},
		{Op: storeio.LeafAggMaxInt, Key: []byte("id")},
		{Op: storeio.LeafAggSumDecimal, Key: []byte("price"), Scale: 2},
	}
	acc := make([]storeio.LeafAggAcc, len(specs))
	var sc DurableLateMatScratch
	defer sc.Close()

	for _, tc := range []struct {
		name string
		q    *storeio.LeafQuery
	}{
		{"full_leaf", nil},
		{"sel_1pct", &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{
				{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 1000, IntHi: 1200, LoIncl: true, HiIncl: true},
				{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
			},
		}},
		{"absent_key_skip", &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{{Key: []byte("missing_col"), Op: storeio.LeafPredEqInt, IntLo: 1}},
		}},
	} {
		clear(acc)
		if res, err := col.ExecuteLateMatAgg(tc.q, specs, acc, &sc); err != nil || !res.Handled {
			t.Fatalf("%s warmup failed: res=%+v err=%v", tc.name, res, err)
		}
		allocs := alloctest.PerRun(50, func() {
			clear(acc)
			if res, err := col.ExecuteLateMatAgg(tc.q, specs, acc, &sc); err != nil || !res.Handled {
				t.Fatal("ExecuteLateMatAgg failed")
			}
		})
		if allocs != 0 {
			t.Fatalf("%s allocs/run = %.2f, want 0", tc.name, allocs)
		}
	}
}

func BenchmarkDurableLateMatAgg(b *testing.B) {
	const n = 16384
	col, f := openDurableAggTable(b, "aggbench16k", makeDurableAggRichDocs(n))
	defer func() { _ = col.Close(); _ = f.Close() }()

	specs := []storeio.LeafAggSpec{
		{Op: storeio.LeafAggCountStar},
		{Op: storeio.LeafAggCount, Key: []byte("note")},
		{Op: storeio.LeafAggSumInt, Key: []byte("id")},
		{Op: storeio.LeafAggMinInt, Key: []byte("id")},
		{Op: storeio.LeafAggMaxInt, Key: []byte("id")},
	}
	paths := []string{"/id", "/tenant", "/note"}
	pf, err := NewProjectionFilter(paths)
	if err != nil {
		b.Fatal(err)
	}

	cases := []struct {
		name string
		q    *storeio.LeafQuery
	}{
		{"full_table_all_ones", nil},
		{"sel_1pct", &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{
				{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 4000, IntHi: 4650, LoIncl: true, HiIncl: true},
				{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
			},
		}},
		{"sel_10pct", &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{
				{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 2000, IntHi: 8500, LoIncl: true, HiIncl: true},
				{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("acme")},
			},
		}},
		{"short_circuit_0pct", &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{
				{Key: []byte("id"), Op: storeio.LeafPredEqInt, IntLo: 999999},
			},
		}},
		{"absent_key_skip", &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{
				{Key: []byte("missing_col"), Op: storeio.LeafPredEqInt, IntLo: 1},
			},
		}},
	}

	for _, tc := range cases {
		b.Run(tc.name+"/latemat_agg", func(b *testing.B) {
			acc := make([]storeio.LeafAggAcc, len(specs))
			var sc DurableLateMatScratch
			defer sc.Close()
			if res, err := col.ExecuteLateMatAgg(tc.q, specs, acc, &sc); err != nil || !res.Handled {
				b.Fatalf("warmup failed: res=%+v err=%v", res, err)
			}
			b.ReportAllocs()
			for b.Loop() {
				clear(acc)
				res, err := col.ExecuteLateMatAgg(tc.q, specs, acc, &sc)
				if err != nil || !res.Handled {
					b.Fatal("ExecuteLateMatAgg failed")
				}
			}
		})
		b.Run(tc.name+"/visit_col_blocks", func(b *testing.B) {
			var snap Snapshot
			var cbScratch ColumnBlockScratch
			b.ReportAllocs()
			for b.Loop() {
				if err := col.SnapshotInto(&snap); err != nil {
					b.Fatal(err)
				}
				var cnt, noteCnt, sum, mn, mx int64
				has := false
				_, err := snap.VisitColumnBlocks(pf, nil, nil, false, -1, 0, nil, &cbScratch,
					func(rows int, cols []storeio.ColumnBlock) error {
						for r := range rows {
							if tc.q != nil {
								pass := true
								for i := range tc.q.Preds {
									p := &tc.q.Preds[i]
									if i == 0 && cols[0].Kind == storeio.ColumnBlockInts {
										iv := cols[0].Ints[r]
										if p.Op == storeio.LeafPredEqInt {
											if iv != p.IntLo {
												pass = false
												break
											}
										} else if p.Op == storeio.LeafPredRangeInt {
											if iv < p.IntLo || iv > p.IntHi {
												pass = false
												break
											}
										} else {
											pass = false
											break
										}
										continue
									}
									raw, ok := columnBlockValue(&cols[i], r)
									if !evalDurablePred(p, raw, ok) {
										pass = false
										break
									}
								}
								if !pass {
									continue
								}
							}
							cnt++
							if raw, ok := columnBlockValue(&cols[2], r); ok && !bytes.Equal(raw, []byte("null")) {
								noteCnt++
							}
							if cols[0].Kind == storeio.ColumnBlockInts {
								iv := cols[0].Ints[r]
								sum += iv
								if !has || iv < mn {
									mn = iv
								}
								if !has || iv > mx {
									mx = iv
								}
								has = true
							}
						}
						return nil
					},
					func(raw []byte) error { return nil },
				)
				_ = snap.Close()
				if err != nil {
					b.Fatal(err)
				}
				_ = cnt + noteCnt + sum + mn + mx
			}
		})
	}
}
