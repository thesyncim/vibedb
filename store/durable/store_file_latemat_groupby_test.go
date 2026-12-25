package durable

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson"
)

func makeDurableGroupByDocs(n int) [][]byte {
	rng := rand.New(rand.NewSource(42))
	tenants := []string{"acme", "globex", "initech", "umbrella"}
	docs := make([][]byte, n)
	for i := range n {
		cents := int64(50 + rng.Intn(99950))
		price := fmt.Sprintf("%d.%02d", cents/100, cents%100)
		note := `"ok"`
		if i%5 == 0 {
			note = "null"
		}
		docs[i] = fmt.Appendf(nil,
			`{"bucket":%d,"id":%d,"note":%s,"price":%s,"tenant":"%s"}`,
			i%16, i, note, price, tenants[i%len(tenants)],
		)
	}
	return docs
}

func oracleDurableGroupBy(t *testing.T, col *Table, q *storeio.LeafQuery, grpKey string, specs []storeio.LeafAggSpec) (map[string]storeio.LeafGroupRow, int) {
	t.Helper()
	snap, err := col.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	want := make(map[string]storeio.LeafGroupRow)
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
		rawG, ok := fields[grpKey]
		var mapKey string
		var row storeio.LeafGroupRow
		if !ok || bytes.Equal(rawG, []byte("null")) {
			mapKey = "<NULL>"
			row.IsNull = true
		} else if iv, iOK := storeio.CanonicalIntValue(rawG); iOK {
			mapKey = fmt.Sprintf("I:%d", iv)
			row.IsIntKey, row.KeyInt = true, iv
		} else {
			mapKey = "S:" + string(rawG)
			row.KeyRaw = append([]byte(nil), rawG...)
		}
		cur, exists := want[mapKey]
		if !exists {
			cur = row
		}
		cur.Matched++
		for a, sp := range specs {
			if sp.Op == storeio.LeafAggCountStar {
				cur.Aggs[a].Count++
				continue
			}
			raw, ok := fields[string(sp.Key)]
			if !ok || bytes.Equal(raw, []byte("null")) {
				continue
			}
			switch sp.Op {
			case storeio.LeafAggCount:
				cur.Aggs[a].Count++
			case storeio.LeafAggSumInt:
				iv, _ := storeio.CanonicalIntValue(raw)
				cur.Aggs[a].HasValue = true
				cur.Aggs[a].IntVal += iv
			case storeio.LeafAggMinInt:
				iv, _ := storeio.CanonicalIntValue(raw)
				if !cur.Aggs[a].HasValue || iv < cur.Aggs[a].IntVal {
					cur.Aggs[a].HasValue, cur.Aggs[a].IntVal = true, iv
				}
			case storeio.LeafAggMaxInt:
				iv, _ := storeio.CanonicalIntValue(raw)
				if !cur.Aggs[a].HasValue || iv > cur.Aggs[a].IntVal {
					cur.Aggs[a].HasValue, cur.Aggs[a].IntVal = true, iv
				}
			case storeio.LeafAggSumDecimal:
				dv := parseSimpleDec2(raw)
				cur.Aggs[a].HasValue, cur.Aggs[a].Scale = true, sp.Scale
				cur.Aggs[a].IntVal += dv
			}
		}
		want[mapKey] = cur
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return want, matched
}

func TestDurableLateMatGroupByParity(t *testing.T) {
	col, f := openDurableAggTable(t, "gb4k", makeDurableGroupByDocs(4096))
	defer func() { _ = col.Close(); _ = f.Close() }()

	specs := []storeio.LeafAggSpec{
		{Op: storeio.LeafAggCountStar},
		{Op: storeio.LeafAggCount, Key: []byte("note")},
		{Op: storeio.LeafAggSumInt, Key: []byte("id")},
		{Op: storeio.LeafAggMinInt, Key: []byte("id")},
		{Op: storeio.LeafAggMaxInt, Key: []byte("id")},
		{Op: storeio.LeafAggSumDecimal, Key: []byte("price"), Scale: 2},
	}

	check := func(name string, table *Table, q *storeio.LeafQuery, grpKey string) {
		t.Run(name, func(t *testing.T) {
			want, wantM := oracleDurableGroupBy(t, table, q, grpKey, specs)
			var gs DurableGroupByScratch
			defer gs.Close()
			got, res, err := table.ExecuteLateMatGroupBy(q, storeio.LeafGroupKey{Key: []byte(grpKey)}, specs, &gs)
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if !res.Handled || res.Matched != wantM || len(got) != len(want) {
				t.Fatalf("res=%+v wantM=%d groups=%d want=%d", res, wantM, len(got), len(want))
			}
			for _, g := range got {
				var mk string
				if g.IsNull {
					mk = "<NULL>"
				} else if g.IsIntKey {
					mk = fmt.Sprintf("I:%d", g.KeyInt)
				} else {
					mk = "S:" + string(g.KeyRaw)
				}
				w, ok := want[mk]
				if !ok || g.Matched != w.Matched {
					t.Fatalf("group %s mismatch got=%+v want=%+v", mk, g, w)
				}
				for a := range specs {
					if g.Aggs[a] != w.Aggs[a] {
						t.Fatalf("group %s agg[%d] got=%+v want=%+v", mk, a, g.Aggs[a], w.Aggs[a])
					}
				}
			}
		})
	}

	check("full_dict_tenant", col, nil, "tenant")
	check("filtered_dict_tenant", col, &storeio.LeafQuery{
		Preds: []storeio.LeafPredicate{
			{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 500, IntHi: 2500, LoIncl: true, HiIncl: true},
			{Key: []byte("tenant"), Op: storeio.LeafPredEqString, Str: []byte("umbrella"), Negate: true},
		},
		OrPreds: []storeio.LeafPredicate{
			{Key: []byte("note"), Op: storeio.LeafPredIsNull},
			{Key: []byte("bucket"), Op: storeio.LeafPredEqInt, IntLo: 3},
		},
	}, "tenant")
	check("null_group_note", col, nil, "note")
	check("for_int_bucket", col, nil, "bucket")
	check("absent_group_key", col, nil, "no_such_col")
	check("absent_pred_skip", col, &storeio.LeafQuery{
		Preds: []storeio.LeafPredicate{{Key: []byte("missing_col"), Op: storeio.LeafPredEqInt, IntLo: 1}},
	}, "tenant")

	t.Run("dirty_overlay_declines", func(t *testing.T) {
		dCol, dFile := openDurableAggTable(t, "gbdirty", makeDurableGroupByDocs(128))
		defer func() { _ = dCol.Close(); _ = dFile.Close() }()
		if err := dCol.Update(func(b *WriteBatch) error {
			return b.Put([]byte("k00000000"), []byte(`{"bucket":0,"id":0,"note":"x","price":1.00,"tenant":"dirty"}`))
		}); err != nil {
			t.Fatal(err)
		}
		var gs DurableGroupByScratch
		defer gs.Close()
		_, res, err := dCol.ExecuteLateMatGroupBy(nil, storeio.LeafGroupKey{Key: []byte("tenant")}, specs, &gs)
		if err != nil || res.Handled {
			t.Fatalf("expected dirty overlay decline, got res=%+v err=%v", res, err)
		}
	})

	t.Run("high_card_declines", func(t *testing.T) {
		var gs DurableGroupByScratch
		defer gs.Close()
		_, res, err := col.ExecuteLateMatGroupBy(nil, storeio.LeafGroupKey{Key: []byte("tenant"), MaxCard: 2}, specs, &gs)
		if err != nil || res.Handled {
			t.Fatalf("expected MaxCard=2 decline, got res=%+v err=%v", res, err)
		}
	})
}

func TestDurableLateMatGroupByZeroAllocs(t *testing.T) {
	col, f := openDurableAggTable(t, "gbzalloc", makeDurableGroupByDocs(4096))
	defer func() { _ = col.Close(); _ = f.Close() }()
	specs := []storeio.LeafAggSpec{
		{Op: storeio.LeafAggCountStar},
		{Op: storeio.LeafAggCount, Key: []byte("note")},
		{Op: storeio.LeafAggSumInt, Key: []byte("id")},
		{Op: storeio.LeafAggMinInt, Key: []byte("id")},
		{Op: storeio.LeafAggMaxInt, Key: []byte("id")},
		{Op: storeio.LeafAggSumDecimal, Key: []byte("price"), Scale: 2},
	}
	var gs DurableGroupByScratch
	defer gs.Close()

	for _, tc := range []struct {
		name string
		grp  string
		q    *storeio.LeafQuery
	}{
		{"full_dict_tenant", "tenant", nil},
		{"sel_10pct_dict_tenant", "tenant", &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{
				{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 1000, IntHi: 1500, LoIncl: true, HiIncl: true},
			},
		}},
		{"null_group_note", "note", nil},
		{"for_int_bucket", "bucket", nil},
	} {
		// The key outlives the call, so converting it inside the measured
		// function would count the conversion.
		key := storeio.LeafGroupKey{Key: []byte(tc.grp)}
		if _, res, err := col.ExecuteLateMatGroupBy(tc.q, key, specs, &gs); err != nil || !res.Handled {
			t.Fatalf("%s warmup failed: res=%+v err=%v", tc.name, res, err)
		}
		allocs := alloctest.PerRun(50, func() {
			if _, res, err := col.ExecuteLateMatGroupBy(tc.q, key, specs, &gs); err != nil || !res.Handled {
				t.Fatal("ExecuteLateMatGroupBy failed")
			}
		})
		if allocs != 0 {
			t.Fatalf("%s allocs/run = %.2f, want 0", tc.name, allocs)
		}
	}
}

func BenchmarkDurableLateMatGroupBy(b *testing.B) {
	col, f := openDurableAggTable(b, "gbbench16k", makeDurableGroupByDocs(16384))
	defer func() { _ = col.Close(); _ = f.Close() }()

	specs := []storeio.LeafAggSpec{
		{Op: storeio.LeafAggCountStar},
		{Op: storeio.LeafAggCount, Key: []byte("note")},
		{Op: storeio.LeafAggSumInt, Key: []byte("id")},
		{Op: storeio.LeafAggMinInt, Key: []byte("id")},
		{Op: storeio.LeafAggMaxInt, Key: []byte("id")},
	}
	pf, err := NewProjectionFilter([]string{"/tenant", "/bucket", "/id", "/note"})
	if err != nil {
		b.Fatal(err)
	}

	cases := []struct {
		name string
		grp  string
		colI int
		q    *storeio.LeafQuery
	}{
		{"full_dict_tenant", "tenant", 0, nil},
		{"sel_10pct_dict_tenant", "tenant", 0, &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{
				{Key: []byte("id"), Op: storeio.LeafPredRangeInt, IntLo: 2000, IntHi: 3638, LoIncl: true, HiIncl: true},
			},
		}},
		{"full_int_bucket", "bucket", 1, nil},
		{"absent_pred_skip", "tenant", 0, &storeio.LeafQuery{
			Preds: []storeio.LeafPredicate{{Key: []byte("missing_col"), Op: storeio.LeafPredEqInt, IntLo: 1}},
		}},
	}

	for _, tc := range cases {
		b.Run(tc.name+"/latemat_groupby", func(b *testing.B) {
			var gs DurableGroupByScratch
			defer gs.Close()
			if _, res, err := col.ExecuteLateMatGroupBy(tc.q, storeio.LeafGroupKey{Key: []byte(tc.grp)}, specs, &gs); err != nil || !res.Handled {
				b.Fatalf("warmup failed: res=%+v err=%v", res, err)
			}
			b.ReportAllocs()
			for b.Loop() {
				rows, res, err := col.ExecuteLateMatGroupBy(tc.q, storeio.LeafGroupKey{Key: []byte(tc.grp)}, specs, &gs)
				if err != nil || !res.Handled {
					b.Fatal("ExecuteLateMatGroupBy failed")
				}
				_ = rows
			}
		})
		b.Run(tc.name+"/vcb_gomap", func(b *testing.B) {
			var snap Snapshot
			var cbScratch ColumnBlockScratch
			type accSt struct {
				cnt, ncnt, sum, mn, mx int64
				has                    bool
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := col.SnapshotInto(&snap); err != nil {
					b.Fatal(err)
				}
				m := make(map[string]*accSt, 16)
				im := make(map[int64]*accSt, 16)
				_, err := snap.VisitColumnBlocks(pf, nil, nil, false, -1, 0, nil, &cbScratch,
					func(rows int, cols []storeio.ColumnBlock) error {
						for r := range rows {
							if tc.q != nil {
								iv := cols[2].Ints[r]
								if tc.q.Preds[0].Key[0] == 'm' {
									continue
								}
								if iv < tc.q.Preds[0].IntLo || iv > tc.q.Preds[0].IntHi {
									continue
								}
							}
							var st *accSt
							if tc.colI == 1 {
								k := cols[1].Ints[r]
								st = im[k]
								if st == nil {
									st = &accSt{}
									im[k] = st
								}
							} else {
								raw, _ := columnBlockValue(&cols[0], r)
								k := string(raw)
								st = m[k]
								if st == nil {
									st = &accSt{}
									m[k] = st
								}
							}
							st.cnt++
							if raw, ok := columnBlockValue(&cols[3], r); ok && !bytes.Equal(raw, []byte("null")) {
								st.ncnt++
							}
							iv := cols[2].Ints[r]
							st.sum += iv
							if !st.has || iv < st.mn {
								st.mn = iv
							}
							if !st.has || iv > st.mx {
								st.mx = iv
							}
							st.has = true
						}
						return nil
					},
					func(raw []byte) error { return nil },
				)
				_ = snap.Close()
				if err != nil {
					b.Fatal(err)
				}
				_ = len(m) + len(im)
			}
		})
	}
}
