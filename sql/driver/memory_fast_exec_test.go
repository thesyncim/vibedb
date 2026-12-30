package driver

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibecodec/colview"
	"github.com/thesyncim/vibecodec/pipe"
	exprjit "github.com/thesyncim/vibeexpr"
)

func populateMemoryBenchTable(t testing.TB, s *Session, table string, rows int, rng *rand.Rand) *tempTable {
	t.Helper()
	columnExec(t, s, fmt.Sprintf("CREATE TABLE %s(id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, val BIGINT NOT NULL, ts BIGINT NOT NULL, tag TEXT NOT NULL)", table))
	ins := runtimePrepare(t, s, fmt.Sprintf("INSERT INTO %s(id,grp,val,ts,tag) VALUES (?,?,?,?,?)", table))
	tags := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"}
	ctx := t.Context()
	var rowArgs [5]any
	for i := range rows {
		rowArgs[0] = int64(i + 1)
		rowArgs[1] = int64(rng.IntN(64))
		rowArgs[2] = int64(rng.IntN(2000) - 500)
		rowArgs[3] = int64(i*10 + rng.IntN(5))
		rowArgs[4] = tags[i%len(tags)]
		if _, err := ins.Exec(ctx, rowArgs[:]); err != nil {
			t.Fatalf("insert row %d: %v", i, err)
		}
	}
	tbl, _, _ := s.conn.temps.lookup(table)
	if tbl == nil || tbl.rows.columns == nil {
		t.Fatalf("expected columnar tempTable for %s", table)
	}
	return tbl
}

func makeNullMask(rows int, seed uint64, oneIn int) []uint64 {
	words := (rows + 63) >> 6
	mask := make([]uint64, words)
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b9))
	for i := range rows {
		if rng.IntN(oneIn) == 0 {
			mask[i>>6] |= 1 << (uint(i) & 63)
		}
	}
	return mask
}

func makeFilterAggProgram() *exprjit.Program {
	// WHERE val > 100 AND grp >= 10 AND grp <= 50 -> COUNT, SUM, MIN, MAX of val*3 + grp
	return &exprjit.Program{
		NumCols: 2,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),                           // 0: val
			exprjit.ColRef(1),                           // 1: grp
			exprjit.ConstI64(100),                       // 2: 100
			exprjit.Binary(exprjit.OpGt, 0, 2),          // 3: val > 100
			exprjit.ConstI64(10),                        // 4: 10
			exprjit.ConstI64(50),                        // 5: 50
			exprjit.Ternary(exprjit.OpBetween, 1, 4, 5), // 6: grp BETWEEN 10 AND 50
			exprjit.Binary(exprjit.OpAnd, 3, 6),         // 7: filter
			exprjit.ConstI64(3),                         // 8: 3
			exprjit.Binary(exprjit.OpMul, 0, 8),         // 9: val * 3
			exprjit.Binary(exprjit.OpAdd, 9, 1),         // 10: val * 3 + grp
		},
		FilterNode: 7,
		ValueNode:  10,
		Sink:       exprjit.SinkMinMaxSumCount,
	}
}

func refFilterAggRowByRow(tbl *tempTable, valCol, grpCol int, valNulls, grpNulls []uint64) exprjit.EvalResult {
	var res exprjit.EvalResult
	d := tbl.rows.columns
	first := tbl.rows.first
	for i := range tbl.rows.count {
		if colview.IsNullBit(valNulls, i) || colview.IsNullBit(grpNulls, i) {
			continue
		}
		v := d.integer(valCol, i, first)
		g := d.integer(grpCol, i, first)
		if v > 100 && g >= 10 && g <= 50 {
			x := v*3 + g
			res.Sum += x
			if !res.HasMin {
				res.Min, res.Max, res.HasMin = x, x, true
			} else {
				if x < res.Min {
					res.Min = x
				}
				if x > res.Max {
					res.Max = x
				}
			}
			res.Count++
		}
	}
	return res
}

func refGroupByMap(tbl *tempTable, keyCol, valCol int, keyNulls, valNulls []uint64) map[int64]pipe.GroupAgg {
	out := make(map[int64]pipe.GroupAgg, 64)
	d := tbl.rows.columns
	first := tbl.rows.first
	for i := range tbl.rows.count {
		if colview.IsNullBit(keyNulls, i) || colview.IsNullBit(valNulls, i) {
			continue
		}
		k := d.integer(keyCol, i, first)
		v := d.integer(valCol, i, first)
		ag, ok := out[k]
		if !ok {
			out[k] = pipe.GroupAgg{Key: k, Count: 1, Sum: v, Min: v, Max: v}
			continue
		}
		ag.Count++
		ag.Sum += v
		if v < ag.Min {
			ag.Min = v
		}
		if v > ag.Max {
			ag.Max = v
		}
		out[k] = ag
	}
	return out
}

func TestMemoryFastExecParityAndZeroAllocs(t *testing.T) {
	s := NewMemorySession()
	t.Cleanup(func() { _ = s.Close() })

	rng := rand.New(rand.NewPCG(2026, 4242))
	const rows = 5000
	tbl := populateMemoryBenchTable(t, s, "events", rows, rng)
	idCol := tbl.rows.columns.index("id")
	grpCol := tbl.rows.columns.index("grp")
	valCol := tbl.rows.columns.index("val")

	valNulls := makeNullMask(rows, 11, 7)
	grpNulls := makeNullMask(rows, 22, 9)

	exec := NewMemoryFastExecutor(exprjit.DefaultCodeCacheBytes)
	t.Cleanup(func() { _ = exec.Close() })

	// 1. TieredExprExecutor parity (NOT-NULL + NULLs, cold + promoted JIT).
	prog := makeFilterAggProgram()
	for _, tc := range []struct {
		name string
		n    [exprjit.MaxCols][]uint64
	}{
		{"nonull", [exprjit.MaxCols][]uint64{}},
		{"nullable", [exprjit.MaxCols][]uint64{0: valNulls, 1: grpNulls}},
	} {
		var got exprjit.EvalResult
		for range 5 {
			got = exprjit.EvalResult{}
			if err := exec.EvalExpr(tbl, []int{valCol, grpCol}, tc.n, prog, &got); err != nil {
				t.Fatalf("EvalExpr(%s): %v", tc.name, err)
			}
		}
		want := refFilterAggRowByRow(tbl, valCol, grpCol, tc.n[0], tc.n[1])
		if got != want {
			t.Fatalf("EvalExpr(%s) mismatch: got=%+v want=%+v", tc.name, got, want)
		}
	}

	// SinkFilterIndices parity.
	idxProg := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(500),
			exprjit.Binary(exprjit.OpGt, 0, 1),
		},
		FilterNode: 2,
		ValueNode:  -1,
		Sink:       exprjit.SinkFilterIndices,
	}
	idxs, cnt, err := exec.EvalFilterIndicesInto(tbl, []int{valCol}, [exprjit.MaxCols][]uint64{}, idxProg)
	if err != nil {
		t.Fatalf("EvalFilterIndicesInto: %v", err)
	}
	wantCnt := uint64(0)
	for i := range rows {
		if tbl.rows.columns.integer(valCol, i, tbl.rows.first) > 500 {
			if idxs[wantCnt] != uint32(i) {
				t.Fatalf("filter index mismatch at %d: got=%d want=%d", wantCnt, idxs[wantCnt], i)
			}
			wantCnt++
		}
	}
	if cnt != wantCnt {
		t.Fatalf("filter count mismatch: got=%d want=%d", cnt, wantCnt)
	}

	// 2. FastRadixGroupSumInto parity (NOT-NULL + NULLs + sparse PK id).
	for _, tc := range []struct {
		name string
		kCol int
		kN   []uint64
		vN   []uint64
	}{
		{"dense_nonull", grpCol, nil, nil},
		{"dense_nullable", grpCol, grpNulls, valNulls},
		{"pk_key_nonull", idCol, nil, nil},
	} {
		got, err := exec.GroupByRadixInto(tbl, tc.kCol, valCol, tc.kN, tc.vN)
		if err != nil {
			t.Fatalf("GroupByRadixInto(%s): %v", tc.name, err)
		}
		want := refGroupByMap(tbl, tc.kCol, valCol, tc.kN, tc.vN)
		if len(got) != len(want) {
			t.Fatalf("GroupByRadixInto(%s) groups=%d want=%d", tc.name, len(got), len(want))
		}
		for _, g := range got {
			w, ok := want[g.Key]
			if !ok || w != g {
				t.Fatalf("GroupByRadixInto(%s) key=%d got=%+v want=%+v", tc.name, g.Key, g, w)
			}
		}
	}

	// Warm 0.00 allocs/run gates across live MemoryFastExecutor operations.
	var r exprjit.EvalResult
	_ = exec.EvalExpr(tbl, []int{valCol, grpCol}, [exprjit.MaxCols][]uint64{}, prog, &r)
	_, _ = exec.GroupByRadixInto(tbl, grpCol, valCol, nil, nil)

	noNulls := [exprjit.MaxCols][]uint64{}
	checks := []struct {
		name string
		fn   func()
	}{
		{"EvalExpr_JIT", func() {
			var res exprjit.EvalResult
			_ = exec.EvalExpr(tbl, []int{valCol, grpCol}, noNulls, prog, &res)
		}},
		{"GroupByRadix", func() {
			_, _ = exec.GroupByRadixInto(tbl, grpCol, valCol, nil, nil)
		}},
	}
	for _, tc := range checks {
		if a := testing.AllocsPerRun(10, tc.fn); a != 0 {
			t.Fatalf("%s warm allocs/run = %v, want 0", tc.name, a)
		}
	}
}

func BenchmarkMemoryFastExec100k(b *testing.B) {
	s := NewMemorySession()
	b.Cleanup(func() { _ = s.Close() })

	const rows = 100_000
	rng := rand.New(rand.NewPCG(777, 888))
	tbl := populateMemoryBenchTable(b, s, "events", rows, rng)

	grpCol := tbl.rows.columns.index("grp")
	valCol := tbl.rows.columns.index("val")

	exec := NewMemoryFastExecutor(exprjit.DefaultCodeCacheBytes)
	b.Cleanup(func() { _ = exec.Close() })

	prog := makeFilterAggProgram()
	noNulls := [exprjit.MaxCols][]uint64{}

	// Warm JIT & scratch once.
	var warmRes exprjit.EvalResult
	for range 5 {
		warmRes = exprjit.EvalResult{}
		_ = exec.EvalExpr(tbl, []int{valCol, grpCol}, noNulls, prog, &warmRes)
	}
	_, _ = exec.GroupByRadixInto(tbl, grpCol, valCol, nil, nil)

	b.Run("FilterAgg_Before_RowScan", func(b *testing.B) {
		for range b.N {
			_ = refFilterAggRowByRow(tbl, valCol, grpCol, nil, nil)
		}
	})
	b.Run("FilterAgg_After_TieredJIT", func(b *testing.B) {
		for range b.N {
			var res exprjit.EvalResult
			_ = exec.EvalExpr(tbl, []int{valCol, grpCol}, noNulls, prog, &res)
		}
	})

	b.Run("GroupBy_Before_MapScan", func(b *testing.B) {
		for range b.N {
			_ = refGroupByMap(tbl, grpCol, valCol, nil, nil)
		}
	})
	b.Run("GroupBy_After_FastRadix", func(b *testing.B) {
		for range b.N {
			_, _ = exec.GroupByRadixInto(tbl, grpCol, valCol, nil, nil)
		}
	})
}

func TestMemoryFastExecutorCompressedPagesAndRadixLargeParity(t *testing.T) {
	s := NewMemorySession()
	t.Cleanup(func() { _ = s.Close() })

	// Build a multi-page table (>4096 rows) covering 2/4/8/16/32/64-bit integer widths and dict text.
	columnExec(t, s, "CREATE TABLE wide(id BIGINT PRIMARY KEY, w2 BIGINT NOT NULL, w4 BIGINT NOT NULL, w8 BIGINT NOT NULL, w16 BIGINT NOT NULL, w32 BIGINT NOT NULL, w64 BIGINT NOT NULL, tag TEXT NOT NULL)")
	ins := runtimePrepare(t, s, "INSERT INTO wide(id,w2,w4,w8,w16,w32,w64,tag) VALUES (?,?,?,?,?,?,?,?)")
	const rows = 5000
	tags := []string{"a", "b", "c", "d"}
	ctx := t.Context()
	for i := range rows {
		args := []any{
			int64(i + 1),
			int64(i & 1),
			int64(i % 7),
			int64((i % 100) - 50),
			int64((i % 10000) - 5000),
			int64((i * 1000) % 1_000_000),
			int64(i) * 1_000_000_000_000,
			tags[i&3],
		}
		if _, err := ins.Exec(ctx, args); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	tbl, _, _ := s.conn.temps.lookup("wide")
	d := tbl.rows.columns
	exec := NewMemoryFastExecutor(exprjit.DefaultCodeCacheBytes)
	t.Cleanup(func() { _ = exec.Close() })

	nullMask := makeNullMask(rows, 99, 13)
	for _, colName := range []string{"w2", "w4", "w8", "w16", "w32", "w64", "tag"} {
		slot := d.index(colName)
		prog := &exprjit.Program{
			NumCols: 1,
			Nodes: []exprjit.Node{
				exprjit.ColRef(0),
				exprjit.ConstI64(1),
				exprjit.Binary(exprjit.OpGe, 0, 1),
			},
			FilterNode: 2,
			ValueNode:  0,
			Sink:       exprjit.SinkMinMaxSumCount,
		}
		idxProg := &exprjit.Program{
			NumCols: 1,
			Nodes: []exprjit.Node{
				exprjit.ColRef(0),
				exprjit.ConstI64(1),
				exprjit.Binary(exprjit.OpGe, 0, 1),
			},
			FilterNode: 2,
			ValueNode:  -1,
			Sink:       exprjit.SinkFilterIndices,
		}
		for _, tc := range []struct {
			name string
			n    [exprjit.MaxCols][]uint64
		}{
			{"nonull", [exprjit.MaxCols][]uint64{}},
			{"nullable", [exprjit.MaxCols][]uint64{0: nullMask}},
		} {
			var got exprjit.EvalResult
			if err := exec.EvalExpr(tbl, []int{slot}, tc.n, prog, &got); err != nil {
				t.Fatalf("%s/%s EvalExpr: %v", colName, tc.name, err)
			}
			var want exprjit.EvalResult
			var idxs []uint32
			for i := range rows {
				if colview.IsNullBit(tc.n[0], i) {
					continue
				}
				var v int64
				if d.fields[slot].text != nil {
					v = int64(d.fields[slot].code(i))
				} else {
					v = d.integer(slot, i, tbl.rows.first)
				}
				if v >= 1 {
					want.Sum += v
					if !want.HasMin {
						want.Min, want.Max, want.HasMin = v, v, true
					} else {
						if v < want.Min {
							want.Min = v
						}
						if v > want.Max {
							want.Max = v
						}
					}
					want.Count++
					idxs = append(idxs, uint32(i))
				}
			}
			if got != want {
				t.Fatalf("%s/%s MinMaxSumCount mismatch: got=%+v want=%+v", colName, tc.name, got, want)
			}
			gotIdxs, gotCnt, err := exec.EvalFilterIndicesInto(tbl, []int{slot}, tc.n, idxProg)
			if err != nil {
				t.Fatalf("%s/%s FilterIndices: %v", colName, tc.name, err)
			}
			if int(gotCnt) != len(idxs) {
				t.Fatalf("%s/%s FilterIndices cnt=%d want=%d", colName, tc.name, gotCnt, len(idxs))
			}
			for j := range idxs {
				if gotIdxs[j] != idxs[j] {
					t.Fatalf("%s/%s FilterIndices[%d]=%d want=%d", colName, tc.name, j, gotIdxs[j], idxs[j])
				}
			}
		}
	}

	// Verify warm 0 allocs on compressed page execution.
	w16 := d.index("w16")
	prog16 := &exprjit.Program{
		NumCols:    1,
		Nodes:      []exprjit.Node{exprjit.ColRef(0), exprjit.ConstI64(1), exprjit.Binary(exprjit.OpGe, 0, 1)},
		FilterNode: 2, ValueNode: 0, Sink: exprjit.SinkMinMaxSumCount,
	}
	var warm exprjit.EvalResult
	_ = exec.EvalExpr(tbl, []int{w16}, [exprjit.MaxCols][]uint64{}, prog16, &warm)
	if a := testing.AllocsPerRun(20, func() {
		var r exprjit.EvalResult
		_ = exec.EvalExpr(tbl, []int{w16}, [exprjit.MaxCols][]uint64{}, prog16, &r)
	}); a != 0 {
		t.Fatalf("compressed page EvalExpr warm allocs=%v, want 0", a)
	}

	// Large GROUP BY (>= 65536 rows) exercises off-heap RadixParallelGroupAggExecutor.
	sLarge := NewMemorySession()
	t.Cleanup(func() { _ = sLarge.Close() })
	rng := rand.New(rand.NewPCG(12345, 67890))
	tblLarge := populateMemoryBenchTable(t, sLarge, "big", 70_000, rng)
	gCol := tblLarge.rows.columns.index("grp")
	vCol := tblLarge.rows.columns.index("val")
	gotGroups, err := exec.GroupByRadixInto(tblLarge, gCol, vCol, nil, nil)
	if err != nil {
		t.Fatalf("GroupByRadixInto large: %v", err)
	}
	wantGroups := refGroupByMap(tblLarge, gCol, vCol, nil, nil)
	if len(gotGroups) != len(wantGroups) {
		t.Fatalf("large groups=%d want=%d", len(gotGroups), len(wantGroups))
	}
	for _, g := range gotGroups {
		if w, ok := wantGroups[g.Key]; !ok || w != g {
			t.Fatalf("large group key=%d got=%+v want=%+v", g.Key, g, w)
		}
	}
}
