package driver

import (
	"encoding/binary"
	"fmt"
	"math"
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

func TestMemoryFastExecZeroDecompOps(t *testing.T) {
	s := NewMemorySession()
	t.Cleanup(func() { _ = s.Close() })

	rng := rand.New(rand.NewPCG(99, 101))
	const rows = 5000
	tbl := populateMemoryBenchTable(t, s, "packed_ev", rows, rng)
	valCol := tbl.rows.columns.index("val")
	grpCol := tbl.rows.columns.index("grp")
	tagCol := tbl.rows.columns.index("tag")
	idCol := tbl.rows.columns.index("id")

	exec := NewMemoryFastExecutor(exprjit.DefaultCodeCacheBytes)
	t.Cleanup(func() { _ = exec.Close() })

	// 1. Auto OpColRefBitPacked over dictionary-encoded text column (tag: 8 distinct codes).
	dictProg := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(3),
			exprjit.Binary(exprjit.OpGe, 0, 1),
		},
		FilterNode: 2,
		ValueNode:  0,
		Sink:       exprjit.SinkMinMaxSumCount,
	}
	var gotDict exprjit.EvalResult
	for range 6 {
		gotDict = exprjit.EvalResult{}
		if err := exec.EvalExpr(tbl, []int{tagCol}, [exprjit.MaxCols][]uint64{}, dictProg, &gotDict); err != nil {
			t.Fatalf("dict EvalExpr: %v", err)
		}
	}
	var wantDict exprjit.EvalResult
	for i := range rows {
		code := int64(tbl.rows.columns.fields[tagCol].code(i))
		if code >= 3 {
			wantDict.Sum += code
			if !wantDict.HasMin {
				wantDict.Min, wantDict.Max, wantDict.HasMin = code, code, true
			} else {
				wantDict.Min = min(wantDict.Min, code)
				wantDict.Max = max(wantDict.Max, code)
			}
			wantDict.Count++
		}
	}
	if gotDict != wantDict {
		t.Fatalf("OpColRefBitPacked mismatch: got=%+v want=%+v", gotDict, wantDict)
	}

	// Verify OpColRefBitPacked produced zero decoded []int64 buffer allocations.
	if exec.cols[0] != nil || exec.cols[1] != nil {
		t.Fatalf("expected zero unpacked []int64 decode buffers after dict EvalExpr")
	}
	if a := testing.AllocsPerRun(10, func() {
		var r exprjit.EvalResult
		if err := exec.EvalExpr(tbl, []int{tagCol}, [exprjit.MaxCols][]uint64{}, dictProg, &r); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("OpColRefBitPacked warm allocs/run = %v, want 0", a)
	}

	// 1b. Auto OpColRefZigZagW over signed integer column (val) with zero []int64 decoding.
	zzProg := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(100),
			exprjit.Binary(exprjit.OpGt, 0, 1),
		},
		FilterNode: 2,
		ValueNode:  0,
		Sink:       exprjit.SinkMinMaxSumCount,
	}
	var gotZZ exprjit.EvalResult
	for range 6 {
		gotZZ = exprjit.EvalResult{}
		if err := exec.EvalExpr(tbl, []int{valCol}, [exprjit.MaxCols][]uint64{}, zzProg, &gotZZ); err != nil {
			t.Fatalf("zigzag EvalExpr: %v", err)
		}
	}
	var wantZZ exprjit.EvalResult
	for i := range rows {
		v := tbl.rows.columns.integer(valCol, i, tbl.rows.first)
		if v > 100 {
			wantZZ.Sum += v
			if !wantZZ.HasMin {
				wantZZ.Min, wantZZ.Max, wantZZ.HasMin = v, v, true
			} else {
				wantZZ.Min = min(wantZZ.Min, v)
				wantZZ.Max = max(wantZZ.Max, v)
			}
			wantZZ.Count++
		}
	}
	if gotZZ != wantZZ {
		t.Fatalf("OpColRefZigZagW mismatch: got=%+v want=%+v", gotZZ, wantZZ)
	}
	if exec.cols[0] != nil || exec.cols[1] != nil {
		t.Fatalf("expected zero unpacked []int64 decode buffers after zigzag EvalExpr")
	}
	if a := testing.AllocsPerRun(10, func() {
		var r exprjit.EvalResult
		if err := exec.EvalExpr(tbl, []int{valCol}, [exprjit.MaxCols][]uint64{}, zzProg, &r); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("OpColRefZigZagW warm allocs/run = %v, want 0", a)
	}

	// 1c. 11-node multi-width ZigZagW program (val > 100 AND grp BETWEEN 10 AND 50,
	// value val*3 + grp, SinkMinMaxSumCount) runs directly over packed columns
	// without fitsCompressedPinnedAllPages workaround, zero []int64 decode buffers,
	// and 0 B/op, 0 allocs/op warm.
	valW := tbl.rows.columns.fields[valCol].pages[0].width
	grpW := tbl.rows.columns.fields[grpCol].pages[0].width
	if valW == grpW {
		t.Fatalf("expected multi-width packed columns (val=%d, grp=%d)", valW, grpW)
	}
	multiProg := makeFilterAggProgram()
	if len(multiProg.Nodes) != 11 {
		t.Fatalf("expected 11-node program, got %d", len(multiProg.Nodes))
	}
	multiExec := NewMemoryFastExecutor(exprjit.DefaultCodeCacheBytes)
	t.Cleanup(func() { _ = multiExec.Close() })
	var gotMulti exprjit.EvalResult
	if err := multiExec.EvalExpr(tbl, []int{valCol, grpCol}, [exprjit.MaxCols][]uint64{}, multiProg, &gotMulti); err != nil {
		t.Fatalf("multi-width ZigZagW EvalExpr: %v", err)
	}
	wantMulti := refFilterAggRowByRow(tbl, valCol, grpCol, nil, nil)
	if gotMulti != wantMulti {
		t.Fatalf("multi-width ZigZagW mismatch: got=%+v want=%+v", gotMulti, wantMulti)
	}
	if multiExec.cols[0] != nil || multiExec.cols[1] != nil {
		t.Fatalf("expected zero unpacked []int64 decode buffers after multi-width ZigZagW EvalExpr")
	}
	if a := testing.AllocsPerRun(10, func() {
		var r exprjit.EvalResult
		if err := multiExec.EvalExpr(tbl, []int{valCol, grpCol}, [exprjit.MaxCols][]uint64{}, multiProg, &r); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("multi-width ZigZagW warm allocs/run = %v, want 0", a)
	}

	// 2. OpColRefFOR direct packed execution via EvalPacked (width=8 and width=16).
	const forRows = 4096
	forBase8 := int64(1000)
	buf8 := make([]byte, forRows)
	var wantFOR8 exprjit.EvalResult
	for i := range forRows {
		code := uint8((i*37 + 11) & 0xFF)
		buf8[i] = code
		v := forBase8 + int64(code)
		if v >= 1100 && v <= 1200 {
			wantFOR8.Sum += v
			wantFOR8.Count++
		}
	}
	progFOR8 := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.ColRefFOR(0, 8, forBase8),
			exprjit.ConstI64(1100),
			exprjit.ConstI64(1200),
			exprjit.Ternary(exprjit.OpBetween, 0, 1, 2),
		},
		FilterNode: 3,
		ValueNode:  0,
		Sink:       exprjit.SinkSumI64,
	}
	var gotFOR8 exprjit.EvalResult
	for range 6 {
		gotFOR8 = exprjit.EvalResult{}
		if err := exec.EvalPacked([exprjit.MaxCols][]byte{0: buf8}, forRows, [exprjit.MaxCols][]uint64{}, progFOR8, &gotFOR8); err != nil {
			t.Fatalf("EvalPacked FOR8: %v", err)
		}
	}
	if gotFOR8 != wantFOR8 {
		t.Fatalf("OpColRefFOR(8) mismatch: got=%+v want=%+v", gotFOR8, wantFOR8)
	}
	if a := testing.AllocsPerRun(10, func() {
		var r exprjit.EvalResult
		if err := exec.EvalPacked([exprjit.MaxCols][]byte{0: buf8}, forRows, [exprjit.MaxCols][]uint64{}, progFOR8, &r); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("OpColRefFOR(8) warm allocs/run = %v, want 0", a)
	}

	forBase16 := int64(-5000)
	buf16 := make([]byte, forRows*2)
	var wantFOR16 exprjit.EvalResult
	for i := range forRows {
		code := uint16((i*251 + 19) & 0xFFFF)
		binary.LittleEndian.PutUint16(buf16[i*2:], code)
		v := forBase16 + int64(code)
		if v > 0 {
			wantFOR16.Sum += v
			wantFOR16.Count++
		}
	}
	progFOR16 := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.ColRefFOR(0, 16, forBase16),
			exprjit.ConstI64(0),
			exprjit.Binary(exprjit.OpGt, 0, 1),
		},
		FilterNode: 2,
		ValueNode:  0,
		Sink:       exprjit.SinkSumI64,
	}
	var gotFOR16 exprjit.EvalResult
	for range 6 {
		gotFOR16 = exprjit.EvalResult{}
		if err := exec.EvalPacked([exprjit.MaxCols][]byte{0: buf16}, forRows, [exprjit.MaxCols][]uint64{}, progFOR16, &gotFOR16); err != nil {
			t.Fatalf("EvalPacked FOR16: %v", err)
		}
	}
	if gotFOR16 != wantFOR16 {
		t.Fatalf("OpColRefFOR(16) mismatch: got=%+v want=%+v", gotFOR16, wantFOR16)
	}

	// 3. Fallback verification: primary key column (id) and 64-bit integer width.
	var gotPK exprjit.EvalResult
	pkProg := makeFilterAggProgram()
	if err := exec.EvalExpr(tbl, []int{valCol, idCol}, [exprjit.MaxCols][]uint64{}, pkProg, &gotPK); err != nil {
		t.Fatalf("EvalExpr PK fallback: %v", err)
	}
	wantPK := refFilterAggRowByRow(tbl, valCol, idCol, nil, nil)
	if gotPK != wantPK {
		t.Fatalf("PK fallback mismatch: got=%+v want=%+v", gotPK, wantPK)
	}

	// Insert a 64-bit outlier to force page width 64 fallback on val.
	ins := runtimePrepare(t, s, "INSERT INTO packed_ev(id,grp,val,ts,tag) VALUES (?,?,?,?,?)")
	if _, err := ins.Exec(t.Context(), []any{int64(rows + 1), int64(25), int64(math.MaxInt32) * 4, int64(99999), "alpha"}); err != nil {
		t.Fatalf("insert wide row: %v", err)
	}
	tbl2, _, _ := s.conn.temps.lookup("packed_ev")
	var gotWide exprjit.EvalResult
	if err := exec.EvalExpr(tbl2, []int{valCol, grpCol}, [exprjit.MaxCols][]uint64{}, pkProg, &gotWide); err != nil {
		t.Fatalf("EvalExpr width-64 fallback: %v", err)
	}
	wantWide := refFilterAggRowByRow(tbl2, valCol, grpCol, nil, nil)
	if gotWide != wantWide {
		t.Fatalf("width-64 fallback mismatch: got=%+v want=%+v", gotWide, wantWide)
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
