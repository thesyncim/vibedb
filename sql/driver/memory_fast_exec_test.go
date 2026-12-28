package driver

import (
	"fmt"
	"math"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/pipe"
	"github.com/thesyncim/vibedb/query"
)

func memFastRaceEnabled() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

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
		if isRowNull(valNulls, i) || isRowNull(grpNulls, i) {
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
		if isRowNull(keyNulls, i) || isRowNull(valNulls, i) {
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

func refASOFNaive(lPart, lTS, rPart, rTS []int64, dir query.ASOFDirection, tol int64) []int32 {
	out := make([]int32, len(lTS))
	hasTol := tol >= 0
	tolU := uint64(tol)
	for i, lt := range lTS {
		lp := int64(0)
		if lPart != nil {
			lp = lPart[i]
		}
		best := int32(-1)
		var bestDist uint64
		for j, rt := range rTS {
			if rPart != nil && rPart[j] != lp {
				continue
			}
			switch dir {
			case query.ASOFBackward:
				if rt <= lt {
					d := uint64(lt) - uint64(rt)
					if !hasTol || d <= tolU {
						best = int32(j)
					}
				}
			case query.ASOFForward:
				if rt >= lt {
					d := uint64(rt) - uint64(lt)
					if !hasTol || d <= tolU {
						best = int32(j)
						goto nextLeft
					}
				}
			case query.ASOFNearest:
				var d uint64
				if rt <= lt {
					d = uint64(lt) - uint64(rt)
				} else {
					d = uint64(rt) - uint64(lt)
				}
				if hasTol && d > tolU {
					continue
				}
				if best < 0 || d < bestDist || (d == bestDist && rt <= lt) {
					best = int32(j)
					bestDist = d
				}
			}
		}
	nextLeft:
		out[i] = best
	}
	return out
}

func refSlidingMinMaxNaive(vals []int64, width int) ([]int64, []int64) {
	mins := make([]int64, len(vals))
	maxs := make([]int64, len(vals))
	for i := range vals {
		start := max(0, i-width+1)
		mn, mx := vals[start], vals[start]
		for j := start + 1; j <= i; j++ {
			if vals[j] < mn {
				mn = vals[j]
			}
			if vals[j] > mx {
				mx = vals[j]
			}
		}
		mins[i], maxs[i] = mn, mx
	}
	return mins, maxs
}

func TestMemoryFastExecParityAndZeroAllocs(t *testing.T) {
	s := NewMemorySession()
	t.Cleanup(func() { _ = s.Close() })

	rng := rand.New(rand.NewPCG(2026, 4242))
	const rows = 5000
	tbl := populateMemoryBenchTable(t, s, "events", rows, rng)
	idCol := tbl.columnIndex("id")
	grpCol := tbl.columnIndex("grp")
	valCol := tbl.columnIndex("val")
	tsCol := tbl.columnIndex("ts")
	tagCol := tbl.columnIndex("tag")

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

	// 3. HLL16K COUNT(DISTINCT) parity (int64 + dict text + NULLs).
	estID, err := exec.ApproxCountDistinct(tbl, idCol, nil)
	if err != nil {
		t.Fatalf("ApproxCountDistinct(id): %v", err)
	}
	relErr := math.Abs(float64(estID)-float64(rows)) / float64(rows)
	if relErr > 0.03 {
		t.Fatalf("HLL16K id estimate=%d want~%d (relErr=%.4f)", estID, rows, relErr)
	}
	estTag, err := exec.ApproxCountDistinct(tbl, tagCol, valNulls)
	if err != nil {
		t.Fatalf("ApproxCountDistinct(tag): %v", err)
	}
	if estTag != 8 {
		t.Fatalf("HLL16K dict tag estimate=%d want=8", estTag)
	}

	// 4. DDSketch PERCENTILE_CONT accuracy vs exact sorted quantile (with NULLs).
	nonNullVals := make([]int64, 0, rows)
	for i := range rows {
		if !isRowNull(valNulls, i) {
			nonNullVals = append(nonNullVals, tbl.rows.columns.integer(valCol, i, tbl.rows.first))
		}
	}
	slices.Sort(nonNullVals)
	for _, q := range []float64{0.50, 0.95, 0.99} {
		got, ok, err := exec.PercentileCont(tbl, valCol, valNulls, q)
		if err != nil || !ok {
			t.Fatalf("PercentileCont(%.2f): err=%v ok=%v", q, err, ok)
		}
		want := float64(nonNullVals[int(q*float64(len(nonNullVals)-1))])
		tol := math.Max(15.0, math.Abs(want)*0.025)
		if math.Abs(got-want) > tol {
			t.Fatalf("DDSketch q=%.2f got=%.2f want=%.2f (tol=%.2f)", q, got, want, tol)
		}
	}

	// 5. ASOFJoinInto exact parity (single-partition + multi-partition + tolerance).
	s2 := NewMemorySession()
	t.Cleanup(func() { _ = s2.Close() })
	leftT := populateMemoryBenchTable(t, s2, "left_ticks", 250, rand.New(rand.NewPCG(1, 2)))
	rightT := populateMemoryBenchTable(t, s2, "right_quotes", 200, rand.New(rand.NewPCG(3, 4)))
	lTS, _ := leftT.rows.decodeInt64ColumnInto(leftT.columnIndex("ts"), nil)
	rTS, _ := rightT.rows.decodeInt64ColumnInto(rightT.columnIndex("ts"), nil)
	for _, dir := range []query.ASOFDirection{query.ASOFBackward, query.ASOFForward, query.ASOFNearest} {
		for _, tol := range []int64{-1, 0, 15} {
			got, err := exec.ASOFJoinInto(leftT, -1, leftT.columnIndex("ts"), rightT, -1, rightT.columnIndex("ts"), dir, tol)
			if err != nil {
				t.Fatalf("ASOFJoinInto(dir=%d tol=%d): %v", dir, tol, err)
			}
			want := refASOFNaive(nil, lTS, nil, rTS, dir, tol)
			if !slices.Equal(got, want) {
				t.Fatalf("ASOFJoinInto(dir=%d tol=%d) mismatch", dir, tol)
			}
		}
	}
	// Multi-partition ASOF join using sorted id/50 as partition key.
	columnExec(t, s2, "CREATE TABLE lp(id BIGINT PRIMARY KEY, part BIGINT NOT NULL, ts BIGINT NOT NULL)")
	columnExec(t, s2, "CREATE TABLE rp(id BIGINT PRIMARY KEY, part BIGINT NOT NULL, ts BIGINT NOT NULL)")
	insLP := runtimePrepare(t, s2, "INSERT INTO lp(id,part,ts) VALUES (?,?,?)")
	insRP := runtimePrepare(t, s2, "INSERT INTO rp(id,part,ts) VALUES (?,?,?)")
	for i := range 120 {
		_, _ = insLP.Exec(t.Context(), []any{int64(i + 1), int64(i / 30), int64((i % 30) * 10)})
		if i < 90 {
			_, _ = insRP.Exec(t.Context(), []any{int64(i + 1), int64(i / 30), int64((i%30)*10 + 3)})
		}
	}
	lpTbl, _, _ := s2.conn.temps.lookup("lp")
	rpTbl, _, _ := s2.conn.temps.lookup("rp")
	lpPart, _ := lpTbl.rows.decodeInt64ColumnInto(lpTbl.columnIndex("part"), nil)
	lpTS, _ := lpTbl.rows.decodeInt64ColumnInto(lpTbl.columnIndex("ts"), nil)
	rpPart, _ := rpTbl.rows.decodeInt64ColumnInto(rpTbl.columnIndex("part"), nil)
	rpTS, _ := rpTbl.rows.decodeInt64ColumnInto(rpTbl.columnIndex("ts"), nil)
	gotMP, err := exec.ASOFJoinInto(lpTbl, lpTbl.columnIndex("part"), lpTbl.columnIndex("ts"), rpTbl, rpTbl.columnIndex("part"), rpTbl.columnIndex("ts"), query.ASOFBackward, 20)
	if err != nil {
		t.Fatalf("multi-part ASOFJoinInto: %v", err)
	}
	wantMP := refASOFNaive(lpPart, lpTS, rpPart, rpTS, query.ASOFBackward, 20)
	if !slices.Equal(gotMP, wantMP) {
		t.Fatalf("multi-part ASOF mismatch")
	}

	// 6. SlidingMinMaxInto exact parity.
	gotMin, gotMax, err := exec.SlidingMinMaxInto(leftT, leftT.columnIndex("val"), 16)
	if err != nil {
		t.Fatalf("SlidingMinMaxInto: %v", err)
	}
	lVal, _ := leftT.rows.decodeInt64ColumnInto(leftT.columnIndex("val"), nil)
	wantMin, wantMax := refSlidingMinMaxNaive(lVal, 16)
	if !slices.Equal(gotMin, wantMin) || !slices.Equal(gotMax, wantMax) {
		t.Fatalf("SlidingMinMaxInto mismatch")
	}

	// Warm 0.00 allocs/run gates across ALL 6 operations!
	// Prime scratch buffers once before measuring.
	var r exprjit.EvalResult
	_ = exec.EvalExpr(tbl, []int{valCol, grpCol}, [exprjit.MaxCols][]uint64{}, prog, &r)
	_, _ = exec.GroupByRadixInto(tbl, grpCol, valCol, nil, nil)
	_, _ = exec.ApproxCountDistinct(tbl, idCol, nil)
	_, _, _ = exec.PercentileCont(tbl, valCol, nil, 0.95)
	_, _ = exec.ASOFJoinInto(leftT, -1, tsCol, rightT, -1, tsCol, query.ASOFBackward, -1)
	_, _, _ = exec.SlidingMinMaxInto(tbl, valCol, 64)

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
		{"HLL16K", func() {
			_, _ = exec.ApproxCountDistinct(tbl, idCol, nil)
		}},
		{"DDSketch", func() {
			_, _, _ = exec.PercentileCont(tbl, valCol, nil, 0.95)
		}},
		{"ASOFJoin", func() {
			_, _ = exec.ASOFJoinInto(leftT, -1, tsCol, rightT, -1, tsCol, query.ASOFBackward, -1)
		}},
		{"SlidingMinMax", func() {
			_, _, _ = exec.SlidingMinMaxInto(tbl, valCol, 64)
		}},
	}
	for _, tc := range checks {
		if a := testing.AllocsPerRun(10, tc.fn); a != 0 {
			t.Fatalf("%s warm allocs/run = %v, want 0", tc.name, a)
		}
	}
	_ = tsCol
}

func BenchmarkMemoryFastExec100k(b *testing.B) {
	s := NewMemorySession()
	b.Cleanup(func() { _ = s.Close() })

	const rows = 100_000
	rng := rand.New(rand.NewPCG(777, 888))
	tbl := populateMemoryBenchTable(b, s, "events", rows, rng)
	rightT := populateMemoryBenchTable(b, s, "quotes", 10_000, rand.New(rand.NewPCG(999, 111)))

	grpCol := tbl.columnIndex("grp")
	valCol := tbl.columnIndex("val")
	idCol := tbl.columnIndex("id")
	tsCol := tbl.columnIndex("ts")
	rTSCol := rightT.columnIndex("ts")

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
	_, _ = exec.ApproxCountDistinct(tbl, idCol, nil)
	_, _, _ = exec.PercentileCont(tbl, valCol, nil, 0.95)
	_, _ = exec.ASOFJoinInto(tbl, -1, tsCol, rightT, -1, rTSCol, query.ASOFBackward, -1)
	_, _, _ = exec.SlidingMinMaxInto(tbl, valCol, 64)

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

	b.Run("CountDistinct_Before_Map", func(b *testing.B) {
		d := tbl.rows.columns
		first := tbl.rows.first
		for range b.N {
			seen := make(map[int64]struct{}, 1024)
			for i := range rows {
				seen[d.integer(idCol, i, first)] = struct{}{}
			}
			_ = len(seen)
		}
	})
	b.Run("CountDistinct_After_HLL16K", func(b *testing.B) {
		for range b.N {
			_, _ = exec.ApproxCountDistinct(tbl, idCol, nil)
		}
	})

	b.Run("Percentile_Before_Sort", func(b *testing.B) {
		d := tbl.rows.columns
		first := tbl.rows.first
		buf := make([]int64, rows)
		for range b.N {
			for i := range rows {
				buf[i] = d.integer(valCol, i, first)
			}
			slices.Sort(buf)
			_ = buf[int(math.Floor(0.95*float64(rows-1)))]
		}
	})
	b.Run("Percentile_After_DDSketch", func(b *testing.B) {
		for range b.N {
			_, _, _ = exec.PercentileCont(tbl, valCol, nil, 0.95)
		}
	})

	b.Run("ASOF_After_TwoPointer100kx10k", func(b *testing.B) {
		for range b.N {
			_, _ = exec.ASOFJoinInto(tbl, -1, tsCol, rightT, -1, rTSCol, query.ASOFBackward, -1)
		}
	})

	valsCopy, _ := tbl.rows.decodeInt64ColumnInto(valCol, nil)
	b.Run("SlidingMinMax64_Before_Naive", func(b *testing.B) {
		for range b.N {
			_, _ = refSlidingMinMaxNaive(valsCopy, 64)
		}
	})
	b.Run("SlidingMinMax64_After_LemireDeque", func(b *testing.B) {
		for range b.N {
			_, _, _ = exec.SlidingMinMaxInto(tbl, valCol, 64)
		}
	})
}
