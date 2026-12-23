package driver

import (
	"fmt"
	"math"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/codec"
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
	idCol := ColumnIndex(tbl, "id")
	grpCol := ColumnIndex(tbl, "grp")
	valCol := ColumnIndex(tbl, "val")
	tsCol := ColumnIndex(tbl, "ts")
	tagCol := ColumnIndex(tbl, "tag")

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
	lTS, _ := leftT.rows.decodeInt64ColumnInto(ColumnIndex(leftT, "ts"), nil)
	rTS, _ := rightT.rows.decodeInt64ColumnInto(ColumnIndex(rightT, "ts"), nil)
	for _, dir := range []query.ASOFDirection{query.ASOFBackward, query.ASOFForward, query.ASOFNearest} {
		for _, tol := range []int64{-1, 0, 15} {
			got, err := exec.ASOFJoinInto(leftT, -1, ColumnIndex(leftT, "ts"), rightT, -1, ColumnIndex(rightT, "ts"), dir, tol)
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
	lpPart, _ := lpTbl.rows.decodeInt64ColumnInto(ColumnIndex(lpTbl, "part"), nil)
	lpTS, _ := lpTbl.rows.decodeInt64ColumnInto(ColumnIndex(lpTbl, "ts"), nil)
	rpPart, _ := rpTbl.rows.decodeInt64ColumnInto(ColumnIndex(rpTbl, "part"), nil)
	rpTS, _ := rpTbl.rows.decodeInt64ColumnInto(ColumnIndex(rpTbl, "ts"), nil)
	gotMP, err := exec.ASOFJoinInto(lpTbl, ColumnIndex(lpTbl, "part"), ColumnIndex(lpTbl, "ts"), rpTbl, ColumnIndex(rpTbl, "part"), ColumnIndex(rpTbl, "ts"), query.ASOFBackward, 20)
	if err != nil {
		t.Fatalf("multi-part ASOFJoinInto: %v", err)
	}
	wantMP := refASOFNaive(lpPart, lpTS, rpPart, rpTS, query.ASOFBackward, 20)
	if !slices.Equal(gotMP, wantMP) {
		t.Fatalf("multi-part ASOF mismatch")
	}

	// 6. SlidingMinMaxInto exact parity.
	gotMin, gotMax, err := exec.SlidingMinMaxInto(leftT, ColumnIndex(leftT, "val"), 16)
	if err != nil {
		t.Fatalf("SlidingMinMaxInto: %v", err)
	}
	lVal, _ := leftT.rows.decodeInt64ColumnInto(ColumnIndex(leftT, "val"), nil)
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

	grpCol := ColumnIndex(tbl, "grp")
	valCol := ColumnIndex(tbl, "val")
	idCol := ColumnIndex(tbl, "id")
	tsCol := ColumnIndex(tbl, "ts")
	rTSCol := ColumnIndex(rightT, "ts")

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

func TestMemoryFastExecUnifiedEnginesParityAndZeroAllocs(t *testing.T) {
	s := NewMemorySession()
	t.Cleanup(func() { _ = s.Close() })

	const rows = 4096
	rng := rand.New(rand.NewPCG(202612, 999111))
	tbl := populateMemoryBenchTable(t, s, "u_events", rows, rng)
	rightT := populateMemoryBenchTable(t, s, "u_right", 512, rand.New(rand.NewPCG(1234, 5678)))
	idCol := ColumnIndex(tbl, "id")
	grpCol := ColumnIndex(tbl, "grp")
	valCol := ColumnIndex(tbl, "val")
	tagCol := ColumnIndex(tbl, "tag")
	rTagCol := ColumnIndex(rightT, "tag")

	exec := NewMemoryFastExecutor(exprjit.DefaultCodeCacheBytes)
	t.Cleanup(func() { _ = exec.Close() })

	// 1. Zone-map PartialEvalInto: BlockSkip + BlockAllMatch + BlockPartial.
	zProg := &exprjit.Program{
		NumCols: 2,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.ConstI64(100),
			exprjit.Binary(exprjit.OpGt, 0, 1),
			exprjit.ColRef(1),
		},
		FilterNode: 2,
		ValueNode:  3,
		Sink:       exprjit.SinkSumI64,
	}
	var zRes exprjit.EvalResult
	st, err := exec.EvalExprWithZoneMap(tbl, []int{valCol, grpCol}, [exprjit.MaxCols][]uint64{},
		[]exprjit.ColRange{{Min: -500, Max: 50}, {Min: 0, Max: 63}}, zProg, &zRes)
	if err != nil || st != exprjit.BlockSkip || zRes.Count != 0 {
		t.Fatalf("expected BlockSkip: st=%v err=%v res=%+v", st, err, zRes)
	}
	st, err = exec.EvalExprWithZoneMap(tbl, []int{valCol, grpCol}, [exprjit.MaxCols][]uint64{},
		[]exprjit.ColRange{{Min: 101, Max: 999}, {Min: 0, Max: 63}}, zProg, &zRes)
	if err != nil || st != exprjit.BlockAllMatch || zRes.Count != rows {
		t.Fatalf("expected BlockAllMatch: st=%v err=%v res=%+v", st, err, zRes)
	}
	rngVal, ok := exec.ComputeColumnRange(tbl, valCol, nil)
	if !ok || rngVal.Min >= rngVal.Max {
		t.Fatalf("unexpected ComputeColumnRange: %+v ok=%v", rngVal, ok)
	}

	// 2. OpInBitset64 + OpBitsetLookup semi-join probe.
	const inMask = uint64(0b10101010) // grp in {1, 3, 5, 7}
	inProg := &exprjit.Program{
		NumCols: 2,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.InBitset64(0, 0, inMask),
			exprjit.ColRef(1),
		},
		FilterNode: 1,
		ValueNode:  2,
		Sink:       exprjit.SinkSumI64,
	}
	var inRes exprjit.EvalResult
	if err := exec.EvalExpr(tbl, []int{grpCol, valCol}, [exprjit.MaxCols][]uint64{}, inProg, &inRes); err != nil {
		t.Fatalf("OpInBitset64: %v", err)
	}
	var wantInCnt uint64
	var wantInSum int64
	for i := range rows {
		g := tbl.rows.columns.integer(grpCol, i, tbl.rows.first)
		if g >= 0 && g < 64 && (inMask&(1<<uint(g))) != 0 {
			wantInCnt++
			wantInSum += tbl.rows.columns.integer(valCol, i, tbl.rows.first)
		}
	}
	if inRes.Count != wantInCnt || inRes.Sum != wantInSum {
		t.Fatalf("OpInBitset64 mismatch: got=%+v want=(cnt=%d,sum=%d)", inRes, wantInCnt, wantInSum)
	}

	bitset := make([]uint64, 1)
	bitset[0] = (1 << 2) | (1 << 10) | (1 << 20)
	bsProg := &exprjit.Program{
		NumCols: 2,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.BitsetLookup(0),
			exprjit.ColRef(1),
		},
		FilterNode: 1,
		ValueNode:  2,
		Sink:       exprjit.SinkSumI64,
	}
	var bsRes exprjit.EvalResult
	if err := exec.EvalSemiJoinBitset(tbl, []int{grpCol, valCol}, [exprjit.MaxCols][]uint64{}, bitset, 64, bsProg, &bsRes); err != nil {
		t.Fatalf("OpBitsetLookup: %v", err)
	}
	var wantBSCnt uint64
	var wantBSSum int64
	for i := range rows {
		g := tbl.rows.columns.integer(grpCol, i, tbl.rows.first)
		if g == 2 || g == 10 || g == 20 {
			wantBSCnt++
			wantBSSum += tbl.rows.columns.integer(valCol, i, tbl.rows.first)
		}
	}
	if bsRes.Count != wantBSCnt || bsRes.Sum != wantBSSum {
		t.Fatalf("OpBitsetLookup mismatch: got=%+v want=(cnt=%d,sum=%d)", bsRes, wantBSCnt, wantBSSum)
	}

	// 3. Float64 NEON/AVX2 SinkSumF64.
	fVals := make([]float64, rows)
	var wantF64Sum float64
	var wantF64Cnt uint64
	for i := range rows {
		fVals[i] = float64(i%200) * 0.25
		if fVals[i] > 10.0 {
			wantF64Cnt++
			wantF64Sum += fVals[i]
		}
	}
	fProg := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.F64ColRef(0),
			exprjit.F64Const(10.0),
			exprjit.Binary(exprjit.OpF64Gt, 0, 1),
		},
		FilterNode: 2,
		ValueNode:  0,
		Sink:       exprjit.SinkSumF64,
	}
	var fCols [exprjit.MaxCols][]float64
	fCols[0] = fVals
	var fRes exprjit.EvalResult
	if err := exec.EvalF64Expr(fCols, rows, [exprjit.MaxCols][]uint64{}, fProg, &fRes); err != nil {
		t.Fatalf("EvalF64Expr: %v", err)
	}
	if fRes.Count != wantF64Cnt || math.Abs(fRes.SumF64-wantF64Sum) > 1e-6 {
		t.Fatalf("EvalF64Expr mismatch: got=(cnt=%d,sum=%.4f) want=(%d,%.4f)", fRes.Count, fRes.SumF64, wantF64Cnt, wantF64Sum)
	}

	// 4. Packed uint8 direct SIMD over dictionary-encoded tag column (width=8? create 20-tag table or check page width).
	tagW := tbl.rows.columns.fields[tagCol].pages[0].width
	if tagW == 8 || tagW == 16 {
		pq := exprjit.PackedQuery{Width: tagW, Op: exprjit.OpEq, C0: 1, Sink: exprjit.SinkCount}
		var pRes exprjit.EvalResult
		_, used, err := exec.EvalPackedColumnInto(tbl, tagCol, pq, &pRes)
		if err != nil {
			t.Fatalf("EvalPackedColumnInto: %v", err)
		}
		if used {
			var want uint64
			for i := range rows {
				if tbl.rows.columns.fields[tagCol].code(i) == 1 {
					want++
				}
			}
			if pRes.Count != want {
				t.Fatalf("EvalPackedColumnInto count=%d want=%d", pRes.Count, want)
			}
		}
	}
	// Dedicated 16-tag uint8 table guaranteeing width == 8 for direct packed SIMD.
	columnExec(t, s, "CREATE TABLE p8(id BIGINT PRIMARY KEY, code BIGINT NOT NULL)")
	insP8 := runtimePrepare(t, s, "INSERT INTO p8(id,code) VALUES (?,?)")
	for i := range 512 {
		_, _ = insP8.Exec(t.Context(), []any{int64(i + 1), int64(i % 100)})
	}
	p8Tbl, _, _ := s.conn.temps.lookup("p8")
	pq8 := exprjit.PackedQuery{Width: 8, Op: exprjit.OpBetween, C0: 20, C1: 60, Sink: exprjit.SinkCount}
	var p8Res exprjit.EvalResult
	_, p8Used, err := exec.EvalPackedColumnInto(p8Tbl, ColumnIndex(p8Tbl, "code"), pq8, &p8Res)
	if err != nil || !p8Used {
		t.Fatalf("EvalPackedColumnInto p8: used=%v err=%v", p8Used, err)
	}
	var wantP8 uint64
	for i := range 512 {
		// zigzag(i%100) is stored directly in p8.code; verify exact parity with stored raw byte
		raw := p8Tbl.rows.columns.fields[ColumnIndex(p8Tbl, "code")].code(i)
		if int64(raw) >= 20 && int64(raw) <= 60 {
			wantP8++
		}
	}
	if p8Res.Count != wantP8 {
		t.Fatalf("EvalPackedColumnInto p8 count=%d want=%d", p8Res.Count, wantP8)
	}

	// 5. Compressed-domain RLE, DictDomainEquiJoin, and FORRange.
	runs := []pipe.RLEGroupRun{
		{GroupCode: 1, Val: 10, RunLen: 100},
		{GroupCode: 2, Val: -5, RunLen: 50},
		{GroupCode: 1, Val: 20, RunLen: 10},
	}
	rleOut := exec.RLEGroupSumCountMinMaxInto(runs)
	if len(rleOut) != 2 {
		t.Fatalf("RLE len=%d want 2", len(rleOut))
	}
	djCnt, err := exec.DictDomainEquiJoinCountInto(tbl, tagCol, -1, rightT, rTagCol, -1)
	if err != nil {
		t.Fatalf("DictDomainEquiJoinCountInto: %v", err)
	}
	djPairs, err := exec.DictDomainEquiJoinInto(tbl, tagCol, -1, rightT, rTagCol, -1)
	if err != nil || uint64(len(djPairs)) != djCnt {
		t.Fatalf("DictDomainEquiJoinInto pairs=%d cnt=%d err=%v", len(djPairs), djCnt, err)
	}
	// Exact cross-check: 8 balanced tags => (4096/8)*(512/8)*8 = 262,144 matches.
	if djCnt != 262144 {
		t.Fatalf("DictDomainEquiJoinCountInto=%d want=262144", djCnt)
	}
	forU16 := []uint16{0, 10, 20, 30, 40, 50}
	forRes := FORRangeSumCountU16Into(forU16, 1000, nil, 1010, 1040)
	if forRes.Count != 4 || forRes.Sum != 4100 || forRes.Min != 1010 || forRes.Max != 1040 {
		t.Fatalf("FORRangeSumCountU16Into=%+v", forRes)
	}

	// 6. DPhyp hypergraph join planner.
	hg := &query.HyperGraph{
		Relations: []query.HyperRelation{
			{Name: "orders", Rows: 10000, Width: 64, PKColID: 1},
			{Name: "customers", Rows: 1000, Width: 48, PKColID: 1},
			{Name: "items", Rows: 50000, Width: 32, PKColID: 1},
		},
		Edges: []query.HyperEdge{
			{LeftRel: 0, RightRel: 1, LeftCol: 2, RightCol: 1, LeftNDV: 1000, RightNDV: 1000, EquiJoin: true},
			{LeftRel: 0, RightRel: 2, LeftCol: 1, RightCol: 2, LeftNDV: 10000, RightNDV: 10000, EquiJoin: true},
		},
	}
	plan, err := exec.PlanJoinHypergraph(hg)
	if err != nil || plan.Root < 0 || plan.EstRows <= 0 {
		t.Fatalf("PlanJoinHypergraph: err=%v root=%d est=%.2f", err, plan.Root, plan.EstRows)
	}

	// 7. ART pointer-free SWAR index + range scan.
	if err := exec.BuildARTIndex(tbl, idCol); err != nil {
		t.Fatalf("BuildARTIndex: %v", err)
	}
	if row, ok := exec.GetART(42); !ok || row != 41 {
		t.Fatalf("GetART(42)=(%d,%v) want (41,true)", row, ok)
	}
	var scanned int
	exec.RangeScanART(10, 19, func(_ uint64) bool {
		scanned++
		return true
	})
	if scanned != 10 {
		t.Fatalf("RangeScanART [10,19]=%d want 10", scanned)
	}

	// 8. BFF1 Binary Fuse filter (zero false negatives).
	if err := exec.BuildBinaryFuse8(tbl, idCol); err != nil {
		t.Fatalf("BuildBinaryFuse8: %v", err)
	}
	for id := int64(1); id <= rows; id++ {
		if !exec.MaybeContainsKey(id) {
			t.Fatalf("BFF1 false negative on id=%d", id)
		}
	}

	// 9. bytemap zero-string() dictionary lookup.
	if err := exec.BuildDictBytemap(tbl, tagCol); err != nil {
		t.Fatalf("BuildDictBytemap: %v", err)
	}
	if _, ok := exec.LookupDictBytemap([]byte(`"alpha"`)); !ok {
		t.Fatalf("LookupDictBytemap missing alpha")
	}

	// 10. MVB1 zero-header MVCC snapshot visibility.
	mvcc, base, err := exec.NewSnapshotMVCC(tbl, valCol)
	if err != nil {
		t.Fatalf("NewSnapshotMVCC: %v", err)
	}
	orig := base[0]
	if err := mvcc.Update(0, 10, 99999, base); err != nil {
		t.Fatalf("MVCC Update: %v", err)
	}
	if v, vis := mvcc.Read(0, 5, base); !vis || v != orig {
		t.Fatalf("MVCC Read@5 got=(%d,%v) want=(%d,true)", v, vis, orig)
	}
	if v, vis := mvcc.Read(0, 10, base); !vis || v != 99999 {
		t.Fatalf("MVCC Read@10 got=(%d,%v) want=(99999,true)", v, vis)
	}

	// 11. XCR1 & FRL1 snapshot compression roundtrips.
	idSlice, _ := tbl.rows.decodeInt64ColumnInto(idCol, nil)
	valSlice, _ := tbl.rows.decodeInt64ColumnInto(valCol, nil)
	xFrame, err := exec.EncodeSnapshotXCR1Into(nil, []codec.XCR1Column{
		{Kind: codec.XCR1Int64, Ints: idSlice},
		{Kind: codec.XCR1Int64, Ints: valSlice},
	})
	if err != nil {
		t.Fatalf("EncodeSnapshotXCR1Into: %v", err)
	}
	var xDec codec.XCR1Decoded
	if err := exec.DecodeSnapshotXCR1Into(&xDec, xFrame); err != nil {
		t.Fatalf("DecodeSnapshotXCR1Into: %v", err)
	}
	if !slices.Equal(xDec.IntsData[0], idSlice) || !slices.Equal(xDec.IntsData[1], valSlice) {
		t.Fatalf("XCR1 roundtrip mismatch")
	}

	fFrame, _, err := exec.EncodeSnapshotFRL1Into(nil, []codec.FormulaColumn{
		{Kind: codec.FormulaInt64, Ints: idSlice},
		{Kind: codec.FormulaInt64, Ints: valSlice},
	})
	if err != nil {
		t.Fatalf("EncodeSnapshotFRL1Into: %v", err)
	}
	frlView, err := exec.OpenSnapshotFRL1(fFrame)
	if err != nil || frlView.RowCount() != rows {
		t.Fatalf("OpenSnapshotFRL1: err=%v rows=%d", err, frlView.RowCount())
	}

	// Warm 0.00 allocs/run gates across hot paths.
	if memFastRaceEnabled() {
		return
	}
	// Prime JIT past promotion threshold (4 hits) before measuring warm 0 allocs.
	grpValCols := []int{grpCol, valCol}
	noNulls := [exprjit.MaxCols][]uint64{}
	for range 5 {
		_ = exec.EvalExpr(tbl, grpValCols, noNulls, inProg, &inRes)
		_ = exec.EvalSemiJoinBitset(tbl, grpValCols, noNulls, bitset, 64, bsProg, &bsRes)
		_ = exec.EvalF64Expr(fCols, rows, noNulls, fProg, &fRes)
	}
	_, _ = exec.PlanJoinHypergraph(hg)
	_ = exec.RLEGroupSumCountMinMaxInto(runs)
	_, _ = exec.DictDomainEquiJoinCountInto(tbl, tagCol, -1, rightT, rTagCol, -1)
	_ = FORRangeSumCountU16Into(forU16, 1000, nil, 1010, 1040)

	zeroChecks := []struct {
		name string
		fn   func()
	}{
		{"OpInBitset64", func() {
			var r exprjit.EvalResult
			_ = exec.EvalExpr(tbl, grpValCols, noNulls, inProg, &r)
		}},
		{"OpBitsetLookup", func() {
			var r exprjit.EvalResult
			_ = exec.EvalSemiJoinBitset(tbl, grpValCols, noNulls, bitset, 64, bsProg, &r)
		}},
		{"EvalF64Expr", func() {
			var r exprjit.EvalResult
			_ = exec.EvalF64Expr(fCols, rows, noNulls, fProg, &r)
		}},
		{"RLEGroupBy", func() {
			_ = exec.RLEGroupSumCountMinMaxInto(runs)
		}},
		{"DictJoinCount", func() {
			_, _ = exec.DictDomainEquiJoinCountInto(tbl, tagCol, -1, rightT, rTagCol, -1)
		}},
		{"FORRangeU16", func() {
			_ = FORRangeSumCountU16Into(forU16, 1000, nil, 1010, 1040)
		}},
		{"DPhyp", func() {
			_, _ = exec.PlanJoinHypergraph(hg)
		}},
		{"ARTGet", func() {
			_, _ = exec.GetART(42)
		}},
		{"BFF1Contains", func() {
			_ = exec.MaybeContainsKey(42)
		}},
		{"BytemapGet", func() {
			_, _ = exec.LookupDictBytemap([]byte(`"alpha"`))
		}},
	}
	for _, tc := range zeroChecks {
		if a := testing.AllocsPerRun(20, tc.fn); a != 0 {
			t.Fatalf("%s warm allocs/run=%v want 0", tc.name, a)
		}
	}
}

func BenchmarkMemoryFastExecUnified100k(b *testing.B) {
	s := NewMemorySession()
	b.Cleanup(func() { _ = s.Close() })
	const rows = 100_000
	tbl := populateMemoryBenchTable(b, s, "bu_events", rows, rand.New(rand.NewPCG(77, 88)))
	rightT := populateMemoryBenchTable(b, s, "bu_right", 10_000, rand.New(rand.NewPCG(99, 11)))
	idCol := ColumnIndex(tbl, "id")
	grpCol := ColumnIndex(tbl, "grp")
	valCol := ColumnIndex(tbl, "val")
	tagCol := ColumnIndex(tbl, "tag")
	rTagCol := ColumnIndex(rightT, "tag")

	exec := NewMemoryFastExecutor(exprjit.DefaultCodeCacheBytes)
	b.Cleanup(func() { _ = exec.Close() })

	_ = exec.BuildARTIndex(tbl, idCol)
	_ = exec.BuildBinaryFuse8(tbl, idCol)
	_ = exec.BuildDictBytemap(tbl, tagCol)

	fVals := make([]float64, rows)
	for i := range rows {
		fVals[i] = float64(i%500) * 0.5
	}
	var fCols [exprjit.MaxCols][]float64
	fCols[0] = fVals
	fProg := &exprjit.Program{
		NumCols: 1,
		Nodes: []exprjit.Node{
			exprjit.F64ColRef(0),
			exprjit.F64Const(50.0),
			exprjit.Binary(exprjit.OpF64Gt, 0, 1),
		},
		FilterNode: 2,
		ValueNode:  0,
		Sink:       exprjit.SinkSumF64,
	}
	inProg := &exprjit.Program{
		NumCols: 2,
		Nodes: []exprjit.Node{
			exprjit.ColRef(0),
			exprjit.InBitset64(0, 0, 0b1010101010),
			exprjit.ColRef(1),
		},
		FilterNode: 1,
		ValueNode:  2,
		Sink:       exprjit.SinkSumI64,
	}
	// Warm JIT.
	for range 5 {
		var r exprjit.EvalResult
		_ = exec.EvalF64Expr(fCols, rows, [exprjit.MaxCols][]uint64{}, fProg, &r)
		_ = exec.EvalExpr(tbl, []int{grpCol, valCol}, [exprjit.MaxCols][]uint64{}, inProg, &r)
	}

	b.Run("ZoneMapSkip_100k", func(b *testing.B) {
		zProg := &exprjit.Program{
			NumCols:    1,
			Nodes:      []exprjit.Node{exprjit.ColRef(0), exprjit.ConstI64(999999), exprjit.Binary(exprjit.OpGt, 0, 1)},
			FilterNode: 2, Sink: exprjit.SinkCount,
		}
		rng := []exprjit.ColRange{{Min: -500, Max: 1500}}
		for range b.N {
			var r exprjit.EvalResult
			_, _ = exec.EvalExprWithZoneMap(tbl, []int{valCol}, [exprjit.MaxCols][]uint64{}, rng, zProg, &r)
		}
	})
	b.Run("F64Sum_NEON_100k", func(b *testing.B) {
		for range b.N {
			var r exprjit.EvalResult
			_ = exec.EvalF64Expr(fCols, rows, [exprjit.MaxCols][]uint64{}, fProg, &r)
		}
	})
	b.Run("InBitset64_100k", func(b *testing.B) {
		for range b.N {
			var r exprjit.EvalResult
			_ = exec.EvalExpr(tbl, []int{grpCol, valCol}, [exprjit.MaxCols][]uint64{}, inProg, &r)
		}
	})
	b.Run("DictJoinCount_100kx10k", func(b *testing.B) {
		for range b.N {
			_, _ = exec.DictDomainEquiJoinCountInto(tbl, tagCol, -1, rightT, rTagCol, -1)
		}
	})
	b.Run("ART_PointGet", func(b *testing.B) {
		for i := range b.N {
			_, _ = exec.GetART(int64(i%rows) + 1)
		}
	})
	b.Run("BFF1_Contains", func(b *testing.B) {
		for i := range b.N {
			_ = exec.MaybeContainsKey(int64(i%rows) + 1)
		}
	})
	b.Run("Bytemap_Lookup", func(b *testing.B) {
		k := []byte(`"alpha"`)
		for range b.N {
			_, _ = exec.LookupDictBytemap(k)
		}
	})
}
