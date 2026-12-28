package gateway

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func makeWindowTestShards(shards, rowsPerShard, numPartitions int, seed uint64, aligned bool, withNulls bool) []colwire.Rows {
	rng := rand.New(rand.NewPCG(seed, seed^0x517cc1b727220a95))
	out := make([]colwire.Rows, shards)
	rowID := int64(0)
	for s := range shards {
		id := make([]query.Cell, rowsPerShard)
		part := make([]query.Cell, rowsPerShard)
		ord := make([]query.Cell, rowsPerShard)
		val := make([]query.Cell, rowsPerShard)
		for r := range rowsPerShard {
			id[r] = query.Int64Cell(rowID)
			rowID++
			var p int64
			if aligned {
				// Partition key belongs exclusively to shard s (mirrors shard distribution).
				partsPerShard := max(1, numPartitions/shards)
				p = int64(s*partsPerShard + rng.IntN(partsPerShard))
			} else {
				p = int64(rng.IntN(numPartitions))
			}
			if withNulls && rng.IntN(13) == 0 {
				part[r] = query.NullCell()
			} else {
				part[r] = query.Int64Cell(p)
			}
			if withNulls && rng.IntN(11) == 0 {
				ord[r] = query.NullCell()
			} else {
				ord[r] = query.Int64Cell(int64(rng.IntN(20))) // intentional ties for RANK/DENSE_RANK
			}
			if withNulls && rng.IntN(9) == 0 {
				val[r] = query.NullCell()
			} else {
				val[r] = query.Int64Cell(int64(rng.IntN(500) - 100))
			}
		}
		var rows colwire.Rows
		rows.SetColumn(0, id)
		rows.SetColumn(1, part)
		rows.SetColumn(2, ord)
		rows.SetColumn(3, val)
		out[s] = rows
	}
	return out
}

func indexWindowResultsByRowID(parts []colwire.Rows, idCol, outWidth int) map[int64][]query.Cell {
	m := make(map[int64][]query.Cell)
	for p := range parts {
		n := parts[p].Len()
		if n == 0 {
			continue
		}
		ids := parts[p].Column(idCol)
		for r := range n {
			k, ok := ids[r].Int64()
			if !ok {
				panic("non-int64 row id")
			}
			row := make([]query.Cell, outWidth)
			for c := range outWidth {
				row[c] = parts[p].Column(c)[r]
			}
			m[k] = row
		}
	}
	return m
}

func TestPlanDistributedWindowAlignment(t *testing.T) {
	funcs := []WindowFuncSpec{{Func: WinRowNumber}}
	order := []OrderKey{{Column: 2}}

	// Exact match -> aligned zero-shuffle.
	p, err := PlanDistributedWindow([]int{1}, []int{1}, order, funcs)
	if err != nil || p.Mode != WindowModeAligned {
		t.Fatalf("exact match mode=%v err=%v want aligned", p.Mode, err)
	}
	// Superset PARTITION BY -> aligned zero-shuffle.
	p, err = PlanDistributedWindow([]int{1, 2}, []int{1}, order, funcs)
	if err != nil || p.Mode != WindowModeAligned {
		t.Fatalf("superset mode=%v err=%v want aligned", p.Mode, err)
	}
	// Misaligned PARTITION BY -> XCB2 repartition.
	p, err = PlanDistributedWindow([]int{2}, []int{1}, order, funcs)
	if err != nil || p.Mode != WindowModeRepartition {
		t.Fatalf("misaligned mode=%v err=%v want repartition", p.Mode, err)
	}
	// Empty PARTITION BY -> XCB2 repartition (global window).
	p, err = PlanDistributedWindow(nil, []int{1}, order, funcs)
	if err != nil || p.Mode != WindowModeRepartition {
		t.Fatalf("empty partition mode=%v err=%v want repartition", p.Mode, err)
	}

	// SQL AST planner check.
	stmtAligned, err := sqlast.Parse(`SELECT tenant_id, ROW_NUMBER() OVER (PARTITION BY tenant_id ORDER BY ts) FROM events`)
	if err != nil {
		t.Fatal(err)
	}
	if mode := PlanDistributedWindowModeFromSQL(stmtAligned, []string{"/tenant_id"}); mode != WindowModeAligned {
		t.Fatalf("SQL aligned got=%v want aligned", mode)
	}
	if mode := PlanDistributedWindowModeFromSQL(stmtAligned, []string{"/region"}); mode != WindowModeRepartition {
		t.Fatalf("SQL misaligned got=%v want repartition", mode)
	}
	stmtNamed, err := sqlast.Parse(`SELECT tenant_id, SUM(v) OVER w FROM events WINDOW w AS (PARTITION BY tenant_id, region ORDER BY ts)`)
	if err != nil {
		t.Fatal(err)
	}
	if mode := PlanDistributedWindowModeFromSQL(stmtNamed, []string{"/tenant_id"}); mode != WindowModeAligned {
		t.Fatalf("SQL named superset got=%v want aligned", mode)
	}
}

func TestDistributedWindowParityAcrossShards(t *testing.T) {
	funcs := []WindowFuncSpec{
		{Func: WinRowNumber},
		{Func: WinRank},
		{Func: WinDenseRank},
		{Func: WinSum, ArgCol: 3},
		{Func: WinCount, ArgCol: 3},
		{Func: WinMin, ArgCol: 3},
		{Func: WinMax, ArgCol: 3},
		{Func: WinAvg, ArgCol: 3},
		{Func: WinLag, ArgCol: 3, Offset: 1},
		{Func: WinLead, ArgCol: 3, Offset: 1},
		{Func: WinTotalSum, ArgCol: 3},
		{Func: WinTotalCount, ArgCol: 3},
	}
	// Include unique tie-breaker column 0 (row_id) so ROW_NUMBER/LAG/LEAD are
	// deterministic across any shard count and shuffle permutation.
	orders := []struct {
		name string
		keys []OrderKey
	}{
		{"asc_tiebreak", []OrderKey{{Column: 2, Nulls: sqlast.WindowNullsLast}, {Column: 0, Nulls: sqlast.WindowNullsLast}}},
		{"desc_tiebreak", []OrderKey{{Column: 2, Desc: true, Nulls: sqlast.WindowNullsFirst}, {Column: 0, Nulls: sqlast.WindowNullsLast}}},
	}

	outWidth := 4 + len(funcs)
	for _, oc := range orders {
		for _, nShards := range []int{1, 2, 3, 4, 8, 16} {
			shards := makeWindowTestShards(nShards, 64, 16, uint64(nShards*37+5), false, true)
			if nShards >= 3 {
				shards[nShards/2].Reset(0)
			}

			// Single-shard ground truth (all rows concatenated on shard 0).
			all := concatAllShardRows(shards)
			gtPlan, err := PlanDistributedWindow([]int{1}, []int{1}, oc.keys, funcs)
			if err != nil {
				t.Fatal(err)
			}
			var gtSc WindowExecScratch
			var gtParts []colwire.Rows
			wire, err := ExecuteDistributedWindow(&gtParts, []colwire.Rows{all}, gtPlan, 1, &gtSc)
			if err != nil || wire != 0 {
				t.Fatalf("ground truth err=%v wire=%d", err, wire)
			}
			wantMap := indexWindowResultsByRowID(gtParts, 0, outWidth)

			// Multi-shard XCB2 hash-repartitioned execution.
			repPlan, err := PlanDistributedWindow([]int{1}, []int{99}, oc.keys, funcs)
			if err != nil || repPlan.Mode != WindowModeRepartition {
				t.Fatalf("repartition plan=%v err=%v", repPlan.Mode, err)
			}
			var repSc WindowExecScratch
			var repParts []colwire.Rows
			repWire, err := ExecuteDistributedWindow(&repParts, shards, repPlan, nShards, &repSc)
			if err != nil {
				t.Fatalf("%s shards=%d repartition err=%v", oc.name, nShards, err)
			}
			if repWire <= 0 {
				t.Fatalf("%s shards=%d expected positive XCB2 shuffle wire bytes", oc.name, nShards)
			}
			gotMap := indexWindowResultsByRowID(repParts, 0, outWidth)
			if len(gotMap) != len(wantMap) {
				t.Fatalf("%s shards=%d row count got=%d want=%d", oc.name, nShards, len(gotMap), len(wantMap))
			}
			for id, wantRow := range wantMap {
				gotRow, ok := gotMap[id]
				if !ok {
					t.Fatalf("%s shards=%d missing row id=%d", oc.name, nShards, id)
				}
				for c := range outWidth {
					assertCellsApproxEqual(t, oc.name, gotRow[c], wantRow[c])
				}
			}
		}
	}

	// Verify aligned zero-shuffle mode matches ground truth exactly when data is shard-aligned.
	alignedShards := makeWindowTestShards(16, 64, 16, 5555, true, false)
	order := []OrderKey{{Column: 2, Nulls: sqlast.WindowNullsLast}, {Column: 0, Nulls: sqlast.WindowNullsLast}}
	alignedPlan, _ := PlanDistributedWindow([]int{1}, []int{1}, order, funcs)
	repPlan, _ := PlanDistributedWindow([]int{1}, []int{99}, order, funcs)
	var aSc, rSc WindowExecScratch
	var aParts, rParts []colwire.Rows
	aWire, err := ExecuteDistributedWindow(&aParts, alignedShards, alignedPlan, 16, &aSc)
	if err != nil || aWire != 0 {
		t.Fatalf("aligned err=%v wire=%d want 0", err, aWire)
	}
	rWire, err := ExecuteDistributedWindow(&rParts, alignedShards, repPlan, 16, &rSc)
	if err != nil || rWire <= 0 {
		t.Fatalf("repartition err=%v wire=%d", err, rWire)
	}
	aMap := indexWindowResultsByRowID(aParts, 0, outWidth)
	rMap := indexWindowResultsByRowID(rParts, 0, outWidth)
	for id, w := range rMap {
		g := aMap[id]
		for c := range outWidth {
			assertCellsApproxEqual(t, "aligned_vs_repartition", g[c], w[c])
		}
	}
}

func TestDistributedWindowStringPayloadsAndMixedNumericKeys(t *testing.T) {
	// Shard 0 has int64(1) + strings; Shard 1 has float64(1.0) + strings.
	// Verifies canonical cross-shard hashing (1 and 1.0 land in same partition)
	// AND zero BlockDecoder.arena aliasing on string columns across shards.
	var s0, s1 colwire.Rows
	s0.SetColumn(0, []query.Cell{query.Int64Cell(1), query.Int64Cell(2)})
	s0.SetColumn(1, []query.Cell{query.Int64Cell(1), query.Int64Cell(2)})
	s0.SetColumn(2, []query.Cell{query.Int64Cell(10), query.Int64Cell(20)})
	s0.SetColumn(3, []query.Cell{query.QuotedStringCell([]byte(`"alpha_from_s0"`)), query.QuotedStringCell([]byte(`"beta_from_s0"`))})

	s1.SetColumn(0, []query.Cell{query.Int64Cell(3), query.Int64Cell(4)})
	s1.SetColumn(1, []query.Cell{query.FloatSpellingCell(1.0, []byte("1.0")), query.Int64Cell(2)})
	s1.SetColumn(2, []query.Cell{query.Int64Cell(30), query.Int64Cell(5)})
	s1.SetColumn(3, []query.Cell{query.QuotedStringCell([]byte(`"gamma_from_s1"`)), query.QuotedStringCell([]byte(`"delta_from_s1"`))})

	plan, err := PlanDistributedWindow(
		[]int{1},
		[]int{99},
		[]OrderKey{{Column: 2}, {Column: 0}},
		[]WindowFuncSpec{{Func: WinRowNumber}, {Func: WinLag, ArgCol: 3}},
	)
	if err != nil {
		t.Fatal(err)
	}
	var sc WindowExecScratch
	var parts []colwire.Rows
	if _, err := ExecuteDistributedWindow(&parts, []colwire.Rows{s0, s1}, plan, 4, &sc); err != nil {
		t.Fatal(err)
	}
	got := indexWindowResultsByRowID(parts, 0, 6)
	if cellKeyStr(got[1][3]) != `"alpha_from_s0"` || cellKeyStr(got[3][3]) != `"gamma_from_s1"` {
		t.Fatalf("string payload corrupted/aliased: id1=%s id3=%s", cellKeyStr(got[1][3]), cellKeyStr(got[3][3]))
	}
	// id=1 (key=1, ord=10) and id=3 (key=1.0, ord=30) MUST share one partition!
	if v, _ := got[1][4].Int64(); v != 1 {
		t.Fatalf("id=1 rn=%d want 1", v)
	}
	if v, _ := got[3][4].Int64(); v != 2 {
		t.Fatalf("id=3 rn=%d want 2 (1 and 1.0 must land in same partition)", v)
	}
	if cellKeyStr(got[3][5]) != `"alpha_from_s0"` {
		t.Fatalf("id=3 lag=%s want \"alpha_from_s0\"", cellKeyStr(got[3][5]))
	}
	// id=4 (key=2, ord=5) and id=2 (key=2, ord=20).
	if cellKeyStr(got[2][5]) != `"delta_from_s1"` {
		t.Fatalf("id=2 lag=%s want \"delta_from_s1\"", cellKeyStr(got[2][5]))
	}
	_ = math.NaN
}

func TestDistributedWindowWarmZeroAllocs(t *testing.T) {
	funcs := []WindowFuncSpec{
		{Func: WinRowNumber},
		{Func: WinRank},
		{Func: WinSum, ArgCol: 3},
		{Func: WinAvg, ArgCol: 3},
		{Func: WinLag, ArgCol: 3},
	}
	order := []OrderKey{{Column: 2, Nulls: sqlast.WindowNullsLast}, {Column: 0, Nulls: sqlast.WindowNullsLast}}

	alignedShards := makeWindowTestShards(16, 128, 16, 31415, true, false)
	aPlan, _ := PlanDistributedWindow([]int{1}, []int{1}, order, funcs)
	var aSc WindowExecScratch
	var aParts []colwire.Rows
	if _, err := ExecuteDistributedWindow(&aParts, alignedShards, aPlan, 16, &aSc); err != nil {
		t.Fatal(err)
	}
	if !raceDetectorEnabled {
		aAllocs := testing.AllocsPerRun(50, func() {
			if _, err := ExecuteDistributedWindow(&aParts, alignedShards, aPlan, 16, &aSc); err != nil {
				t.Fatal(err)
			}
		})
		if aAllocs != 0 {
			t.Fatalf("aligned WINDOW warm allocs=%v, want 0", aAllocs)
		}
	}

	repShards := makeWindowTestShards(16, 128, 16, 27182, false, false)
	rPlan, _ := PlanDistributedWindow([]int{1}, []int{99}, order, funcs)
	var rSc WindowExecScratch
	var rParts []colwire.Rows
	if _, err := ExecuteDistributedWindow(&rParts, repShards, rPlan, 16, &rSc); err != nil {
		t.Fatal(err)
	}
	if !raceDetectorEnabled {
		rAllocs := testing.AllocsPerRun(50, func() {
			if _, err := ExecuteDistributedWindow(&rParts, repShards, rPlan, 16, &rSc); err != nil {
				t.Fatal(err)
			}
		})
		if rAllocs != 0 {
			t.Fatalf("XCB2 repartitioned WINDOW warm allocs=%v, want 0", rAllocs)
		}
	}
}

func BenchmarkDistributedWindow16Shards(b *testing.B) {
	const (
		nShards       = 16
		rowsPerShard  = 512
		numPartitions = 16
	)
	funcs := []WindowFuncSpec{
		{Func: WinRowNumber},
		{Func: WinRank},
		{Func: WinSum, ArgCol: 3},
		{Func: WinAvg, ArgCol: 3},
		{Func: WinLag, ArgCol: 3},
	}
	order := []OrderKey{{Column: 2, Nulls: sqlast.WindowNullsLast}, {Column: 0, Nulls: sqlast.WindowNullsLast}}
	alignedShards := makeWindowTestShards(nShards, rowsPerShard, numPartitions, 8888, true, false)
	repShards := makeWindowTestShards(nShards, rowsPerShard, numPartitions, 8888, false, false)

	aPlan, _ := PlanDistributedWindow([]int{1}, []int{1}, order, funcs)
	rPlan, _ := PlanDistributedWindow([]int{1}, []int{99}, order, funcs)

	b.Run("aligned_zero_shuffle", func(b *testing.B) {
		var sc WindowExecScratch
		var parts []colwire.Rows
		wire, err := ExecuteDistributedWindow(&parts, alignedShards, aPlan, nShards, &sc)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ExecuteDistributedWindow(&parts, alignedShards, aPlan, nShards, &sc); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(wire), "wire_B")
	})

	b.Run("xcb2_repartition", func(b *testing.B) {
		var sc WindowExecScratch
		var parts []colwire.Rows
		wire, err := ExecuteDistributedWindow(&parts, repShards, rPlan, nShards, &sc)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ExecuteDistributedWindow(&parts, repShards, rPlan, nShards, &sc); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(wire), "wire_B")
	})
}
