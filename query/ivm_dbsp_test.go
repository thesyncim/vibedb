package query

import (
	"cmp"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
)

func TestDBSPZSetAlgebraAndPool(t *testing.T) {
	beforeLive := defaultZSetOffHeapPool.liveBytes.Load()

	z := NewZSet(4)
	defer func() {
		z.Close()
		if got := defaultZSetOffHeapPool.liveBytes.Load(); got != beforeLive {
			t.Fatalf("off-heap liveBytes leaked: before=%d after=%d", beforeLive, got)
		}
	}()

	// Duplicate rows sum multiplicities; NULL canonicalizes payload.
	z.Apply(ZRow{Key: 1, Val: 10}, 2)
	z.Apply(ZRow{Key: 1, Val: 10}, 1)
	z.Apply(ZRow{Key: 2, Val: 99, ValNull: true}, 1)
	z.Apply(ZRow{Key: 2, Val: -5, ValNull: true}, 1)
	if got := z.Weight(ZRow{Key: 1, Val: 10}); got != 3 {
		t.Fatalf("weight(1,10) = %d, want 3", got)
	}
	if got := z.Weight(ZRow{Key: 2, Val: 0, ValNull: true}); got != 2 {
		t.Fatalf("weight(2,NULL) = %d, want 2", got)
	}

	// Zero-weight elimination drops entries immediately.
	z.Apply(ZRow{Key: 1, Val: 10}, -3)
	if z.Weight(ZRow{Key: 1, Val: 10}) != 0 || z.Len() != 1 {
		t.Fatalf("expected (1,10) dropped, len=%d", z.Len())
	}

	// Force growth and shrink via Consolidate.
	for i := range int64(200) {
		z.Apply(ZRow{Key: i, Val: i * 2}, 1)
	}
	bigSlots := z.slots
	for i := range int64(200) {
		z.Apply(ZRow{Key: i, Val: i * 2}, -1)
	}
	z.Consolidate()
	if z.slots >= bigSlots {
		t.Fatalf("Consolidate did not shrink sparse table: before=%d after=%d", bigSlots, z.slots)
	}

	// DeltaFilter & DeltaProject linearity.
	pred := func(r ZRow) bool { return !r.ValNull && r.Val%2 == 0 }
	proj := func(r ZRow) ZRow { return ZRow{Key: r.Key % 2, Val: r.Val / 2} }

	base := NewZSet(8)
	defer base.Close()
	base.Apply(ZRow{Key: 1, Val: 4}, 1)
	base.Apply(ZRow{Key: 2, Val: 5}, 1)
	base.Apply(ZRow{Key: 3, Val: 4}, 2)

	delta := NewZSet(8)
	defer delta.Close()
	delta.Apply(ZRow{Key: 1, Val: 4}, -1)
	delta.Apply(ZRow{Key: 5, Val: 4}, 1)
	delta.Apply(ZRow{Key: 6, Val: 7}, 3)

	next := base.Clone()
	defer next.Close()
	next.Merge(delta)

	wantF := next.DeltaFilter(pred)
	defer wantF.Close()
	gotF := base.DeltaFilter(pred)
	defer gotF.Close()
	df := delta.DeltaFilter(pred)
	defer df.Close()
	gotF.Merge(df)
	if !gotF.Equal(wantF) {
		t.Fatalf("DeltaFilter broke linearity: got=%v want=%v", gotF.Entries(), wantF.Entries())
	}

	wantP := next.DeltaProject(proj)
	defer wantP.Close()
	gotP := base.DeltaProject(proj)
	defer gotP.Close()
	dp := delta.DeltaProject(proj)
	defer dp.Close()
	gotP.Merge(dp)
	if !gotP.Equal(wantP) {
		t.Fatalf("DeltaProject broke linearity: got=%v want=%v", gotP.Entries(), wantP.Entries())
	}
}

func TestDBSPGroupAggExtremaAndDeletion(t *testing.T) {
	agg := NewDBSPGroupAgg()
	d1 := NewZSet(8)
	defer d1.Close()

	// Insert including int64 extrema and duplicates.
	d1.Apply(ZRow{Key: 7, Val: math.MinInt64}, 2)
	d1.Apply(ZRow{Key: 7, Val: 42}, 1)
	d1.Apply(ZRow{Key: 7, Val: math.MaxInt64}, 1)
	d1.Apply(ZRow{Key: 9, ValNull: true}, 2)
	agg.Apply(d1)

	g7, ok := agg.Get(7)
	if !ok || g7.CountAll != 4 || g7.CountVal != 4 || g7.Min != math.MinInt64 || g7.Max != math.MaxInt64 {
		t.Fatalf("unexpected group 7: ok=%v res=%+v", ok, g7)
	}
	g9, ok := agg.Get(9)
	if !ok || g9.CountAll != 2 || g9.CountVal != 0 || g9.HasAvg || g9.HasMinMax {
		t.Fatalf("unexpected NULL-only group 9: ok=%v res=%+v", ok, g9)
	}

	// Delete one copy of MinInt64: min must remain MinInt64.
	d2 := NewZSet(4)
	defer d2.Close()
	d2.Apply(ZRow{Key: 7, Val: math.MinInt64}, -1)
	agg.Apply(d2)
	g7, ok = agg.Get(7)
	if !ok || g7.Min != math.MinInt64 || g7.Max != math.MaxInt64 {
		t.Fatalf("after deleting 1 of 2 mins: ok=%v res=%+v", ok, g7)
	}

	// Delete second copy of MinInt64 and MaxInt64: both extrema promote to 42.
	d3 := NewZSet(4)
	defer d3.Close()
	d3.Apply(ZRow{Key: 7, Val: math.MinInt64}, -1)
	d3.Apply(ZRow{Key: 7, Val: math.MaxInt64}, -1)
	agg.Apply(d3)
	g7, ok = agg.Get(7)
	if !ok || !g7.HasMinMax || g7.Min != 42 || g7.Max != 42 || g7.Sum != 42 || g7.Avg != 42 {
		t.Fatalf("after extrema deletions: ok=%v res=%+v", ok, g7)
	}

	// Delete remaining rows: both groups must disappear completely.
	d4 := NewZSet(4)
	defer d4.Close()
	d4.Apply(ZRow{Key: 7, Val: 42}, -1)
	d4.Apply(ZRow{Key: 9, ValNull: true}, -2)
	agg.Apply(d4)
	if agg.Len() != 0 {
		t.Fatalf("expected 0 live groups after deleting all rows, got %d: %+v", agg.Len(), agg.Results())
	}
}

func TestDBSPGroupAggApplyDeltaIntoZeroAllocs(t *testing.T) {
	const n = 10_000
	const d = 64
	base, _ := buildBenchDataset(n, 256)
	defer base.Close()

	agg := NewDBSPGroupAgg()
	agg.Apply(base)
	want := agg.Results()

	delta := NewZSet(d * 2)
	defer delta.Close()
	undo := NewZSet(d * 2)
	defer undo.Close()
	for i := range int64(d) {
		k := i % 256
		delta.Apply(ZRow{Key: k, Val: i}, -1)
		delta.Apply(ZRow{Key: k, Val: n + i}, 1)
		undo.Apply(ZRow{Key: k, Val: i}, 1)
		undo.Apply(ZRow{Key: k, Val: n + i}, -1)
	}

	var sc DBSPApplyScratch
	// Warm both explicit scratch and pooled nil-scratch paths.
	if got := agg.ApplyDeltaInto(delta, &sc); got != d {
		t.Fatalf("ApplyDeltaInto touched=%d, want %d", got, d)
	}
	if got := agg.ApplyDeltaInto(undo, &sc); got != d {
		t.Fatalf("ApplyDeltaInto undo touched=%d, want %d", got, d)
	}
	if got := agg.ApplyDeltaInto(delta, nil); got != d {
		t.Fatalf("ApplyDeltaInto(nil) touched=%d, want %d", got, d)
	}
	if got := agg.ApplyDeltaInto(undo, nil); got != d {
		t.Fatalf("ApplyDeltaInto(nil) undo touched=%d, want %d", got, d)
	}
	if !slices.Equal(agg.Results(), want) {
		t.Fatal("ApplyDeltaInto round-trip altered aggregate results")
	}

	if a := alloctest.PerRun(50, func() {
		agg.ApplyDeltaInto(delta, &sc)
		agg.ApplyDeltaInto(undo, &sc)
	}); a != 0 {
		t.Fatalf("ApplyDeltaInto(explicit scratch) warm allocs = %v, want 0", a)
	}
	if a := alloctest.PerRun(50, func() {
		agg.ApplyDeltaInto(delta, nil)
		agg.ApplyDeltaInto(undo, nil)
	}); a != 0 {
		t.Fatalf("ApplyDeltaInto(pooled scratch) warm allocs = %v, want 0", a)
	}
}

func fullRecomputeGroupAgg(base *ZSet) []DBSPGroupResult {
	type acc struct {
		countAll int64
		countVal int64
		sum      int64
		minV     int64
		maxV     int64
		hasMM    bool
	}
	m := make(map[int64]*acc)
	base.Range(func(row ZRow, w int64) bool {
		a := m[row.Key]
		if a == nil {
			a = &acc{}
			m[row.Key] = a
		}
		a.countAll += w
		if !row.ValNull {
			a.countVal += w
			a.sum += row.Val * w
			if !a.hasMM {
				a.minV, a.maxV, a.hasMM = row.Val, row.Val, true
			} else {
				a.minV = min(a.minV, row.Val)
				a.maxV = max(a.maxV, row.Val)
			}
		}
		return true
	})
	out := make([]DBSPGroupResult, 0, len(m))
	for k, a := range m {
		if a.countAll == 0 {
			continue
		}
		r := DBSPGroupResult{
			Key:       k,
			CountAll:  a.countAll,
			CountVal:  a.countVal,
			Sum:       a.sum,
			HasMinMax: a.hasMM,
			Min:       a.minV,
			Max:       a.maxV,
		}
		if a.countVal > 0 {
			r.Avg = float64(a.sum) / float64(a.countVal)
			r.HasAvg = true
		}
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b DBSPGroupResult) int { return cmp.Compare(a.Key, b.Key) })
	return out
}

func mutateRandomDelta(rng *rand.Rand, live []ZRow, delta *ZSet, keyRange, valRange int64) []ZRow {
	ops := 1 + rng.IntN(6)
	for range ops {
		kind := rng.IntN(3)
		if len(live) == 0 || kind == 0 {
			// INSERT (sometimes duplicate, sometimes NULL).
			r := ZRow{Key: rng.Int64N(keyRange), Val: rng.Int64N(valRange) - valRange/2, ValNull: rng.IntN(5) == 0}
			r = r.canonical()
			delta.Apply(r, 1)
			live = append(live, r)
			continue
		}
		idx := rng.IntN(len(live))
		old := live[idx]
		if kind == 1 {
			// UPDATE: -1 old, +1 new.
			nv := ZRow{Key: rng.Int64N(keyRange), Val: rng.Int64N(valRange) - valRange/2, ValNull: rng.IntN(5) == 0}
			nv = nv.canonical()
			delta.Apply(old, -1)
			delta.Apply(nv, 1)
			live[idx] = nv
		} else {
			// DELETE: -1 old.
			delta.Apply(old, -1)
			last := len(live) - 1
			live[idx] = live[last]
			live = live[:last]
		}
	}
	return live
}

func TestDBSPDifferentialFuzz(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261229, 42))
	const steps = 600
	const keyRange = 6
	const valRange = 20

	baseA := NewZSet(16)
	baseB := NewZSet(16)
	defer baseA.Close()
	defer baseB.Close()

	agg := NewDBSPGroupAgg()
	joinOp := NewDBSPEquiJoin()
	defer joinOp.Close()
	joinMat := NewZJoinSet(32)

	pred := func(r ZRow) bool { return r.ValNull || r.Val >= 0 }
	proj := func(r ZRow) ZRow { return ZRow{Key: r.Key % 3, Val: r.Val &^ 1, ValNull: r.ValNull} }
	fpMat := NewZSet(16)
	defer fpMat.Close()

	var liveA, liveB []ZRow
	for step := range steps {
		prevA := baseA.Clone()
		prevB := baseB.Clone()
		deltaA := NewZSet(8)
		deltaB := NewZSet(8)

		liveA = mutateRandomDelta(rng, liveA, deltaA, keyRange, valRange)
		liveB = mutateRandomDelta(rng, liveB, deltaB, keyRange, valRange)

		baseA.Merge(deltaA)
		baseB.Merge(deltaB)

		// 1. Filter + Project linearity.
		df := deltaA.DeltaFilter(pred)
		dp := df.DeltaProject(proj)
		fpMat.Merge(dp)
		wantF := baseA.DeltaFilter(pred)
		wantFP := wantF.DeltaProject(proj)
		if !fpMat.Equal(wantFP) {
			t.Fatalf("step %d: filter+project mismatch: got=%v want=%v", step, fpMat.Entries(), wantFP.Entries())
		}
		df.Close()
		dp.Close()
		wantF.Close()
		wantFP.Close()

		// 2. GROUP BY aggregates incl. delete-safe MIN/MAX and group deletion.
		agg.Apply(deltaA)
		gotAgg := agg.Results()
		wantAgg := fullRecomputeGroupAgg(baseA)
		if !slices.Equal(gotAgg, wantAgg) {
			t.Fatalf("step %d: group agg mismatch:\n got=%+v\nwant=%+v", step, gotAgg, wantAgg)
		}

		// 3. Bilinear equijoin (both stateful DBSPEquiJoin and stateless DeltaEquiJoin).
		dj := joinOp.Step(deltaA, deltaB)
		djStateless := DeltaEquiJoin(prevA, prevB, deltaA, deltaB)
		if !dj.Equal(djStateless) {
			t.Fatalf("step %d: stateful vs stateless join delta mismatch: got=%v want=%v", step, dj.Entries(), djStateless.Entries())
		}
		joinMat.Merge(dj)
		wantJoin := JoinFull(baseA, baseB)
		if !joinMat.Equal(wantJoin) {
			t.Fatalf("step %d: join mismatch:\n got=%v\nwant=%v", step, joinMat.Entries(), wantJoin.Entries())
		}

		prevA.Close()
		prevB.Close()
		deltaA.Close()
		deltaB.Close()
	}
}

func TestDBSPConcurrentRace(t *testing.T) {
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Go(func() {
			j := NewDBSPEquiJoin()
			defer j.Close()
			agg := NewDBSPGroupAgg()
			for i := range 50 {
				da := NewZSet(8)
				db := NewZSet(8)
				k := int64((i + g*7) % 10)
				da.Apply(ZRow{Key: k, Val: int64(i)}, 1)
				db.Apply(ZRow{Key: k, Val: int64(i * 2)}, 1)
				if i > 5 {
					da.Apply(ZRow{Key: k, Val: int64(i - 5)}, -1)
				}
				_ = j.Step(da, db)
				agg.Apply(da)
				_ = agg.Results()
				da.Close()
				db.Close()
			}
		})
	}
	wg.Wait()
}

func buildBenchDataset(n int64, keys int64) (*ZSet, *ZSet) {
	a := NewZSet(int(n))
	b := NewZSet(int(n))
	for i := range n {
		k := i % keys
		a.Apply(ZRow{Key: k, Val: i}, 1)
		b.Apply(ZRow{Key: k, Val: i + 1}, 1)
	}
	return a, b
}

func BenchmarkDBSPZSetApply_100k(b *testing.B) {
	const n = 100_000
	b.ReportAllocs()
	for b.Loop() {
		z := NewZSet(n)
		for i := range int64(n) {
			z.Apply(ZRow{Key: i % 1024, Val: i}, 1)
		}
		z.Close()
	}
}

func BenchmarkDBSPGroupAggIncremental_100k_d100(b *testing.B) {
	const n = 100_000
	const d = 100
	base, _ := buildBenchDataset(n, 1024)
	defer base.Close()
	agg := NewDBSPGroupAgg()
	agg.Apply(base)

	delta := NewZSet(d * 2)
	defer delta.Close()
	undo := NewZSet(d * 2)
	defer undo.Close()
	for i := range int64(d) {
		k := i % 1024
		delta.Apply(ZRow{Key: k, Val: i}, -1)
		delta.Apply(ZRow{Key: k, Val: n + i}, 1)
		undo.Apply(ZRow{Key: k, Val: i}, 1)
		undo.Apply(ZRow{Key: k, Val: n + i}, -1)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		agg.Apply(delta)
		agg.Apply(undo)
	}
}

func BenchmarkDBSPGroupAggFull_100k(b *testing.B) {
	const n = 100_000
	base, _ := buildBenchDataset(n, 1024)
	defer base.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_ = fullRecomputeGroupAgg(base)
	}
}

func BenchmarkDBSPEquiJoinIncremental_100k_d100(b *testing.B) {
	const n = 100_000
	const d = 100
	// Unique keys on both sides mirror PK-FK / 1:1 equijoin maintenance.
	baseA, baseB := buildBenchDataset(n, n)
	defer baseA.Close()
	defer baseB.Close()
	op := NewDBSPEquiJoin()
	defer op.Close()
	_ = op.Step(baseA, baseB)

	deltaA := NewZSet(d)
	undoA := NewZSet(d)
	defer deltaA.Close()
	defer undoA.Close()
	for i := range int64(d) {
		deltaA.Apply(ZRow{Key: i, Val: n + i}, 1)
		undoA.Apply(ZRow{Key: i, Val: n + i}, -1)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_ = op.Step(deltaA, nil)
		_ = op.Step(undoA, nil)
	}
}

func BenchmarkDBSPEquiJoinFull_100k(b *testing.B) {
	const n = 100_000
	baseA, baseB := buildBenchDataset(n, n)
	defer baseA.Close()
	defer baseB.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_ = JoinFull(baseA, baseB)
	}
}
