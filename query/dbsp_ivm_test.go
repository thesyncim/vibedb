package query

import (
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func recomputeTwoWayFromScratch(
	baseA, baseB map[ZSetEntry]int64,
	filterA, filterB func(ZSetEntry) bool,
	projA, projB func(ZSetEntry) ZSetEntry,
	combine func(a, b ZSetEntry) ZSetEntry,
	topK int,
) (all []IVMGroupResult, top []IVMGroupResult) {
	byKeyB := make(map[int64][]ZSetEntry)
	for eb, wb := range baseB {
		if wb == 0 {
			continue
		}
		eb.Weight = wb
		if filterB != nil && !filterB(eb) {
			continue
		}
		if projB != nil {
			w := eb.Weight
			eb = projB(eb)
			eb.Weight = w
		}
		byKeyB[eb.JoinKey] = append(byKeyB[eb.JoinKey], eb)
	}
	type gAcc struct {
		cnt  int64
		sum  int64
		vals map[int64]int64
	}
	groups := make(map[int64]*gAcc)
	for ea, wa := range baseA {
		if wa == 0 {
			continue
		}
		ea.Weight = wa
		if filterA != nil && !filterA(ea) {
			continue
		}
		if projA != nil {
			w := ea.Weight
			ea = projA(ea)
			ea.Weight = w
		}
		for _, eb := range byKeyB[ea.JoinKey] {
			w := ea.Weight * eb.Weight
			if w == 0 {
				continue
			}
			out := combine(ea, eb)
			ga := groups[out.GroupKey]
			if ga == nil {
				ga = &gAcc{vals: make(map[int64]int64)}
				groups[out.GroupKey] = ga
			}
			ga.cnt += w
			ga.sum += out.Val * w
			ga.vals[out.Val] += w
			if ga.vals[out.Val] == 0 {
				delete(ga.vals, out.Val)
			}
		}
	}
	for k, ga := range groups {
		if ga.cnt <= 0 {
			continue
		}
		first := true
		var mn, mx int64
		for v, m := range ga.vals {
			if m <= 0 {
				continue
			}
			if first {
				mn, mx = v, v
				first = false
			} else {
				if v < mn {
					mn = v
				}
				if v > mx {
					mx = v
				}
			}
		}
		all = append(all, IVMGroupResult{
			GroupKey: k,
			Count:    ga.cnt,
			Sum:      ga.sum,
			Avg:      float64(ga.sum) / float64(ga.cnt),
			Min:      mn,
			Max:      mx,
		})
	}
	slices.SortFunc(all, func(a, b IVMGroupResult) int {
		if a.GroupKey < b.GroupKey {
			return -1
		}
		if a.GroupKey > b.GroupKey {
			return 1
		}
		return 0
	})
	top = append([]IVMGroupResult(nil), all...)
	slices.SortFunc(top, func(a, b IVMGroupResult) int {
		if a.Sum != b.Sum {
			if a.Sum > b.Sum {
				return -1
			}
			return 1
		}
		if a.GroupKey < b.GroupKey {
			return -1
		}
		if a.GroupKey > b.GroupKey {
			return 1
		}
		return 0
	})
	if len(top) > topK {
		top = top[:topK]
	}
	return all, top
}

func assertIVMGroupsEqual(t *testing.T, label string, got, want []IVMGroupResult) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s len mismatch: got=%d want=%d\ngot =%+v\nwant=%+v", label, len(got), len(want), got, want)
	}
	for i := range want {
		g, w := got[i], want[i]
		if g.GroupKey != w.GroupKey || g.Count != w.Count || g.Sum != w.Sum || g.Min != w.Min || g.Max != w.Max || math.Abs(g.Avg-w.Avg) > 1e-9 {
			t.Fatalf("%s[%d] mismatch:\ngot =%+v\nwant=%+v", label, i, g, w)
		}
	}
}

func TestZSetBatchConsolidateAndLinearOps(t *testing.T) {
	var b ZSetBatch
	b.Insert(1, 10, 50)
	b.Insert(1, 10, 50)
	b.Delete(1, 10, 50)
	b.Update(2, 20, 100, 2, 20, 200)
	b.Insert(3, 30, 7)
	b.Delete(3, 30, 7) // cancels to zero
	b.Consolidate()

	if len(b.Entries) != 3 {
		t.Fatalf("consolidated len=%d, want 3: %+v", len(b.Entries), b.Entries)
	}
	// Check exact weights: (1,10,50)=+1, (2,20,100)=-1, (2,20,200)=+1.
	want := []ZSetEntry{
		{1, 10, 50, 1},
		{2, 20, 100, -1},
		{2, 20, 200, 1},
	}
	for i := range want {
		if b.Entries[i] != want[i] {
			t.Fatalf("entry %d got %+v, want %+v", i, b.Entries[i], want[i])
		}
	}

	var f, p ZSetBatch
	DBSPFilter(&b, &f, func(e ZSetEntry) bool { return e.Val >= 100 })
	if len(f.Entries) != 2 {
		t.Fatalf("filter len=%d, want 2", len(f.Entries))
	}
	DBSPProject(&f, &p, func(e ZSetEntry) ZSetEntry {
		return ZSetEntry{JoinKey: e.JoinKey, GroupKey: e.GroupKey, Val: e.Val * 2}
	})
	if len(p.Entries) != 2 || p.Entries[0].Val != 200 || p.Entries[0].Weight != -1 || p.Entries[1].Val != 400 || p.Entries[1].Weight != 1 {
		t.Fatalf("project mismatch: %+v", p.Entries)
	}
}

func TestDBSPIVMProperty500Sequences(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	filterA := func(e ZSetEntry) bool { return e.Val >= -100 && e.Val != 999 }
	filterB := func(e ZSetEntry) bool { return e.GroupKey >= 0 }
	projA := func(e ZSetEntry) ZSetEntry { return ZSetEntry{JoinKey: e.JoinKey, GroupKey: e.GroupKey, Val: e.Val} }
	projB := func(e ZSetEntry) ZSetEntry { return ZSetEntry{JoinKey: e.JoinKey, GroupKey: e.GroupKey, Val: e.Val} }
	combine := func(a, b ZSetEntry) ZSetEntry {
		return ZSetEntry{JoinKey: a.JoinKey, GroupKey: b.GroupKey, Val: a.Val + b.Val}
	}

	const sequences = 600
	const topK = 5
	var gotBuf []IVMGroupResult

	for seq := range sequences {
		pipe := NewDBSPViewPipeline(64, 32, topK, filterA, filterB, projA, projB, combine)
		baseA := make(map[ZSetEntry]int64)
		baseB := make(map[ZSetEntry]int64)
		liveA := make([]ZSetEntry, 0, 32)
		liveB := make([]ZSetEntry, 0, 32)

		// Include skewed keys (0, 1) and wider keys to stress duplicate-key chains & MIN/MAX deletion.
		keyPool := int64(6)
		if seq%3 == 0 {
			keyPool = 2 // extreme skew!
		}
		grpPool := int64(8)
		steps := 12 + rng.Intn(10)

		for step := range steps {
			var dA, dB ZSetBatch
			nOps := 1 + rng.Intn(6)
			for range nOps {
				sideA := rng.Intn(2) == 0
				op := rng.Intn(4) // 0=ins, 1=del, 2=upd, 3=cancel pair
				switch {
				case op == 0 || (sideA && len(liveA) == 0) || (!sideA && len(liveB) == 0):
					jk := rng.Int63n(keyPool)
					gk := rng.Int63n(grpPool) - 1 // includes negative filtered-out GroupKey for B
					val := rng.Int63n(40) - 5
					if rng.Intn(20) == 0 {
						val = 999 // filtered out for A
					}
					if sideA {
						dA.Insert(jk, gk, val)
						liveA = append(liveA, ZSetEntry{JoinKey: jk, GroupKey: gk, Val: val})
					} else {
						dB.Insert(jk, gk, val)
						liveB = append(liveB, ZSetEntry{JoinKey: jk, GroupKey: gk, Val: val})
					}
				case op == 1:
					if sideA {
						i := rng.Intn(len(liveA))
						r := liveA[i]
						liveA[i] = liveA[len(liveA)-1]
						liveA = liveA[:len(liveA)-1]
						dA.Delete(r.JoinKey, r.GroupKey, r.Val)
					} else {
						i := rng.Intn(len(liveB))
						r := liveB[i]
						liveB[i] = liveB[len(liveB)-1]
						liveB = liveB[:len(liveB)-1]
						dB.Delete(r.JoinKey, r.GroupKey, r.Val)
					}
				case op == 2:
					jk := rng.Int63n(keyPool)
					gk := rng.Int63n(grpPool) - 1
					val := rng.Int63n(40) - 5
					if sideA {
						i := rng.Intn(len(liveA))
						old := liveA[i]
						liveA[i] = ZSetEntry{JoinKey: jk, GroupKey: gk, Val: val}
						dA.Update(old.JoinKey, old.GroupKey, old.Val, jk, gk, val)
					} else {
						i := rng.Intn(len(liveB))
						old := liveB[i]
						liveB[i] = ZSetEntry{JoinKey: jk, GroupKey: gk, Val: val}
						dB.Update(old.JoinKey, old.GroupKey, old.Val, jk, gk, val)
					}
				case op == 3:
					// Insert + immediate delete cancellation pair.
					jk := rng.Int63n(keyPool)
					gk := rng.Int63n(grpPool)
					val := rng.Int63n(20)
					if sideA {
						dA.Insert(jk, gk, val)
						dA.Delete(jk, gk, val)
					} else {
						dB.Insert(jk, gk, val)
						dB.Delete(jk, gk, val)
					}
				}
			}
			dA.Consolidate()
			dB.Consolidate()

			// Apply to reference state.
			for _, e := range dA.Entries {
				k := ZSetEntry{JoinKey: e.JoinKey, GroupKey: e.GroupKey, Val: e.Val}
				baseA[k] += e.Weight
				if baseA[k] == 0 {
					delete(baseA, k)
				}
			}
			for _, e := range dB.Entries {
				k := ZSetEntry{JoinKey: e.JoinKey, GroupKey: e.GroupKey, Val: e.Val}
				baseB[k] += e.Weight
				if baseB[k] == 0 {
					delete(baseB, k)
				}
			}

			pipe.Step(&dA, &dB)

			// Verify every single step matches full recompute from scratch!
			wantAll, wantTop := recomputeTwoWayFromScratch(baseA, baseB, filterA, filterB, projA, projB, combine, topK)
			gotBuf = pipe.AppendAllGroups(gotBuf[:0])
			assertIVMGroupsEqual(t, "all", gotBuf, wantAll)
			assertIVMGroupsEqual(t, "topK", pipe.TopK(), wantTop)
			_ = step
		}
	}
}

func TestDBSPMinMaxMultiplicityAndEmptyGroupDeletion(t *testing.T) {
	agg := NewDBSPGroupAggTopK(3, 16)
	var d ZSetBatch
	// Group 1: vals {10, 10, 50, 50}
	d.Insert(0, 1, 10)
	d.Insert(0, 1, 10)
	d.Insert(0, 1, 50)
	d.Insert(0, 1, 50)
	// Group 2: vals {200}
	d.Insert(0, 2, 200)
	agg.Step(&d)

	g1, ok := agg.Lookup(1)
	if !ok || g1.Count != 4 || g1.Sum != 120 || g1.Min != 10 || g1.Max != 50 {
		t.Fatalf("initial g1 mismatch: %+v ok=%v", g1, ok)
	}
	// Delete one 10 and one 50 -> MIN still 10, MAX still 50!
	d.Reset()
	d.Delete(0, 1, 10)
	d.Delete(0, 1, 50)
	agg.Step(&d)
	g1, _ = agg.Lookup(1)
	if g1.Count != 2 || g1.Sum != 60 || g1.Min != 10 || g1.Max != 50 {
		t.Fatalf("after 1st delete g1 mismatch: %+v", g1)
	}
	// Delete second 10 -> MIN advances to 50, MAX is 50!
	d.Reset()
	d.Delete(0, 1, 10)
	agg.Step(&d)
	g1, _ = agg.Lookup(1)
	if g1.Count != 1 || g1.Sum != 50 || g1.Min != 50 || g1.Max != 50 {
		t.Fatalf("after MIN delete g1 mismatch: %+v", g1)
	}
	// Delete group 2 (was #1 in Top-K) -> group 2 disappears, group 1 becomes #1!
	d.Reset()
	d.Delete(0, 2, 200)
	agg.Step(&d)
	if _, ok := agg.Lookup(2); ok {
		t.Fatal("deleted group 2 must not exist")
	}
	if top := agg.TopK(); len(top) != 1 || top[0].GroupKey != 1 {
		t.Fatalf("unexpected TopK after deleting top group: %+v", top)
	}
	// Delete remaining 50 -> group 1 vanishes completely, TopK empty!
	d.Reset()
	d.Delete(0, 1, 50)
	agg.Step(&d)
	if _, ok := agg.Lookup(1); ok || len(agg.TopK()) != 0 {
		t.Fatalf("expected empty view after deleting last row, top=%+v", agg.TopK())
	}
}

func TestDBSPThreeWayEquiJoinParity(t *testing.T) {
	combineAB := func(a, b ZSetEntry) ZSetEntry {
		return ZSetEntry{JoinKey: b.GroupKey, GroupKey: b.GroupKey, Val: a.Val + b.Val}
	}
	combineABC := func(ab, c ZSetEntry) ZSetEntry {
		return ZSetEntry{JoinKey: ab.JoinKey, GroupKey: c.GroupKey, Val: ab.Val + c.Val}
	}
	pipe := NewDBSPThreeWayPipeline(32, 16, 4, combineAB, combineABC)

	var dA, dB, dC ZSetBatch
	dA.Insert(1, 0, 10)
	dA.Insert(2, 0, 20)
	dB.Insert(1, 100, 5)
	dB.Insert(2, 100, 7)
	dC.Insert(100, 9, 1000)
	pipe.Step(&dA, &dB, &dC)

	g, ok := pipe.LookupGroupOrZero(9)
	if !ok || g.Count != 2 || g.Sum != 2042 || g.Min != 1015 || g.Max != 1027 {
		t.Fatalf("3-way initial mismatch: %+v ok=%v", g, ok)
	}

	// Delete row A(1,0,10) -> only A(2)+B(2)+C(100) remains (1027).
	dA.Reset()
	dB.Reset()
	dC.Reset()
	dA.Delete(1, 0, 10)
	pipe.Step(&dA, &dB, &dC)
	g, ok = pipe.LookupGroupOrZero(9)
	if !ok || g.Count != 1 || g.Sum != 1027 || g.Min != 1027 || g.Max != 1027 {
		t.Fatalf("3-way post-delete mismatch: %+v ok=%v", g, ok)
	}
}

func (p *DBSPThreeWayPipeline) LookupGroupOrZero(gk int64) (IVMGroupResult, bool) {
	return p.agg.Lookup(gk)
}

func TestDBSPWarmZeroAllocs(t *testing.T) {
	const base = 10_000
	pipe := NewDBSPViewPipeline(base+64, 512, 10,
		func(e ZSetEntry) bool { return e.Val >= 0 },
		nil, nil, nil,
		func(a, b ZSetEntry) ZSetEntry {
			return ZSetEntry{JoinKey: a.JoinKey, GroupKey: b.GroupKey, Val: a.Val + b.Val}
		},
	)
	var initA, initB ZSetBatch
	for i := int64(1); i <= base; i++ {
		initA.Insert(i, 0, i%100)
		initB.Insert(i, i%256, (i*3)%50)
	}
	pipe.Step(&initA, &initB)

	var dA, dB ZSetBatch
	dA.Entries = make([]ZSetEntry, 0, 16)
	dB.Entries = make([]ZSetEntry, 0, 16)

	// Warm up one insert+delete cycle.
	for step := range 4 {
		dA.Reset()
		dB.Reset()
		if step%2 == 0 {
			for i := int64(1); i <= 5; i++ {
				dA.Insert(i, 0, 10)
			}
		} else {
			for i := int64(1); i <= 5; i++ {
				dA.Delete(i, 0, 10)
			}
		}
		pipe.Step(&dA, &dB)
	}

	if isRaceDetector() {
		return
	}

	toggle := 0
	allocs := alloctest.PerRun(200, func() {
		dA.Reset()
		dB.Reset()
		if toggle&1 == 0 {
			for i := int64(1); i <= 5; i++ {
				dA.Insert(i, 0, 10)
			}
		} else {
			for i := int64(1); i <= 5; i++ {
				dA.Delete(i, 0, 10)
			}
		}
		toggle++
		pipe.Step(&dA, &dB)
	})
	if allocs != 0 {
		t.Errorf("DBSPViewPipeline.Step allocated %.2f allocs/run, want 0", allocs)
	}

	// Consolidate warm zero-alloc check.
	var cb ZSetBatch
	cb.Entries = make([]ZSetEntry, 0, 32)
	cAllocs := alloctest.PerRun(200, func() {
		cb.Reset()
		cb.Insert(3, 1, 9)
		cb.Insert(1, 1, 5)
		cb.Delete(3, 1, 9)
		cb.Insert(2, 1, 7)
		cb.Consolidate()
	})
	if cAllocs != 0 {
		t.Errorf("ZSetBatch.Consolidate allocated %.2f allocs/run, want 0", cAllocs)
	}
}

func BenchmarkDBSP_10RowsIn1MVsFullRecompute(b *testing.B) {
	const rows = 1_000_000
	const groups = 1_024
	const topK = 10
	combine := func(a, b ZSetEntry) ZSetEntry {
		return ZSetEntry{JoinKey: a.JoinKey, GroupKey: b.GroupKey, Val: a.Val + b.Val}
	}

	pipe := NewDBSPViewPipeline(rows+64, groups+16, topK,
		func(e ZSetEntry) bool { return e.Val >= 0 },
		nil, nil, nil, combine,
	)
	var initA, initB ZSetBatch
	initA.Entries = make([]ZSetEntry, rows)
	initB.Entries = make([]ZSetEntry, rows)
	for i := range rows {
		pk := int64(i + 1)
		initA.Entries[i] = ZSetEntry{JoinKey: pk, GroupKey: 0, Val: pk % 100, Weight: 1}
		initB.Entries[i] = ZSetEntry{JoinKey: pk, GroupKey: pk % groups, Val: (pk * 3) % 50, Weight: 1}
	}
	pipe.Step(&initA, &initB)

	var dA, dB ZSetBatch
	dA.Entries = make([]ZSetEntry, 0, 16)
	dB.Entries = make([]ZSetEntry, 0, 16)
	// Pre-warm arena freelists.
	for i := int64(1); i <= 10; i++ {
		dA.Insert(i*97, 0, 77)
	}
	pipe.Step(&dA, &dB)
	dA.Reset()
	for i := int64(1); i <= 10; i++ {
		dA.Delete(i*97, 0, 77)
	}
	pipe.Step(&dA, &dB)

	b.Run("incremental_10_rows_in_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			dA.Reset()
			dB.Reset()
			if i&1 == 0 {
				for j := int64(1); j <= 10; j++ {
					dA.Insert(j*97, 0, 77)
				}
			} else {
				for j := int64(1); j <= 10; j++ {
					dA.Delete(j*97, 0, 77)
				}
			}
			pipe.Step(&dA, &dB)
		}
	})

	b.Run("full_recompute_1M", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			// Full scan join + group-by + top-k over 1M rows.
			bMap := make([]int64, rows+1)
			bGrp := make([]int64, rows+1)
			for _, e := range initB.Entries {
				bMap[e.JoinKey] = e.Val
				bGrp[e.JoinKey] = e.GroupKey
			}
			gCnt := make([]int64, groups)
			gSum := make([]int64, groups)
			gMin := make([]int64, groups)
			gMax := make([]int64, groups)
			for g := range groups {
				gMin[g] = math.MaxInt64
				gMax[g] = math.MinInt64
			}
			for _, e := range initA.Entries {
				if e.Val < 0 {
					continue
				}
				v := e.Val + bMap[e.JoinKey]
				g := bGrp[e.JoinKey]
				gCnt[g]++
				gSum[g] += v
				if v < gMin[g] {
					gMin[g] = v
				}
				if v > gMax[g] {
					gMax[g] = v
				}
			}
			res := make([]IVMGroupResult, groups)
			for g := range groups {
				res[g] = IVMGroupResult{GroupKey: int64(g), Count: gCnt[g], Sum: gSum[g], Min: gMin[g], Max: gMax[g]}
			}
			slices.SortFunc(res, func(a, b IVMGroupResult) int {
				if a.Sum != b.Sum {
					if a.Sum > b.Sum {
						return -1
					}
					return 1
				}
				return 0
			})
			if len(res) < topK {
				b.Fatal("short")
			}
		}
	})
}
