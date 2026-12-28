package query

import (
	"math/rand/v2"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store"
)

func TestCooperativeYieldCheck(t *testing.T) {
	var nilYield *CooperativeYield
	if nilYield.Check() {
		t.Fatal("nil CooperativeYield.Check() = true, want false")
	}
	if nilYield.Count() != 0 {
		t.Fatalf("nil CooperativeYield.Count() = %d, want 0", nilYield.Count())
	}

	var noPending CooperativeYield
	if noPending.Check() {
		t.Fatal("nil Pending Check() = true, want false")
	}
	if noPending.Count() != 0 {
		t.Fatalf("nil Pending Count() = %d, want 0", noPending.Count())
	}

	var pending atomic.Uint32
	var callbacks atomic.Uint64
	y := CooperativeYield{
		Pending: &pending,
		OnYield: func() { callbacks.Add(1) },
	}
	if y.Check() {
		t.Fatal("idle Check() = true, want false")
	}
	if y.Count() != 0 || callbacks.Load() != 0 {
		t.Fatalf("idle got count=%d callbacks=%d, want 0,0", y.Count(), callbacks.Load())
	}

	pending.Store(1)
	if !y.Check() {
		t.Fatal("active Check() = false, want true")
	}
	if y.Count() != 1 || callbacks.Load() != 1 {
		t.Fatalf("active got count=%d callbacks=%d, want 1,1", y.Count(), callbacks.Load())
	}

	// Parallel Check callers must remain race-free with exact counts.
	const goroutines = 8
	const iters = 200
	var trueReturns atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := range goroutines {
		go func(id int) {
			defer wg.Done()
			for i := range iters {
				if (id+i)%3 == 0 {
					pending.Store(1)
				} else if (id+i)%3 == 1 {
					pending.Store(0)
				}
				if y.Check() {
					trueReturns.Add(1)
				}
			}
		}(g)
	}
	wg.Wait()
	if got := y.Count(); got != 1+trueReturns.Load() {
		t.Fatalf("parallel Count() = %d, want %d", got, 1+trueReturns.Load())
	}
	if got := callbacks.Load(); got != y.Count() {
		t.Fatalf("parallel callbacks = %d, want %d", got, y.Count())
	}
}

func TestEddiesFilterCooperativeYield(t *testing.T) {
	const morsels = 12
	const totalRows = morsels * VecVMVectorLen
	rng := rand.New(rand.NewPCG(19, 29))
	col0 := make([]int64, totalRows)
	col1 := make([]int64, totalRows)
	colDict := make([]uint32, totalRows)
	for i := range totalRows {
		col0[i] = int64(rng.IntN(100))
		col1[i] = int64(rng.IntN(50))
		colDict[i] = uint32(rng.IntN(10))
	}
	batch := &EddiesBatch{
		I64:  [][]int64{col0, col1},
		U32:  [][]uint32{colDict},
		Rows: totalRows,
	}
	preds := []EddiesPredicate{
		{Kind: EddiesPredI64Range, ColIdx: 0, Imm: 10, Imm2: 60},
		{Kind: EddiesPredI64Cmp, Cmp: VecCmpGT, ColIdx: 1, Imm: 20},
		{Kind: EddiesPredDictEq, ColIdx: 0, Imm: 3},
	}

	collect := func(ef *EddiesFilter, consumeHook func(offset int)) []int {
		var rows []int
		ef.EvalAllMorsels(batch, func(offset int, sel []uint16) {
			if consumeHook != nil {
				consumeHook(offset)
			}
			for _, r := range sel {
				rows = append(rows, offset+int(r))
			}
		})
		return rows
	}

	refFilter := NewEddiesFilter(preds, 4)
	want := collect(refFilter, nil)

	// Flip Pending to 1 during morsel 2; verify OnYield fires on morsel 3.
	var pending atomic.Uint32
	yieldOffset := -1
	curOffset := -1
	var y CooperativeYield
	y = CooperativeYield{
		Pending: &pending,
		OnYield: func() {
			yieldOffset = curOffset
			pending.Store(0)
		},
	}

	ef := NewEddiesFilter(preds, 4)
	ef.SetYield(&y)
	got := collect(ef, func(offset int) {
		curOffset = offset
		if offset == 2*VecVMVectorLen {
			pending.Store(1)
		}
	})
	if !slices.Equal(got, want) {
		t.Fatalf("yield output mismatch: got %d rows, want %d rows", len(got), len(want))
	}
	if y.Count() != 1 || yieldOffset != 2*VecVMVectorLen {
		t.Fatalf("expected single yield right after morsel 2, got count=%d yieldOffset=%d", y.Count(), yieldOffset)
	}

	// Keep Pending == 1 across the full scan: must yield once per morsel and stay bit-identical.
	var activeCount atomic.Uint64
	pending.Store(1)
	yAll := CooperativeYield{
		Pending: &pending,
		OnYield: func() { activeCount.Add(1) },
	}
	ef.Reset()
	ef.SetYield(&yAll)
	gotAll := collect(ef, nil)
	if !slices.Equal(gotAll, want) {
		t.Fatalf("always-active yield output mismatch: got %d rows, want %d rows", len(gotAll), len(want))
	}
	if yAll.Count() != morsels || activeCount.Load() != morsels {
		t.Fatalf("expected %d yields, got count=%d callbacks=%d", morsels, yAll.Count(), activeCount.Load())
	}

	// Empty EvalMorsel must not yield.
	empty := &EddiesBatch{Rows: 0}
	out := make([]uint16, VecVMVectorLen)
	if n := ef.EvalMorsel(empty, out); n != 0 {
		t.Fatalf("empty EvalMorsel returned %d, want 0", n)
	}
	if yAll.Count() != morsels {
		t.Fatalf("empty EvalMorsel yielded unexpectedly: count=%d, want %d", yAll.Count(), morsels)
	}

	// Detaching yield stops further callbacks.
	ef.SetYield(nil)
	ef.Reset()
	gotDetached := collect(ef, nil)
	if !slices.Equal(gotDetached, want) {
		t.Fatalf("detached yield output mismatch: got %d rows, want %d rows", len(gotDetached), len(want))
	}
	if yAll.Count() != morsels {
		t.Fatalf("detached yield still fired: count=%d, want %d", yAll.Count(), morsels)
	}

	// Idle CooperativeYield and nil yield must allocate 0 times warm.
	pending.Store(0)
	yIdle := CooperativeYield{Pending: &pending}
	ef.SetYield(&yIdle)
	ef.EvalAllMorsels(batch, nil)
	if allocs := alloctest.PerRun(20, func() {
		ef.Reset()
		ef.EvalAllMorsels(batch, nil)
	}); allocs != 0 {
		t.Fatalf("idle yield EvalAllMorsels allocated %.2f allocs/run, want 0", allocs)
	}
	ef.SetYield(nil)
	ef.EvalAllMorsels(batch, nil)
	if allocs := alloctest.PerRun(20, func() {
		ef.Reset()
		ef.EvalAllMorsels(batch, nil)
	}); allocs != 0 {
		t.Fatalf("nil yield EvalAllMorsels allocated %.2f allocs/run, want 0", allocs)
	}
}

func TestJoinProbeMorselYield(t *testing.T) {
	if typeHasPointer(reflect.TypeOf(joinProbeScratch{})) {
		t.Fatal("joinProbeScratch must remain pointer-free (noscan)")
	}

	var jb joinBuild
	for i := range 600 {
		k := int64(i % 200)
		loc := store.Location{Chunk: uint32(i / 64), Slot: uint8(i % 64)}
		if err := jb.add(scalar{kind: kindNumber, isInt: true, ival: k}, loc); err != nil {
			t.Fatal(err)
		}
	}
	if err := jb.index(); err != nil {
		t.Fatal(err)
	}

	const probeN = 4*joinProbeChunkSize + 13
	const wantChunks = 5
	keys := make([]scalar, probeN)
	for i := range probeN {
		if i%17 == 0 {
			keys[i] = scalar{kind: kindNull}
			continue
		}
		keys[i] = scalar{kind: kindNumber, isInt: true, ival: int64(i % 350)}
	}

	var pending atomic.Uint32
	pending.Store(1)

	for _, kind := range []joinProbeKind{joinProbeInner, joinProbeLeft} {
		var scRef, scIdle, scActive joinProbeScratch
		var idleP atomic.Uint32
		var callbacks atomic.Uint64
		yIdle := CooperativeYield{Pending: &idleP}
		yActive := CooperativeYield{Pending: &pending, OnYield: func() { callbacks.Add(1) }}

		want := jb.probePairsMorsel(nil, keys, 0, probeN, kind, true, &scRef)
		gotIdle := jb.probePairsMorselYield(nil, keys, 0, probeN, kind, true, &scIdle, &yIdle)
		gotActive := jb.probePairsMorselYield(nil, keys, 0, probeN, kind, true, &scActive, &yActive)

		if !slices.Equal(gotIdle, want) || scIdle.stats != scRef.stats {
			t.Fatalf("probePairs kind=%d idle mismatch", kind)
		}
		if !slices.Equal(gotActive, want) || scActive.stats != scRef.stats {
			t.Fatalf("probePairs kind=%d active mismatch", kind)
		}
		if yIdle.Count() != 0 {
			t.Fatalf("probePairs kind=%d idle yielded %d times", kind, yIdle.Count())
		}
		if yActive.Count() != wantChunks || callbacks.Load() != wantChunks {
			t.Fatalf("probePairs kind=%d got yields=%d callbacks=%d, want %d", kind, yActive.Count(), callbacks.Load(), wantChunks)
		}
	}

	for _, kind := range []joinProbeKind{joinProbeSemi, joinProbeAnti} {
		var scRef, scIdle, scActive joinProbeScratch
		var idleP atomic.Uint32
		var callbacks atomic.Uint64
		yIdle := CooperativeYield{Pending: &idleP}
		yActive := CooperativeYield{Pending: &pending, OnYield: func() { callbacks.Add(1) }}

		want := jb.probeRowsMorsel(nil, keys, 0, probeN, kind, true, &scRef)
		gotIdle := jb.probeRowsMorselYield(nil, keys, 0, probeN, kind, true, &scIdle, &yIdle)
		gotActive := jb.probeRowsMorselYield(nil, keys, 0, probeN, kind, true, &scActive, &yActive)

		if !slices.Equal(gotIdle, want) || scIdle.stats != scRef.stats {
			t.Fatalf("probeRows kind=%d idle mismatch", kind)
		}
		if !slices.Equal(gotActive, want) || scActive.stats != scRef.stats {
			t.Fatalf("probeRows kind=%d active mismatch", kind)
		}
		if yIdle.Count() != 0 {
			t.Fatalf("probeRows kind=%d idle yielded %d times", kind, yIdle.Count())
		}
		if yActive.Count() != wantChunks || callbacks.Load() != wantChunks {
			t.Fatalf("probeRows kind=%d got yields=%d callbacks=%d, want %d", kind, yActive.Count(), callbacks.Load(), wantChunks)
		}
	}
}

func TestHyperExecCooperativeYield(t *testing.T) {
	sortAgg := func(in []HyperAggGroup) []HyperAggGroup {
		out := slices.Clone(in)
		slices.SortFunc(out, func(a, b HyperAggGroup) int {
			if a.Key < b.Key {
				return -1
			}
			if a.Key > b.Key {
				return 1
			}
			return 0
		})
		return out
	}

	cases := []struct {
		name      string
		n         int
		threshold int
		radixBits int
		workers   int
	}{
		{"Direct_1w", 2_048, 10_000, 0, 1},
		{"Radix_1w", 8_192, 128, 4, 1},
		{"Radix_4w", 8_192, 128, 4, 4},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			left := make([]int64, tc.n)
			right := make([]int64, tc.n)
			vals := make([]int64, tc.n)
			for i := range tc.n {
				left[i] = int64(i % (tc.n / 2))
				right[i] = int64((i * 3) % tc.n)
				vals[i] = int64(i%97) - 40
			}

			var idleP, activeP atomic.Uint32
			activeP.Store(1)
			var aggCB, joinCB atomic.Uint64

			yIdle := &CooperativeYield{Pending: &idleP}
			yAgg := &CooperativeYield{Pending: &activeP, OnYield: func() { aggCB.Add(1) }}
			yJoin := &CooperativeYield{Pending: &activeP, OnYield: func() { joinCB.Add(1) }}

			var aaRef, aaIdle, aaAct HyperAggArena
			cfgBase := HyperConfig{RadixThreshold: tc.threshold, RadixBits: tc.radixBits, Workers: tc.workers}
			wantAgg, err := HyperExecAgg(&aaRef, left, vals, cfgBase)
			if err != nil {
				t.Fatal(err)
			}
			cfgIdle := cfgBase
			cfgIdle.Yield = yIdle
			gotAggIdle, err := HyperExecAgg(&aaIdle, left, vals, cfgIdle)
			if err != nil {
				t.Fatal(err)
			}
			cfgAgg := cfgBase
			cfgAgg.Yield = yAgg
			gotAggAct, err := HyperExecAgg(&aaAct, left, vals, cfgAgg)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(sortAgg(gotAggIdle), sortAgg(wantAgg)) {
				t.Fatal("HyperExecAgg idle yield mismatch")
			}
			if !slices.Equal(sortAgg(gotAggAct), sortAgg(wantAgg)) {
				t.Fatal("HyperExecAgg active yield mismatch")
			}
			if yIdle.Count() != 0 {
				t.Fatalf("HyperExecAgg idle yielded %d times", yIdle.Count())
			}
			if yAgg.Count() == 0 || aggCB.Load() != yAgg.Count() {
				t.Fatalf("HyperExecAgg active yields=%d callbacks=%d, want >0 and equal", yAgg.Count(), aggCB.Load())
			}
			if tc.radixBits > 0 && yAgg.Count() < uint64(1<<tc.radixBits) {
				t.Fatalf("HyperExecAgg radix yields=%d, want >= %d", yAgg.Count(), 1<<tc.radixBits)
			}

			var jaRef, jaIdle, jaAct HyperJoinArena
			wantJoin, err := HyperExecJoin(&jaRef, left, nil, right, nil, cfgBase)
			if err != nil {
				t.Fatal(err)
			}
			wantPairs := hyperJoinPairsSorted(wantJoin)
			gotJoinIdle, err := HyperExecJoin(&jaIdle, left, nil, right, nil, cfgIdle)
			if err != nil {
				t.Fatal(err)
			}
			cfgJoin := cfgBase
			cfgJoin.Yield = yJoin
			gotJoinAct, err := HyperExecJoin(&jaAct, left, nil, right, nil, cfgJoin)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(hyperJoinPairsSorted(gotJoinIdle), wantPairs) {
				t.Fatal("HyperExecJoin idle yield mismatch")
			}
			if !slices.Equal(hyperJoinPairsSorted(gotJoinAct), wantPairs) {
				t.Fatal("HyperExecJoin active yield mismatch")
			}
			if yIdle.Count() != 0 {
				t.Fatalf("HyperExecJoin idle yielded %d times", yIdle.Count())
			}
			if yJoin.Count() == 0 || joinCB.Load() != yJoin.Count() {
				t.Fatalf("HyperExecJoin active yields=%d callbacks=%d, want >0 and equal", yJoin.Count(), joinCB.Load())
			}
			if tc.radixBits > 0 && yJoin.Count() < uint64(1<<tc.radixBits) {
				t.Fatalf("HyperExecJoin radix yields=%d, want >= %d", yJoin.Count(), 1<<tc.radixBits)
			}
		})
	}
}

func TestContinuationQueue(t *testing.T) {
	// Zero-value lazy init.
	var lazy ContinuationQueue
	if !lazy.Empty() || lazy.Len() != 0 || lazy.Cap() != 0 {
		t.Fatalf("zero queue got empty=%v len=%d cap=%d", lazy.Empty(), lazy.Len(), lazy.Cap())
	}
	if lazy.Enqueue(nil) {
		t.Fatal("Enqueue(nil) = true, want false")
	}
	if !lazy.Enqueue(func() bool { return true }) {
		t.Fatal("lazy Enqueue failed")
	}
	if lazy.Cap() != defaultContinuationQueueCap || lazy.Len() != 1 || lazy.Empty() {
		t.Fatalf("lazy after enqueue got cap=%d len=%d empty=%v", lazy.Cap(), lazy.Len(), lazy.Empty())
	}
	if ran := lazy.RunBudget(nil, 0); ran != 0 {
		t.Fatalf("RunBudget(0) = %d, want 0", ran)
	}
	if ran := lazy.RunBudget(nil, 10); ran != 1 || !lazy.Empty() {
		t.Fatalf("lazy drain got ran=%d empty=%v, want 1,true", ran, lazy.Empty())
	}

	// Power-of-two rounding.
	for _, tc := range []struct{ in, want int }{
		{0, defaultContinuationQueueCap},
		{-4, defaultContinuationQueueCap},
		{1, 1},
		{2, 2},
		{3, 4},
		{5, 8},
		{64, 64},
		{65, 128},
	} {
		var q ContinuationQueue
		q.Init(tc.in)
		if q.Cap() != tc.want {
			t.Fatalf("Init(%d) cap = %d, want %d", tc.in, q.Cap(), tc.want)
		}
	}

	// Fair round-robin order and clearing completed slots.
	var q ContinuationQueue
	q.Init(3) // rounds to 4
	var trace []byte
	remA, remB, remC := 3, 2, 1
	q.Enqueue(func() bool {
		trace = append(trace, 'A')
		remA--
		return remA == 0
	})
	q.Enqueue(func() bool {
		trace = append(trace, 'B')
		remB--
		return remB == 0
	})
	q.Enqueue(func() bool {
		trace = append(trace, 'C')
		remC--
		return remC == 0
	})
	if ran := q.RunBudget(nil, 4); ran != 4 {
		t.Fatalf("RunBudget(4) = %d, want 4", ran)
	}
	if string(trace) != "ABCA" || q.Len() != 2 {
		t.Fatalf("after budget 4 got trace=%q len=%d, want %q,2", trace, q.Len(), "ABCA")
	}
	// Every slot except the live head must be nil so GC never retains dead closures.
	nonNil := 0
	for _, fn := range q.buf {
		if fn != nil {
			nonNil++
		}
	}
	if nonNil != q.Len() {
		t.Fatalf("retained %d non-nil slots, want %d", nonNil, q.Len())
	}
	if ran := q.RunBudget(nil, 10); ran != 2 || !q.Empty() {
		t.Fatalf("drain got ran=%d empty=%v, want 2,true", ran, q.Empty())
	}
	if string(trace) != "ABCABA" {
		t.Fatalf("final round-robin trace = %q, want %q", trace, "ABCABA")
	}
	for i, fn := range q.buf {
		if fn != nil {
			t.Fatalf("buf[%d] retained closure after completion", i)
		}
	}

	// Immediate stop when pending becomes non-zero.
	var pending atomic.Uint32
	trace = trace[:0]
	pending.Store(1)
	q.Enqueue(func() bool { trace = append(trace, 'X'); return true })
	q.Enqueue(func() bool { trace = append(trace, 'Y'); return true })
	if ran := q.RunBudget(&pending, 10); ran != 0 || q.Len() != 2 || len(trace) != 0 {
		t.Fatalf("pre-set pending ran=%d len=%d trace=%q", ran, q.Len(), trace)
	}
	pending.Store(0)
	q.Enqueue(func() bool { trace = append(trace, 'Z'); return true })
	q.buf[q.head] = func() bool {
		trace = append(trace, 'X')
		pending.Store(1)
		return true
	}
	if ran := q.RunBudget(&pending, 10); ran != 1 || q.Len() != 2 || string(trace) != "X" {
		t.Fatalf("mid-step pending ran=%d len=%d trace=%q, want 1,2,%q", ran, q.Len(), trace, "X")
	}
	pending.Store(0)
	if ran := q.RunBudget(&pending, 10); ran != 2 || string(trace) != "XYZ" || !q.Empty() {
		t.Fatalf("resume got ran=%d trace=%q empty=%v, want 2,%q,true", ran, trace, q.Empty(), "XYZ")
	}

	// Capacity limit and wraparound.
	q.Init(4)
	var order []int
	for i := range 4 {
		v := i
		if !q.Enqueue(func() bool { order = append(order, v); return true }) {
			t.Fatalf("Enqueue(%d) failed unexpectedly", i)
		}
	}
	if q.Enqueue(func() bool { return true }) {
		t.Fatal("Enqueue past capacity returned true")
	}
	if ran := q.RunBudget(nil, 2); ran != 2 || q.Len() != 2 {
		t.Fatalf("partial drain got ran=%d len=%d, want 2,2", ran, q.Len())
	}
	for i := 4; i < 6; i++ {
		v := i
		if !q.Enqueue(func() bool { order = append(order, v); return true }) {
			t.Fatalf("wraparound Enqueue(%d) failed", i)
		}
	}
	if ran := q.RunBudget(nil, 10); ran != 4 || !q.Empty() {
		t.Fatalf("wraparound drain got ran=%d empty=%v, want 4,true", ran, q.Empty())
	}
	if !slices.Equal(order, []int{0, 1, 2, 3, 4, 5}) {
		t.Fatalf("wraparound order = %v, want [0 1 2 3 4 5]", order)
	}

	// Reentrant Enqueue from inside a step (both done=false and done=true).
	q.Init(2)
	var reent []byte
	spawned := false
	q.Enqueue(func() bool {
		reent = append(reent, 'P')
		if !spawned {
			spawned = true
			if !q.Enqueue(func() bool { reent = append(reent, 'C'); return true }) {
				t.Error("reentrant Enqueue failed")
			}
			return false
		}
		return true
	})
	if ran := q.RunBudget(nil, 10); ran != 3 || !q.Empty() {
		t.Fatalf("reentrant drain got ran=%d empty=%v, want 3,true", ran, q.Empty())
	}
	if string(reent) != "PCP" {
		t.Fatalf("reentrant trace = %q, want %q", reent, "PCP")
	}
}

var morselYieldBenchSink bool

func BenchmarkCooperativeYieldIdle(b *testing.B) {
	b.Run("Nil", func(b *testing.B) {
		var y *CooperativeYield
		b.ReportAllocs()
		b.ResetTimer()
		var sink bool
		for range b.N {
			sink = y.Check()
		}
		morselYieldBenchSink = sink
	})
	b.Run("PendingZero", func(b *testing.B) {
		var pending atomic.Uint32
		y := &CooperativeYield{Pending: &pending}
		b.ReportAllocs()
		b.ResetTimer()
		var sink bool
		for range b.N {
			sink = y.Check()
		}
		morselYieldBenchSink = sink
	})
}

func BenchmarkEddiesEvalAllMorselsWithNilYield(b *testing.B) {
	const morsels = 128
	const totalRows = morsels * VecVMVectorLen
	rng := rand.New(rand.NewPCG(101, 202))
	colHash := make([]int64, totalRows)
	colRange := make([]int64, totalRows)
	colDict := make([]uint32, totalRows)
	for i := range totalRows {
		colHash[i] = int64(rng.IntN(100000))
		colRange[i] = int64(rng.IntN(100))
		colDict[i] = uint32(rng.IntN(50))
	}
	batch := &EddiesBatch{
		I64:  [][]int64{colHash, colRange},
		U32:  [][]uint32{colDict},
		Rows: totalRows,
	}
	preds := []EddiesPredicate{
		{Kind: EddiesPredI64HashMod, ColIdx: 0, Rounds: 16, Imm: 2, Imm2: 0},
		{Kind: EddiesPredI64Range, ColIdx: 1, Imm: 10, Imm2: 59},
		{Kind: EddiesPredDictEq, ColIdx: 0, Imm: 7},
	}
	ef := NewEddiesFilter(preds, EddiesReorderInterval)
	ef.SetYield(nil)
	ef.EvalAllMorsels(batch, nil)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		ef.Reset()
		var matched uint64
		ef.EvalAllMorsels(batch, func(_ int, sel []uint16) {
			matched += uint64(len(sel))
		})
		morselBenchSink = matched
	}
	el := b.Elapsed().Seconds()
	b.ReportMetric(el*1e9/float64(b.N*totalRows), "ns/row")
	b.ReportMetric(float64(b.N*totalRows)/el, "rows/s")
}
