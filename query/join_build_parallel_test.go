package query

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibedb/store"
)

func TestJoinBuildParallelParityAllKinds(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 99))
	const buildN = 1200 // >= joinBuildBloomMinEntries so Bloom is active.
	const probeN = 6500 // >= joinProbeDefaultParallelMin so multi-worker runs.

	buildMixed := func() (*joinBuild, []scalar, []store.Location) {
		var b joinBuild
		keys := make([]scalar, buildN)
		locs := make([]store.Location, buildN)
		for i := range buildN {
			var k scalar
			switch i % 10 {
			case 0:
				k = scalar{kind: kindNumber, isInt: true, ival: int64(i % 200)}
			case 1:
				k = scalar{kind: kindNumber, num: fmt.Appendf(nil, "%d.0", i%200)}
			case 2:
				k = scalar{kind: kindNumber, num: fmt.Appendf(nil, "%de0", i%200)}
			case 3:
				k = scalar{kind: kindString, sval: fmt.Sprintf("k%d", i%150)}
			case 4:
				k = scalar{kind: kindBool, bval: i%20 == 4}
			case 5:
				k = scalar{kind: kindNumber, num: fmt.Appendf(nil, "%d.5", i%100)}
			default:
				k = scalar{kind: kindNumber, isInt: true, ival: int64(rng.IntN(300))}
			}
			loc := store.Location{Chunk: uint32(i / 64), Slot: uint8(i % 64)}
			keys[i] = k
			locs[i] = loc
			if err := b.add(k, loc); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.index(); err != nil {
			t.Fatal(err)
		}
		if !b.bloom.active() {
			t.Fatal("expected Bloom filter to be active on joinBuild")
		}
		return &b, keys, locs
	}

	build, bKeys, bLocs := buildMixed()
	probeKeys := make([]scalar, probeN)
	for i := range probeN {
		switch rng.IntN(12) {
		case 0:
			probeKeys[i] = scalar{kind: kindNull}
		case 1:
			probeKeys[i] = scalar{kind: kindNumber, num: fmt.Appendf(nil, "%d.0", rng.IntN(400))}
		case 2:
			probeKeys[i] = scalar{kind: kindString, sval: fmt.Sprintf("k%d", rng.IntN(250))}
		case 3:
			probeKeys[i] = scalar{kind: kindBool, bval: rng.IntN(2) == 0}
		case 4:
			probeKeys[i] = scalar{kind: kindNumber, num: fmt.Appendf(nil, "%d.5", rng.IntN(200))}
		default:
			probeKeys[i] = scalar{kind: kindNumber, isInt: true, ival: int64(rng.IntN(1000))}
		}
	}

	// Build naive reference results in exact ascending probe/build order.
	var wantInner, wantLeft []joinProbePair
	var wantSemi, wantAnti []uint32
	for pi, pk := range probeKeys {
		matched := false
		if pk.kind != kindNull {
			for bi, bk := range bKeys {
				if bk.kind == kindNull {
					continue
				}
				if compareScalar(bk, pk) == 0 {
					p := makeJoinProbePair(uint32(pi), bLocs[bi])
					wantInner = append(wantInner, p)
					wantLeft = append(wantLeft, p)
					matched = true
				}
			}
		}
		if matched {
			wantSemi = append(wantSemi, uint32(pi))
		} else {
			wantLeft = append(wantLeft, makeJoinProbeUnmatched(uint32(pi)))
			wantAnti = append(wantAnti, uint32(pi))
		}
	}

	var arena joinProbeArena
	var gotPairs []joinProbePair
	var gotRows []uint32
	for _, disableBloom := range []bool{false, true} {
		for _, workers := range []int{1, 2, 4, 8, 16} {
			opts := joinProbeOptions{
				Workers:      workers,
				MorselSize:   512,
				ParallelMin:  1024,
				DisableBloom: disableBloom,
			}
			var stats joinProbeStats
			gotPairs, stats = build.probePairsBatch(gotPairs, probeKeys, joinProbeInner, opts, &arena)
			if !slices.Equal(gotPairs, wantInner) {
				t.Fatalf("INNER bloomOff=%v w=%d: got %d pairs want %d", disableBloom, workers, len(gotPairs), len(wantInner))
			}
			if !disableBloom && stats.Probed >= stats.Tested {
				t.Fatalf("INNER bloomOff=false w=%d: Bloom did not skip misses: %+v", workers, stats)
			}
			gotPairs, _ = build.probePairsBatch(gotPairs, probeKeys, joinProbeLeft, opts, &arena)
			if !slices.Equal(gotPairs, wantLeft) {
				t.Fatalf("LEFT bloomOff=%v w=%d: got %d pairs want %d", disableBloom, workers, len(gotPairs), len(wantLeft))
			}
			gotRows, _ = build.probeRowsBatch(gotRows, probeKeys, joinProbeSemi, opts, &arena)
			if !slices.Equal(gotRows, wantSemi) {
				t.Fatalf("SEMI bloomOff=%v w=%d: got %d rows want %d", disableBloom, workers, len(gotRows), len(wantSemi))
			}
			gotRows, _ = build.probeRowsBatch(gotRows, probeKeys, joinProbeAnti, opts, &arena)
			if !slices.Equal(gotRows, wantAnti) {
				t.Fatalf("ANTI bloomOff=%v w=%d: got %d rows want %d", disableBloom, workers, len(gotRows), len(wantAnti))
			}
		}
	}
}

func TestJoinBuildParallelInt64ParityAndBloomRates(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 23))
	const buildN = 4096
	const probeN = 16384

	var b joinBuild
	dupMap := make(map[int64][]store.Location, buildN)
	for i := range buildN {
		k := int64(rng.IntN(buildN / 2)) // duplicate keys present
		loc := store.Location{Chunk: uint32(i / 64), Slot: uint8(i % 64)}
		if err := b.add(scalar{kind: kindNumber, isInt: true, ival: k}, loc); err != nil {
			t.Fatal(err)
		}
		dupMap[k] = append(dupMap[k], loc)
	}
	if err := b.index(); err != nil {
		t.Fatal(err)
	}
	if !b.allInt64 || !b.bloom.active() {
		t.Fatalf("expected allInt64=true and bloom.active=true, got %v %v", b.allInt64, b.bloom.active())
	}

	probe := make([]int64, probeN)
	for _, tc := range []struct {
		name string
		hit  int // percent of probe keys drawn from build range
	}{
		{"miss_0pct", 0},
		{"low_1pct", 1},
		{"high_90pct", 90},
	} {
		for i := range probeN {
			if (i*37)%100 < tc.hit {
				probe[i] = int64(rng.IntN(buildN / 2))
			} else {
				probe[i] = int64(buildN + rng.IntN(buildN*100))
			}
		}
		var wantInner, wantLeft []joinProbePair
		var wantSemi, wantAnti []uint32
		for pi, k := range probe {
			locs := dupMap[k]
			if len(locs) > 0 {
				for _, loc := range locs {
					p := makeJoinProbePair(uint32(pi), loc)
					wantInner = append(wantInner, p)
					wantLeft = append(wantLeft, p)
				}
				wantSemi = append(wantSemi, uint32(pi))
			} else {
				wantLeft = append(wantLeft, makeJoinProbeUnmatched(uint32(pi)))
				wantAnti = append(wantAnti, uint32(pi))
			}
		}
		var arena joinProbeArena
		var gotPairs []joinProbePair
		var gotRows []uint32
		for _, workers := range []int{1, 2, 4, 8, 16} {
			opts := joinProbeOptions{Workers: workers, MorselSize: 1024, ParallelMin: 2048}
			var stats joinProbeStats
			gotPairs, stats = b.probeInt64PairsBatch(gotPairs, probe, joinProbeInner, opts, &arena)
			if !slices.Equal(gotPairs, wantInner) {
				t.Fatalf("%s INNER w=%d mismatch: got %d want %d", tc.name, workers, len(gotPairs), len(wantInner))
			}
			if tc.hit == 0 && stats.Probed > uint64(probeN/100) {
				t.Fatalf("%s w=%d: Bloom false positive rate too high: %+v", tc.name, workers, stats)
			}
			if tc.hit == 1 && stats.Probed > uint64(probeN/20) {
				t.Fatalf("%s w=%d: Bloom did not filter 1%% probe: %+v", tc.name, workers, stats)
			}
			gotPairs, _ = b.probeInt64PairsBatch(gotPairs, probe, joinProbeLeft, opts, &arena)
			if !slices.Equal(gotPairs, wantLeft) {
				t.Fatalf("%s LEFT w=%d mismatch", tc.name, workers)
			}
			gotRows, _ = b.probeInt64RowsBatch(gotRows, probe, joinProbeSemi, opts, &arena)
			if !slices.Equal(gotRows, wantSemi) {
				t.Fatalf("%s SEMI w=%d mismatch", tc.name, workers)
			}
			gotRows, _ = b.probeInt64RowsBatch(gotRows, probe, joinProbeAnti, opts, &arena)
			if !slices.Equal(gotRows, wantAnti) {
				t.Fatalf("%s ANTI w=%d mismatch", tc.name, workers)
			}
		}
	}
}

func TestJoinBuildParallelEdgeCases(t *testing.T) {
	var empty joinBuild
	keys := []scalar{{kind: kindNumber, isInt: true, ival: 1}, {kind: kindNull}}
	intKeys := []int64{1, 2, 3}
	var pairs []joinProbePair
	var rows []uint32
	var arena joinProbeArena

	// Inactive build: INNER/SEMI empty, LEFT/ANTI preserve all rows.
	pairs, _ = empty.probePairsBatch(pairs, keys, joinProbeInner, joinProbeOptions{Workers: 4}, &arena)
	if len(pairs) != 0 {
		t.Fatalf("inactive INNER got %d", len(pairs))
	}
	pairs, _ = empty.probePairsBatch(pairs, keys, joinProbeLeft, joinProbeOptions{Workers: 4}, &arena)
	if len(pairs) != 2 || !pairs[0].unmatched || !pairs[1].unmatched {
		t.Fatalf("inactive LEFT got %+v", pairs)
	}
	rows, _ = empty.probeRowsBatch(rows, keys, joinProbeAnti, joinProbeOptions{Workers: 4}, &arena)
	if !slices.Equal(rows, []uint32{0, 1}) {
		t.Fatalf("inactive ANTI got %v", rows)
	}
	rows, _ = empty.probeInt64RowsBatch(rows, intKeys, joinProbeAnti, joinProbeOptions{Workers: 4}, &arena)
	if !slices.Equal(rows, []uint32{0, 1, 2}) {
		t.Fatalf("inactive int64 ANTI got %v", rows)
	}
	// Empty probe slice.
	pairs, _ = empty.probePairsBatch(pairs, nil, joinProbeLeft, joinProbeOptions{Workers: 4}, &arena)
	if len(pairs) != 0 {
		t.Fatalf("empty probe got %d", len(pairs))
	}
	// Small build below joinBuildBloomMinEntries (Bloom disabled).
	var small joinBuild
	for i := range 100 {
		if err := small.add(scalar{kind: kindNumber, isInt: true, ival: int64(i)}, store.Location{Chunk: 0, Slot: uint8(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := small.index(); err != nil {
		t.Fatal(err)
	}
	if small.bloom.active() {
		t.Fatal("expected Bloom disabled below threshold")
	}
	// Probe with 1.0 against allInt64 build (tests canonical hash path).
	pairs, _ = small.probePairsBatch(pairs, []scalar{{kind: kindNumber, num: []byte("7.0")}}, joinProbeInner, joinProbeOptions{Workers: 2}, &arena)
	if len(pairs) != 1 || pairs[0].location() != (store.Location{Chunk: 0, Slot: 7}) {
		t.Fatalf("1.0 vs int64 build got %+v", pairs)
	}
}

func TestJoinBuildBatchZeroAllocs(t *testing.T) {
	const buildN = 4096
	const probeN = 4096
	var b joinBuild
	for i := range buildN {
		if err := b.add(scalar{kind: kindNumber, isInt: true, ival: int64(i)}, store.Location{Chunk: uint32(i / 64), Slot: uint8(i % 64)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.index(); err != nil {
		t.Fatal(err)
	}
	scalarProbe := make([]scalar, probeN)
	intProbe := make([]int64, probeN)
	for i := range probeN {
		v := int64(i * 3)
		scalarProbe[i] = scalar{kind: kindNumber, isInt: true, ival: v}
		intProbe[i] = v
	}
	pairs := make([]joinProbePair, 0, probeN)
	rows := make([]uint32, 0, probeN)
	opts := joinProbeOptions{Workers: 1}
	for _, kind := range []joinProbeKind{joinProbeInner, joinProbeLeft} {
		if n := alloctest.PerRun(50, func() {
			pairs, _ = b.probePairsBatch(pairs, scalarProbe, kind, opts, nil)
		}); n != 0 {
			t.Fatalf("scalar probePairsBatch kind=%d allocated %.2f times per run, want 0", kind, n)
		}
		if n := alloctest.PerRun(50, func() {
			pairs, _ = b.probeInt64PairsBatch(pairs, intProbe, kind, opts, nil)
		}); n != 0 {
			t.Fatalf("int64 probeInt64PairsBatch kind=%d allocated %.2f times per run, want 0", kind, n)
		}
	}
	for _, kind := range []joinProbeKind{joinProbeSemi, joinProbeAnti} {
		if n := alloctest.PerRun(50, func() {
			rows, _ = b.probeRowsBatch(rows, scalarProbe, kind, opts, nil)
		}); n != 0 {
			t.Fatalf("scalar probeRowsBatch kind=%d allocated %.2f times per run, want 0", kind, n)
		}
		if n := alloctest.PerRun(50, func() {
			rows, _ = b.probeInt64RowsBatch(rows, intProbe, kind, opts, nil)
		}); n != 0 {
			t.Fatalf("int64 probeInt64RowsBatch kind=%d allocated %.2f times per run, want 0", kind, n)
		}
	}
}

func BenchmarkJoinBuildParallelProbe(b *testing.B) {
	const buildN = 1 << 18 // 262,144 rows (spills well past L2 to show Bloom + parallel gains)
	const probeN = 1 << 18 // 262,144 probe keys
	rng := rand.New(rand.NewPCG(101, 202))
	var jb joinBuild
	for i := range buildN {
		k := int64(i * 2)
		if err := jb.add(scalar{kind: kindNumber, isInt: true, ival: k}, store.Location{Chunk: uint32(i / 64), Slot: uint8(i % 64)}); err != nil {
			b.Fatal(err)
		}
	}
	if err := jb.index(); err != nil {
		b.Fatal(err)
	}
	probeLow := make([]int64, probeN)
	probeHigh := make([]int64, probeN)
	for i := range probeN {
		if (i*37)%100 < 1 {
			probeLow[i] = int64(rng.IntN(buildN) * 2)
		} else {
			probeLow[i] = int64(rng.IntN(buildN)*2 + 1)
		}
		if (i*37)%100 < 90 {
			probeHigh[i] = int64(rng.IntN(buildN) * 2)
		} else {
			probeHigh[i] = int64(rng.IntN(buildN)*2 + 1)
		}
	}
	for _, ds := range []struct {
		name  string
		probe []int64
	}{
		{"hit=1pct", probeLow},
		{"hit=90pct", probeHigh},
	} {
		for _, bloomOff := range []bool{true, false} {
			bloomName := "bloom=on"
			if bloomOff {
				bloomName = "bloom=off"
			}
			workersList := []int{1}
			if !bloomOff {
				workersList = []int{1, 2, 4, 8, 16}
			}
			for _, w := range workersList {
				b.Run(fmt.Sprintf("%s/%s/w=%d", ds.name, bloomName, w), func(b *testing.B) {
					var arena joinProbeArena
					dst := make([]joinProbePair, 0, probeN)
					opts := joinProbeOptions{Workers: w, MorselSize: 4096, ParallelMin: 4096, DisableBloom: bloomOff}
					// Warm up arena/dst across a few runs to stabilize dynamic morsel slabs.
					for range 4 {
						dst, _ = jb.probeInt64PairsBatch(dst, ds.probe, joinProbeInner, opts, &arena)
					}
					b.ReportAllocs()
					b.SetBytes(int64(probeN * 8))
					b.ResetTimer()
					for b.Loop() {
						dst, _ = jb.probeInt64PairsBatch(dst, ds.probe, joinProbeInner, opts, &arena)
					}
					b.ReportMetric(float64(probeN)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
				})
			}
		}
	}
}

func TestJoinBuildParallelHyperInt64ParityAndZeroAllocs(t *testing.T) {
	rng := rand.New(rand.NewPCG(101, 202))
	const buildN = 40_000
	const probeN = 40_000

	var b joinBuild
	for i := range buildN {
		k := int64(rng.IntN(buildN / 2)) // heavy duplicates
		loc := store.Location{Chunk: uint32(i / 64), Slot: uint8(i % 64)}
		if err := b.add(scalar{kind: kindNumber, isInt: true, ival: k}, loc); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.index(); err != nil {
		t.Fatal(err)
	}

	probe := make([]int64, probeN)
	for i := range probeN {
		probe[i] = int64(rng.IntN(buildN))
	}

	pack := func(ps []joinProbePair) []uint64 {
		out := make([]uint64, len(ps))
		for i, p := range ps {
			out[i] = (uint64(p.probeIdx) << 32) | (uint64(p.buildChunk) << 8) | uint64(p.buildSlot)
		}
		slices.Sort(out)
		return out
	}

	var refSc joinProbeScratch
	refPairs := b.probeInt64PairsMorsel(nil, probe, 0, probeN, joinProbeInner, true, &refSc)
	want := pack(refPairs)

	var arena joinProbeArena
	for _, w := range []int{1, 4} {
		got, stats := b.probeInt64PairsBatch(nil, probe, joinProbeInner, joinProbeOptions{Workers: w}, &arena)
		if stats.Matched != uint64(len(want)) {
			t.Fatalf("w=%d matched=%d, want %d", w, stats.Matched, len(want))
		}
		if !slices.Equal(pack(got), want) {
			t.Fatalf("w=%d hyper multiset parity mismatch (got %d, want %d)", w, len(got), len(want))
		}
	}

	// Zero-alloc warm gate for single-worker HyperExec join dispatch.
	var dst []joinProbePair
	opts1 := joinProbeOptions{Workers: 1}
	dst, _ = b.probeInt64PairsBatch(dst, probe, joinProbeInner, opts1, &arena)
	allocs := alloctest.PerRun(10, func() {
		dst, _ = b.probeInt64PairsBatch(dst, probe, joinProbeInner, opts1, &arena)
	})
	if allocs != 0 {
		t.Fatalf("probeInt64PairsBatch (hyper 1w) allocated %.2f times/run warm, want 0.00", allocs)
	}
}

func BenchmarkJoinBuildHyperVsMorsel(b *testing.B) {
	const buildN = 100_000
	const probeN = 100_000
	var jb joinBuild
	for i := range buildN {
		k := int64(i * 2)
		loc := store.Location{Chunk: uint32(i / 64), Slot: uint8(i % 64)}
		if err := jb.add(scalar{kind: kindNumber, isInt: true, ival: k}, loc); err != nil {
			b.Fatal(err)
		}
	}
	if err := jb.index(); err != nil {
		b.Fatal(err)
	}
	probe := make([]int64, probeN)
	for i := range probeN {
		probe[i] = int64(i)
	}

	b.Run("MorselDirect_1w", func(b *testing.B) {
		var sc joinProbeScratch
		var dst []joinProbePair
		dst = jb.probeInt64PairsMorsel(dst, probe, 0, probeN, joinProbeInner, true, &sc)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dst = jb.probeInt64PairsMorsel(dst[:0], probe, 0, probeN, joinProbeInner, true, &sc)
		}
		b.ReportMetric(float64(probeN*b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("HyperExec_1w", func(b *testing.B) {
		var arena joinProbeArena
		var dst []joinProbePair
		opts := joinProbeOptions{Workers: 1}
		dst, _ = jb.probeInt64PairsBatch(dst, probe, joinProbeInner, opts, &arena)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dst, _ = jb.probeInt64PairsBatch(dst, probe, joinProbeInner, opts, &arena)
		}
		b.ReportMetric(float64(probeN*b.N)/b.Elapsed().Seconds(), "rows/s")
	})
	b.Run("HyperExec_4w", func(b *testing.B) {
		var arena joinProbeArena
		var dst []joinProbePair
		opts := joinProbeOptions{Workers: 4}
		dst, _ = jb.probeInt64PairsBatch(dst, probe, joinProbeInner, opts, &arena)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dst, _ = jb.probeInt64PairsBatch(dst, probe, joinProbeInner, opts, &arena)
		}
		b.ReportMetric(float64(probeN*b.N)/b.Elapsed().Seconds(), "rows/s")
	})
}
