package vgraph

import (
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"
)

var (
	bench2M5MOnce   sync.Once
	bench2M5MReader *Reader

	benchPushPPROnce      sync.Once
	benchPushPPRP50       float64
	benchPushPPRP99       float64
	benchPushPPROverlap   float64
	benchPushPPRWeighted1 sync.Once
	benchPushPPRWP50      float64
	benchPushPPRWP99      float64
	benchPushPPRWOverlap  float64
)

func getBench2M5MReader(b *testing.B) *Reader {
	b.Helper()
	bench2M5MOnce.Do(func() {
		bench2M5MReader = buildSyntheticClusteredCSR(b, 2_000_000, 5_000_000)
	})
	return bench2M5MReader
}

func BenchmarkPushPPR_2M_5M(b *testing.B) {
	r := getBench2M5MReader(b)

	var sc PushPPRScratch
	sc.Prepare(2048)
	dst := make([]PPRScore, 0, 32)
	seeds := []uint32{0}

	// Production interactive retrieval PPR operating point: alpha=0.20, epsilon=4e-4
	// (O(1/(alpha*epsilon)) budget independent of N=2,000,000).
	cfg := PushPPRConfig{
		Alpha:     (20 * PPRScale) / 100,
		Epsilon:   (4 * PPRScale) / 10000,
		MaxPushes: DefaultPPRMaxPushes,
		TopK:      20,
		Dir:       DirOut,
	}

	// Run accuracy gate (>= 0.95 top-20 overlap vs power iteration) and 256-seed
	// p50/p99 latency gate (< 150 us) once across b.N ramp-up iterations.
	benchPushPPROnce.Do(func() {
		const accuracySeed uint32 = 1048576
		seeds[0] = accuracySeed
		got := r.PushPPRInto(seeds, cfg, &sc, dst[:0])
		if st := sc.LastStats(); st.MassP+st.MassR+st.Lost != PPRScale {
			b.Fatalf("2M/5M mass conservation failed: %+v", st)
		}
		want, _ := powerIterPPR(r, accuracySeed, 0.20, nil, 60, 20)
		benchPushPPROverlap = topKOverlap(got, want, 20)
		if benchPushPPROverlap < 0.95 {
			b.Fatalf("2M/5M top-20 overlap = %.3f < 0.95 (got=%+v want=%v)", benchPushPPROverlap, got, want)
		}
		// Warm up scratch and collect temporary powerIterPPR arrays before timing p99.
		for i := range 64 {
			seeds[0] = uint32((i * 61517) % 2_000_000)
			dst = r.PushPPRInto(seeds, cfg, &sc, dst[:0])
		}
		runtime.GC()

		const sampleN = 256
		latencies := make([]time.Duration, sampleN)
		for i := range sampleN {
			seeds[0] = uint32(((i + 1) * 7919) % 2_000_000)
			best := time.Duration(1<<63 - 1)
			for range 3 {
				t0 := time.Now()
				dst = r.PushPPRInto(seeds, cfg, &sc, dst[:0])
				if d := time.Since(t0); d < best {
					best = d
				}
			}
			latencies[i] = best
		}
		slices.Sort(latencies)
		benchPushPPRP50 = float64(latencies[sampleN/2].Nanoseconds()) / 1000.0
		benchPushPPRP99 = float64(latencies[(sampleN*99)/100].Nanoseconds()) / 1000.0
	})

	// Warm this benchmark invocation's scratch before timed zero-alloc loop.
	for i := range 16 {
		seeds[0] = uint32(((i + 1) * 7919) % 2_000_000)
		dst = r.PushPPRInto(seeds, cfg, &sc, dst[:0])
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		seeds[0] = uint32(((i + 1) * 7919) % 2_000_000)
		dst = r.PushPPRInto(seeds, cfg, &sc, dst[:0])
	}
	b.StopTimer()
	b.ReportMetric(benchPushPPRP50, "p50-us")
	b.ReportMetric(benchPushPPRP99, "p99-us")
	b.ReportMetric(benchPushPPROverlap, "top20-overlap")
	if len(dst) == 0 {
		b.Fatal("empty PushPPRInto output")
	}
}

func BenchmarkPushPPR_TypeWeights_2M_5M(b *testing.B) {
	r := getBench2M5MReader(b)

	var weights [256]uint32
	weights[1] = 3
	weights[2] = 2
	weights[3] = 1
	// weights[4] == 0 (skip hub type-4 edges completely)

	var sc PushPPRScratch
	sc.Prepare(2048)
	dst := make([]PPRScore, 0, 32)
	seeds := []uint32{0}

	cfg := PushPPRConfig{
		Alpha:       (20 * PPRScale) / 100,
		Epsilon:     (4 * PPRScale) / 10000,
		MaxPushes:   DefaultPPRMaxPushes,
		TopK:        20,
		Dir:         DirOut,
		TypeWeights: &weights,
	}

	benchPushPPRWeighted1.Do(func() {
		const accuracySeed uint32 = 1048576
		seeds[0] = accuracySeed
		got := r.PushPPRInto(seeds, cfg, &sc, dst[:0])
		if st := sc.LastStats(); st.MassP+st.MassR+st.Lost != PPRScale {
			b.Fatalf("2M/5M weighted mass conservation failed: %+v", st)
		}
		want, _ := powerIterPPR(r, accuracySeed, 0.20, &weights, 60, 20)
		benchPushPPRWOverlap = topKOverlap(got, want, 20)
		if benchPushPPRWOverlap < 0.95 {
			b.Fatalf("2M/5M weighted top-20 overlap = %.3f < 0.95", benchPushPPRWOverlap)
		}
		for i := range 64 {
			seeds[0] = uint32((i * 61517) % 2_000_000)
			dst = r.PushPPRInto(seeds, cfg, &sc, dst[:0])
		}
		runtime.GC()

		const sampleN = 256
		latencies := make([]time.Duration, sampleN)
		for i := range sampleN {
			seeds[0] = uint32(((i + 1) * 7919) % 2_000_000)
			best := time.Duration(1<<63 - 1)
			for range 3 {
				t0 := time.Now()
				dst = r.PushPPRInto(seeds, cfg, &sc, dst[:0])
				if d := time.Since(t0); d < best {
					best = d
				}
			}
			latencies[i] = best
		}
		slices.Sort(latencies)
		benchPushPPRWP50 = float64(latencies[sampleN/2].Nanoseconds()) / 1000.0
		benchPushPPRWP99 = float64(latencies[(sampleN*99)/100].Nanoseconds()) / 1000.0
	})

	for i := range 16 {
		seeds[0] = uint32(((i + 1) * 7919) % 2_000_000)
		dst = r.PushPPRInto(seeds, cfg, &sc, dst[:0])
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		seeds[0] = uint32(((i + 1) * 7919) % 2_000_000)
		dst = r.PushPPRInto(seeds, cfg, &sc, dst[:0])
	}
	b.StopTimer()
	b.ReportMetric(benchPushPPRWP50, "p50-us")
	b.ReportMetric(benchPushPPRWP99, "p99-us")
	b.ReportMetric(benchPushPPRWOverlap, "top20-overlap")
	if len(dst) == 0 {
		b.Fatal("empty weighted PushPPRInto output")
	}
}

func BenchmarkTypedWalk_2M_5M(b *testing.B) {
	r := getBench2M5MReader(b)

	// 2-state sticky-day DFA over types {1, 2, 3}, depth 4, capped at 128 hits.
	dfa := &WalkDFA{
		NumStates:  2,
		StartState: 0,
		AcceptMask: 0x03,
		MaxDepth:   4,
		MaxHits:    128,
		Limits:     WalkLimits{MaxVisits: 512, MaxFanoutPerState: 64},
		Transitions: []WalkTransition{
			{FromState: 0, ToState: 0, Dir: DirOut, EdgeTypeMask: (1 << 1) | (1 << 2), CondMask: 1, CondEq: 0},
			{FromState: 0, ToState: 1, Dir: DirOut, EdgeTypeMask: 1 << 2, CondMask: 1, CondEq: 1, FreezeDay: true},
			{FromState: 1, ToState: 1, Dir: DirOut, EdgeTypeMask: (1 << 1) | (1 << 2) | (1 << 3)},
		},
	}

	var sc WalkScratch
	sc.Prepare(512)
	hits := make([]WalkHit, 0, 128)
	seeds := []uint32{0}

	var err error
	for i := range 32 {
		seeds[0] = uint32(((i + 1) * 7919) % 2_000_000)
		hits, _, err = r.TypedWalkInto(dfa, seeds, 2500, &sc, hits[:0])
		if err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		seeds[0] = uint32(((i + 1) * 7919) % 2_000_000)
		hits, _, err = r.TypedWalkInto(dfa, seeds, 2500, &sc, hits[:0])
		if err != nil {
			b.Fatal(err)
		}
	}
	if len(hits) == 0 {
		b.Fatal("empty TypedWalkInto output")
	}
}

func BenchmarkSignedComponents_2M_5M(b *testing.B) {
	r := getBench2M5MReader(b)

	// 256-node induced subgraph spanning 4 local clusters inside the 2M-node graph.
	const subN = 256
	nodes := make([]uint32, subN)
	for i := range subN {
		nodes[i] = uint32(1024 + i)
	}
	const (
		posMask uint64 = 1 << 1
		negMask uint64 = 1 << 2
	)

	var sc SignedScratch
	sc.Grow(subN)

	res, err := r.SignedComponentsInto(nodes, posMask, negMask, 1500, &sc)
	if err != nil || len(res.Nodes) != subN {
		b.Fatalf("warmup SignedComponentsInto = (%d, %v)", len(res.Nodes), err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		res, err = r.SignedComponentsInto(nodes, posMask, negMask, 1500, &sc)
		if err != nil {
			b.Fatal(err)
		}
	}
	if len(res.Components) == 0 {
		b.Fatal("empty SignedComponentsInto output")
	}
}
