package query

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func refNestedLoopJoin(build, probe []AdaptiveJoinTuple) []AdaptiveJoinPair {
	var out []AdaptiveJoinPair
	for _, p := range probe {
		if p.IsNull {
			continue
		}
		for _, b := range build {
			if !b.IsNull && b.Key == p.Key {
				out = append(out, AdaptiveJoinPair{BuildRowID: b.RowID, ProbeRowID: p.RowID})
			}
		}
	}
	return out
}

func makeAdaptiveTuples(n int, keyMod int64, nullEvery int, seed uint64) []AdaptiveJoinTuple {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b9))
	out := make([]AdaptiveJoinTuple, n)
	for i := range n {
		isNull := nullEvery > 0 && i%nullEvery == 0
		var key int64
		if !isNull {
			if keyMod > 0 {
				key = rng.Int64N(keyMod)
			} else {
				key = int64(i)
			}
		}
		out[i] = AdaptiveJoinTuple{Key: key, RowID: uint64(i), IsNull: isNull}
	}
	return out
}

func TestAdaptiveJoinExecBoundaryParity(t *testing.T) {
	sizes := []struct {
		name      string
		rows      int
		nullEvery int
		wantMode  AdaptiveJoinMode
		wantSw    bool
	}{
		{"build_0", 0, 0, AdaptiveModeDirect, false},
		{"build_1", 1, 0, AdaptiveModeDirect, false},
		{"build_16", 16, 0, AdaptiveModeDirect, false},
		{"build_17", 17, 0, AdaptiveModeDirect, false},
		{"build_255", 255, 13, AdaptiveModeDirect, false},
		{"build_256", 256, 0, AdaptiveModeDirect, false},
		{"build_257_nulls_stay_direct", 257, 13, AdaptiveModeDirect, false},
		{"build_257_exact_switch", 257, 0, AdaptiveModeHashBloom, true},
		{"build_1024_dups_nulls", 1024, 13, AdaptiveModeHashBloom, true},
	}

	exec := NewAdaptiveJoinExec(AdaptiveSwitchThreshold)
	var got []AdaptiveJoinPair

	for _, tc := range sizes {
		t.Run(tc.name, func(t *testing.T) {
			build := makeAdaptiveTuples(tc.rows, 32, tc.nullEvery, uint64(tc.rows+1))
			probe := makeAdaptiveTuples(600, 64, 17, uint64(tc.rows+99))

			exec.Reset()
			exec.AddBuildBatch(build)
			exec.FinalizeBuild()

			if exec.Mode() != tc.wantMode || exec.Switched() != tc.wantSw {
				t.Fatalf("mode/switched = (%s, %v), want (%s, %v)", exec.Mode(), exec.Switched(), tc.wantMode, tc.wantSw)
			}
			if (exec.SemiJoinFilter() != nil) != tc.wantSw {
				t.Fatalf("SemiJoinFilter active = %v, want %v", exec.SemiJoinFilter() != nil, tc.wantSw)
			}

			got = exec.ProbeBatch(probe, got[:0])
			stats := exec.Finish()
			if stats.BuildRows != uint64(tc.rows) || stats.ProbeRows != uint64(len(probe)) {
				t.Fatalf("stats counts = (%d,%d), want (%d,%d)", stats.BuildRows, stats.ProbeRows, tc.rows, len(probe))
			}

			want := refNestedLoopJoin(build, probe)
			if !slices.Equal(got, want) {
				t.Fatalf("pair mismatch: got %d pairs, want %d pairs", len(got), len(want))
			}
		})
	}
}

func TestAdaptiveJoinExecLarge50kAndNulls(t *testing.T) {
	const buildN = 50_000
	const probeN = 50_000
	build := make([]AdaptiveJoinTuple, buildN)
	probe := make([]AdaptiveJoinTuple, probeN)
	for i := range buildN {
		build[i] = AdaptiveJoinTuple{Key: int64(i * 3), RowID: uint64(i), IsNull: i%101 == 0}
	}
	// Mix 10% matching keys, 90% absent keys, and NULLs to verify semi-join pushdown.
	for i := range probeN {
		isNull := i%97 == 0
		var key int64
		if i%10 == 0 {
			key = int64((i % buildN) * 3)
		} else {
			key = int64(buildN*10 + i)
		}
		probe[i] = AdaptiveJoinTuple{Key: key, RowID: uint64(i), IsNull: isNull}
	}

	exec := NewAdaptiveJoinExec(AdaptiveSwitchThreshold)
	exec.Prewarm(buildN)
	exec.AddBuildBatch(build)
	exec.FinalizeBuild()

	if !exec.Switched() || exec.Mode() != AdaptiveModeHashBloom {
		t.Fatalf("expected mid-flight switch to hash-bloom")
	}
	dst := make([]AdaptiveJoinPair, 0, 10_000)
	dst = exec.ProbeBatch(probe, dst)
	stats := exec.Finish()

	// Verify exact match count against direct set.
	refMap := make(map[int64]int, buildN)
	for _, b := range build {
		if !b.IsNull {
			refMap[b.Key]++
		}
	}
	wantMatches := 0
	for _, p := range probe {
		if !p.IsNull {
			wantMatches += refMap[p.Key]
		}
	}
	if len(dst) != wantMatches || stats.MatchedPairs != uint64(wantMatches) {
		t.Fatalf("matches got=%d stats=%d want=%d", len(dst), stats.MatchedPairs, wantMatches)
	}
	// Semi-join Bloom filter must reject >80% of non-matching probe keys.
	if stats.BloomTested == 0 || float64(stats.BloomAdmitted) > float64(stats.BloomTested)*0.20 {
		t.Fatalf("expected selective Bloom filtering, got tested=%d admitted=%d", stats.BloomTested, stats.BloomAdmitted)
	}
}

func TestAdaptiveJoinExecLEOFeedback(t *testing.T) {
	leo := NewLEOFeedbackTable(DefaultLEOConfig())
	key := MakeLEOKey(42, 0b1, 0x1234, 0x5678)
	const estRows = 10.0
	const actualRows = 4000

	exec := NewAdaptiveJoinExec(AdaptiveSwitchThreshold)
	exec.Prewarm(actualRows)
	build := makeAdaptiveTuples(actualRows, 0, 0, 7)
	probe := makeAdaptiveTuples(512, 8000, 0, 8)
	dst := make([]AdaptiveJoinPair, 0, 512)

	exec.Reset()
	exec.ConfigureFeedback(leo, key, 1, estRows)
	exec.AddBuildBatch(build)
	exec.FinalizeBuild()
	dst = exec.ProbeBatch(probe, dst)
	stats := exec.Finish()

	if !stats.Switched || !stats.FeedbackRecorded {
		t.Fatalf("expected switched=true feedbackRecorded=true, got %+v", stats)
	}
	adj, ok := leo.AdjustEstimate(key, 1, estRows)
	if !ok || adj <= estRows*5 {
		t.Fatalf("expected LEO adjusted estimate >> %.1f, got (%.2f, ok=%v)", estRows, adj, ok)
	}
}

func TestAdaptiveJoinExecZeroAllocsWarm(t *testing.T) {
	leo := NewLEOFeedbackTable(DefaultLEOConfig())
	key := MakeLEOKey(7, 0b11, 0xabc, 0xdef)
	exec := NewAdaptiveJoinExec(AdaptiveSwitchThreshold)
	exec.Prewarm(2048)

	probe := makeAdaptiveTuples(512, 4096, 23, 19)
	dst := make([]AdaptiveJoinPair, 0, 2048)

	for _, tc := range []struct {
		name  string
		build []AdaptiveJoinTuple
	}{
		{"Direct_16", makeAdaptiveTuples(16, 16, 0, 1)},
		{"Direct_256", makeAdaptiveTuples(256, 128, 19, 2)},
		{"HashBloom_1024", makeAdaptiveTuples(1024, 512, 29, 3)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := func() {
				exec.Reset()
				exec.ConfigureFeedback(leo, key, 1, 100.0)
				exec.AddBuildBatch(tc.build)
				exec.FinalizeBuild()
				dst = exec.ProbeBatch(probe, dst[:0])
				_ = exec.Finish()
			}
			run()
			allocs := alloctest.PerRun(50, run)
			if allocs != 0 {
				t.Fatalf("%s allocated %.2f allocs/run, want 0.00", tc.name, allocs)
			}
		})
	}
}

func TestAdaptiveJoinExecConcurrentBloomRead(t *testing.T) {
	build := makeAdaptiveTuples(2048, 4096, 0, 11)
	exec := NewAdaptiveJoinExec(AdaptiveSwitchThreshold)
	exec.AddBuildBatch(build)
	exec.FinalizeBuild()

	bf := exec.SemiJoinFilter()
	if bf == nil {
		t.Fatal("expected active semi-join filter")
	}
	done := make(chan struct{})
	for g := range 4 {
		go func(id int) {
			defer func() { done <- struct{}{} }()
			var pr joinProbe
			for i := range 500 {
				_ = bf.admits(hashExactJoinInt64(exec.seed, int64(id*1000+i)), &pr)
			}
		}(g)
	}
	for range 4 {
		<-done
	}
}

func BenchmarkAdaptiveJoinExecSkewedTenants(b *testing.B) {
	probe := makeAdaptiveTuples(4096, 100_000, 0, 77)
	dst := make([]AdaptiveJoinPair, 0, 4096)

	for _, buildN := range []int{4, 16, 128, 256, 257, 4096, 16384} {
		build := makeAdaptiveTuples(buildN, 0, 0, uint64(buildN))
		b.Run(fmt.Sprintf("adaptive_build_%d", buildN), func(b *testing.B) {
			exec := NewAdaptiveJoinExec(AdaptiveSwitchThreshold)
			exec.Prewarm(max(buildN, 4096))
			exec.AddBuildBatch(build)
			exec.FinalizeBuild()
			dst = exec.ProbeBatch(probe, dst[:0])
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				exec.Reset()
				exec.AddBuildBatch(build)
				exec.FinalizeBuild()
				dst = exec.ProbeBatch(probe, dst[:0])
				_ = exec.Finish()
			}
		})
		b.Run(fmt.Sprintf("always_hash_build_%d", buildN), func(b *testing.B) {
			exec := NewAdaptiveJoinExec(AdaptiveSwitchThreshold)
			exec.Prewarm(max(buildN, 4096))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				exec.Reset()
				exec.switchToHashMode()
				exec.AddBuildBatch(build)
				exec.FinalizeBuild()
				dst = exec.ProbeBatch(probe, dst[:0])
				_ = exec.Finish()
			}
		})
	}
}
