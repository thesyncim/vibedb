package query

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"math/rand"
	"slices"
	"sort"
	"testing"
)

func makeRSDistribution(name string, n int) []uint64 {
	rng := rand.New(rand.NewSource(42))
	keys := make([]uint64, n)
	switch name {
	case "uniform":
		for i := range n {
			keys[i] = rng.Uint64() >> 1
		}
		slices.Sort(keys)
	case "sequential":
		for i := range n {
			keys[i] = uint64(i) * 3
		}
	case "zipf":
		z := rand.NewZipf(rng, 1.35, 1.0, uint64(n*4))
		for i := range n {
			keys[i] = z.Uint64()
		}
		slices.Sort(keys)
	case "timestamp_burst":
		var cur uint64 = 1_700_000_000_000_000_000
		for i := range n {
			if i%1024 == 0 && i > 0 {
				cur += 3_600_000_000 // 1-hour burst jump
			} else {
				cur += uint64(1 + rng.Intn(100))
			}
			keys[i] = cur
		}
	case "clustered":
		for i := range n {
			cluster := uint64((i / 256) * 1_000_000)
			keys[i] = cluster + uint64(rng.Intn(500))
		}
		slices.Sort(keys)
	case "step":
		for i := range n {
			keys[i] = uint64((i / 512) * 100_000)
		}
	case "duplicates":
		for i := range n {
			keys[i] = uint64(i/128) * 1000
		}
	}
	return keys
}

func TestRadixSplineParityAllDistributions(t *testing.T) {
	dists := []string{"uniform", "sequential", "zipf", "timestamp_burst", "clustered", "step", "duplicates"}
	const n = 50_000
	for _, dist := range dists {
		t.Run(dist, func(t *testing.T) {
			keys := makeRSDistribution(dist, n)
			raw, view, err := BuildRadixSplineUint64Into(nil, keys, 32, 16)
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			// Reopen through CRC32C-checked decoder.
			reopen, err := OpenRadixSpline(raw)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			if reopen.Len() != n || reopen.ByteSize() != len(raw) || reopen.SplineCount() != view.SplineCount() {
				t.Fatalf("reopen mismatch")
			}
			t.Logf("dist=%-16s n=%d knots=%4d size=%6d B (%.3f B/key, %.1fx smaller than 24B/key B-Tree)",
				dist, n, reopen.SplineCount(), reopen.ByteSize(), reopen.BytesPerKey(), 24.0/reopen.BytesPerKey())

			// Exhaustively check sampled hits, +1/-1 neighbors, gaps, and extremes.
			probes := []uint64{0, 1, keys[0], keys[n-1], math.MaxUint64}
			if keys[0] > 0 {
				probes = append(probes, keys[0]-1)
			}
			if keys[n-1] < math.MaxUint64 {
				probes = append(probes, keys[n-1]+1)
			}
			for i := 0; i < n; i += 29 {
				k := keys[i]
				probes = append(probes, k)
				if k > 0 {
					probes = append(probes, k-1)
				}
				if k < math.MaxUint64 {
					probes = append(probes, k+1)
				}
			}
			for _, q := range probes {
				wantLB := sort.Search(n, func(i int) bool { return keys[i] >= q })
				gotLB := reopen.LowerBoundUint64(keys, q)
				if gotLB != wantLB {
					lo, hi := reopen.PredictUint64(q)
					t.Fatalf("dist=%s q=%d LowerBound=%d want=%d (pred=[%d,%d])", dist, q, gotLB, wantLB, lo, hi)
				}
				wantOK := wantLB < n && keys[wantLB] == q
				gotIdx, gotOK := reopen.LookupUint64(keys, q)
				if gotOK != wantOK || gotIdx != wantLB {
					t.Fatalf("dist=%s q=%d Lookup=(%d,%v) want=(%d,%v)", dist, q, gotIdx, gotOK, wantLB, wantOK)
				}
			}

			// RangeBounds parity.
			for i := 0; i < n-500; i += 5000 {
				loK, hiK := keys[i], keys[i+400]
				wantS := sort.Search(n, func(j int) bool { return keys[j] >= loK })
				wantE := sort.Search(n, func(j int) bool { return keys[j] > hiK })
				gotS, gotE := reopen.RangeBoundsUint64(keys, loK, hiK)
				if gotS != wantS || gotE != wantE {
					t.Fatalf("dist=%s range [%d,%d]: got=[%d,%d) want=[%d,%d)", dist, loK, hiK, gotS, gotE, wantS, wantE)
				}
			}
		})
	}
}

func TestRadixSplineEdgesSignedAndFailClosed(t *testing.T) {
	// Empty.
	rawE, vE, err := BuildRadixSplineUint64Into(nil, nil, 0, 0)
	if err != nil || vE.Len() != 0 {
		t.Fatalf("empty build: err=%v len=%d", err, vE.Len())
	}
	if _, err := OpenRadixSpline(rawE); err != nil {
		t.Fatalf("empty reopen: %v", err)
	}
	if idx, ok := vE.LookupUint64(nil, 42); ok || idx != 0 {
		t.Fatalf("empty lookup: idx=%d ok=%v", idx, ok)
	}

	// Extreme signed int64 keys.
	sKeys := []int64{math.MinInt64, math.MinInt64, -1_000_000, -1, 0, 0, 1, 1_000_000, math.MaxInt64}
	rawS, vS, err := BuildRadixSplineInt64Into(nil, sKeys, 8, 8)
	if err != nil {
		t.Fatalf("signed build: %v", err)
	}
	if _, err := OpenRadixSpline(rawS); err != nil {
		t.Fatalf("signed reopen: %v", err)
	}
	for _, q := range []int64{math.MinInt64, -500, -1, 0, 1, 500, math.MaxInt64} {
		want := sort.Search(len(sKeys), func(i int) bool { return sKeys[i] >= q })
		if got := vS.LowerBoundInt64(sKeys, q); got != want {
			t.Fatalf("signed q=%d: got=%d want=%d", q, got, want)
		}
	}
	rs, re := vS.RangeBoundsInt64(sKeys, -1, 0)
	if rs != 3 || re != 6 {
		t.Fatalf("signed range [-1,0]: got=[%d,%d) want=[3,6)", rs, re)
	}

	// Unsorted rejected.
	if _, _, err := BuildRadixSplineUint64Into(nil, []uint64{10, 5}, 16, 8); err == nil {
		t.Fatal("expected error for unsorted input")
	}

	// Fail-closed corruption checks.
	good := makeRSDistribution("timestamp_burst", 4096)
	raw, _, err := BuildRadixSplineUint64Into(nil, good, 32, 16)
	if err != nil {
		t.Fatal(err)
	}
	var dst RadixSplineView
	if err := OpenRadixSplineInto(raw[:len(raw)-1], &dst); err == nil {
		t.Fatal("expected error for truncation")
	}
	if err := OpenRadixSplineInto(append(bytes.Clone(raw), 0), &dst); err == nil {
		t.Fatal("expected error for trailing byte")
	}
	mut := bytes.Clone(raw)
	mut[0] = 'X'
	if err := OpenRadixSplineInto(mut, &dst); err == nil {
		t.Fatal("expected error for bad magic")
	}
	mut = bytes.Clone(raw)
	mut[4] = 99
	if err := OpenRadixSplineInto(mut, &dst); err == nil {
		t.Fatal("expected error for bad version")
	}
	mut = bytes.Clone(raw)
	mut[len(mut)/2] ^= 0x20
	if err := OpenRadixSplineInto(mut, &dst); err == nil {
		t.Fatal("expected error for flipped CRC")
	}
	// Non-monotonic spline knot key (with recomputed CRC).
	mut = bytes.Clone(raw)
	radixBuckets := 1 << mut[6]
	splineOff := rsHeaderLen + (radixBuckets+1)*4
	binary.LittleEndian.PutUint64(mut[splineOff+rsKnotBytes:splineOff+rsKnotBytes+8], 0)
	binary.LittleEndian.PutUint32(mut[len(mut)-rsTrailerLen:], crc32.Checksum(mut[:len(mut)-rsTrailerLen], rsCRCTable))
	if err := OpenRadixSplineInto(mut, &dst); err == nil {
		t.Fatal("expected error for non-monotonic spline knot")
	}
}

func TestRadixSplineZeroAllocsWarm(t *testing.T) {
	const n = 100_000
	keys := makeRSDistribution("uniform", n)
	raw, view, err := BuildRadixSplineUint64Into(nil, keys, 32, 16)
	if err != nil {
		t.Fatal(err)
	}
	queries := make([]uint64, 1024)
	for i := range queries {
		queries[i] = keys[(i*97)%n]
	}
	batchOut := make([]int, 0, len(queries))
	var v2 RadixSplineView

	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if a := testing.AllocsPerRun(100, fn); a != 0 {
			t.Fatalf("%s allocated %.2f allocs/run, want 0", name, a)
		}
	}
	check("OpenRadixSplineInto", func() {
		if e := OpenRadixSplineInto(raw, &v2); e != nil {
			panic(e)
		}
	})
	check("LookupUint64", func() {
		if _, ok := view.LookupUint64(keys, queries[17]); !ok {
			panic("miss")
		}
	})
	check("LowerBoundUint64", func() {
		_ = view.LowerBoundUint64(keys, queries[33])
	})
	check("RangeBoundsUint64", func() {
		_, _ = view.RangeBoundsUint64(keys, queries[0], queries[10])
	})
	check("LookupBatchUint64Into", func() {
		batchOut = view.LookupBatchUint64Into(keys, queries, batchOut[:0])
	})
}

func BenchmarkRadixSpline1M(b *testing.B) {
	const n = 1_000_000
	for _, dist := range []string{"uniform", "timestamp_burst", "zipf"} {
		keys := makeRSDistribution(dist, n)
		_, view, err := BuildRadixSplineUint64Into(nil, keys, 32, 16)
		if err != nil {
			b.Fatal(err)
		}
		queries := make([]uint64, 4096)
		for i := range queries {
			queries[i] = keys[(i*2654435761)%n]
		}
		b.Run(fmt.Sprintf("%s/size_knots=%d", dist, view.SplineCount()), func(b *testing.B) {
			b.Logf("%s (1M keys): knots=%d size=%d B (%.4f B/key, %.1fx smaller than 24B/key B-Tree)",
				dist, view.SplineCount(), view.ByteSize(), view.BytesPerKey(), 24.0/view.BytesPerKey())
			b.Run("Build_1M", func(b *testing.B) {
				buf := make([]byte, 0, view.ByteSize()+1024)
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					var e error
					buf, _, e = BuildRadixSplineUint64Into(buf[:0], keys, 32, 16)
					if e != nil {
						b.Fatal(e)
					}
				}
			})
			b.Run("Lookup_RS1", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if _, ok := view.LookupUint64(keys, queries[i&4095]); !ok {
						b.Fatal("miss")
					}
				}
			})
			b.Run("Lookup_sortSearch", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					q := queries[i&4095]
					idx := sort.Search(n, func(j int) bool { return keys[j] >= q })
					if idx >= n || keys[idx] != q {
						b.Fatal("miss")
					}
				}
			})
		})
	}
}
