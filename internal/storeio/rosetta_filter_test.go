package storeio

import (
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"
)

func TestRosettaFilterZeroFalseNegativesAndFPRReport(t *testing.T) {
	const n = 2048
	rng := rand.New(rand.NewSource(42))

	sortedIDs := make([]uint64, n)
	ts1ms := make([]uint64, n)
	zipfKeys := make([]uint64, n)
	uniformU64 := make([]uint64, n)

	for i := range n {
		sortedIDs[i] = uint64(i)*17 + 5
		ts1ms[i] = 1735000000_000_000_000 + uint64(i)*1_000_000
		// Clustered Zipf-like uint64: dense buckets with wide gaps.
		cluster := uint64(i / 32)
		offset := uint64(i%32) * 16
		zipfKeys[i] = (cluster << 20) + offset
		uniformU64[i] = rng.Uint64()
	}
	slices.Sort(uniformU64)

	datasets := []struct {
		name      string
		keys      []uint64
		windowGap func(i int) (lo, hi uint64, ok bool)
		fullGap   func(i int) (lo, hi uint64, ok bool)
		miss      func(i int) (uint64, bool)
	}{
		{
			name: "sorted_ids",
			keys: sortedIDs,
			windowGap: func(i int) (uint64, uint64, bool) {
				if i+1 >= len(sortedIDs) {
					return 0, 0, false
				}
				mid := sortedIDs[i] + 8
				return mid - 2, mid + 2, true
			},
			fullGap: func(i int) (uint64, uint64, bool) {
				if i+1 >= len(sortedIDs) {
					return 0, 0, false
				}
				return sortedIDs[i] + 1, sortedIDs[i+1] - 1, true
			},
			miss: func(i int) (uint64, bool) {
				if i+1 >= len(sortedIDs) {
					return 0, false
				}
				return sortedIDs[i] + 8, true
			},
		},
		{
			name: "timestamps_1ms",
			keys: ts1ms,
			windowGap: func(i int) (uint64, uint64, bool) {
				if i+1 >= len(ts1ms) {
					return 0, 0, false
				}
				mid := ts1ms[i] + 500_000
				return mid - 500, mid + 500, true
			},
			fullGap: func(i int) (uint64, uint64, bool) {
				if i+1 >= len(ts1ms) {
					return 0, 0, false
				}
				return ts1ms[i] + 1, ts1ms[i+1] - 1, true
			},
			miss: func(i int) (uint64, bool) {
				if i+1 >= len(ts1ms) {
					return 0, false
				}
				return ts1ms[i] + 500_000, true
			},
		},
		{
			name: "zipf_clustered",
			keys: zipfKeys,
			windowGap: func(i int) (uint64, uint64, bool) {
				if i+1 >= len(zipfKeys) || zipfKeys[i+1]-zipfKeys[i] <= 4 {
					return 0, 0, false
				}
				mid := zipfKeys[i] + (zipfKeys[i+1]-zipfKeys[i])/2
				half := min(uint64(64), (zipfKeys[i+1]-mid)/2)
				return mid, mid + half, true
			},
			fullGap: func(i int) (uint64, uint64, bool) {
				if i+1 >= len(zipfKeys) || zipfKeys[i+1]-zipfKeys[i] <= 2 {
					return 0, 0, false
				}
				return zipfKeys[i] + 1, zipfKeys[i+1] - 1, true
			},
			miss: func(i int) (uint64, bool) {
				if i+1 >= len(zipfKeys) {
					return 0, false
				}
				return zipfKeys[i] + (zipfKeys[i+1]-zipfKeys[i])/2, true
			},
		},
		{
			name: "uniform_u64",
			keys: uniformU64,
			windowGap: func(i int) (uint64, uint64, bool) {
				if i+1 >= len(uniformU64) || uniformU64[i+1]-uniformU64[i] <= 2 {
					return 0, 0, false
				}
				mid := uniformU64[i] + (uniformU64[i+1]-uniformU64[i])/2
				return mid, mid + min(uint64(1024), (uniformU64[i+1]-mid)/2), true
			},
			fullGap: func(i int) (uint64, uint64, bool) {
				if i+1 >= len(uniformU64) || uniformU64[i+1]-uniformU64[i] <= 2 {
					return 0, 0, false
				}
				return uniformU64[i] + 1, uniformU64[i+1] - 1, true
			},
			miss: func(i int) (uint64, bool) {
				if i+1 >= len(uniformU64) {
					return 0, false
				}
				return uniformU64[i] + (uniformU64[i+1]-uniformU64[i])/2, true
			},
		},
	}

	for _, ds := range datasets {
		for _, bpk := range []int{12, 16, 20} {
			t.Run(fmt.Sprintf("%s/bpk%d", ds.name, bpk), func(t *testing.T) {
				raw, err := BuildRosettaFilterInto(nil, ds.keys, RosettaOptions{BitsPerKey: bpk})
				if err != nil {
					t.Fatalf("build: %v", err)
				}
				var v RosettaFilterView
				if err := OpenRosettaFilterInto(raw, &v); err != nil {
					t.Fatalf("open: %v", err)
				}
				if v.KeyCount() != len(ds.keys) {
					t.Fatalf("KeyCount=%d want=%d", v.KeyCount(), len(ds.keys))
				}

				// 0.00% false negatives on every inserted key and spanning ranges.
				for i, k := range ds.keys {
					if !v.MayExist(k) {
						t.Fatalf("false negative MayExist(%d) at %d", k, i)
					}
					if !v.RangeMayExist(k, k) {
						t.Fatalf("false negative RangeMayExist([%d,%d])", k, k)
					}
					if i > 0 && !v.RangeMayExist(ds.keys[i-1], k) {
						t.Fatalf("false negative RangeMayExist([%d,%d])", ds.keys[i-1], k)
					}
				}

				pointFP, pointTrials := 0, 0
				winFP, winTrials := 0, 0
				fullFP, fullTrials := 0, 0
				for i := range ds.keys {
					if m, ok := ds.miss(i); ok {
						if v.MayExist(m) {
							pointFP++
						}
						pointTrials++
					}
					if lo, hi, ok := ds.windowGap(i); ok {
						if v.RangeMayExist(lo, hi) {
							winFP++
						}
						winTrials++
					}
					if lo, hi, ok := ds.fullGap(i); ok {
						if v.RangeMayExist(lo, hi) {
							fullFP++
						}
						fullTrials++
					}
				}
				t.Logf("%s/bpk%d: actual=%.2f bpk (levels=%d %v) | point=%.2f%% | window=%.2f%% (%d/%d) | full_gap=%.2f%% (%d/%d)",
					ds.name, bpk, v.BitsPerKey(), v.LevelCount(), v.active[:v.activeCount],
					100*float64(pointFP)/float64(pointTrials),
					100*float64(winFP)/float64(winTrials), winFP, winTrials,
					100*float64(fullFP)/float64(fullTrials), fullFP, fullTrials)
				if bpk == 16 {
					winRate := float64(winFP) / float64(winTrials)
					ptRate := float64(pointFP) / float64(pointTrials)
					if winRate >= 0.015 {
						t.Fatalf("%s/bpk16 window FPR %.2f%% >= 1.50%%", ds.name, 100*winRate)
					}
					if ptRate >= 0.01 {
						t.Fatalf("%s/bpk16 point FPR %.2f%% >= 1.00%%", ds.name, 100*ptRate)
					}
				}
			})
		}
	}
}

func TestRosettaSignedInt64AndBoundaries(t *testing.T) {
	keys := []int64{
		math.MinInt64,
		math.MinInt64 + 100,
		-1_000_000,
		-42,
		-1,
		0,
		1,
		42,
		1_000_000,
		math.MaxInt64 - 100,
		math.MaxInt64,
	}
	raw, err := BuildRosettaInt64FilterInto(nil, keys, RosettaOptions{BitsPerKey: 16})
	if err != nil {
		t.Fatal(err)
	}
	var v RosettaFilterView
	if err := OpenRosettaFilterInto(raw, &v); err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		if !v.MayExistInt64(k) {
			t.Fatalf("false negative MayExistInt64(%d)", k)
		}
		if !v.RangeMayExistInt64(k, k) {
			t.Fatalf("false negative RangeMayExistInt64(%d, %d)", k, k)
		}
	}
	if !v.RangeMayExistInt64(-10, 10) || !v.RangeMayExistInt64(math.MinInt64, math.MaxInt64) {
		t.Fatal("false negative on spanning signed ranges")
	}
	if v.RangeMayExistInt64(10, -10) {
		t.Fatal("inverted range must return false")
	}
	// Duplicate / single / empty / unsorted / invalid options.
	for _, tc := range [][]uint64{nil, {77}, {77, 77}} {
		r, err := BuildRosettaFilterInto(nil, tc, RosettaOptions{})
		if err != nil {
			t.Fatal(err)
		}
		var ev RosettaFilterView
		if err := OpenRosettaFilterInto(r, &ev); err != nil {
			t.Fatal(err)
		}
		if len(tc) == 0 && (ev.MayExist(77) || ev.RangeMayExist(0, 100)) {
			t.Fatal("empty filter must reject all queries")
		}
		if len(tc) > 0 && (!ev.MayExist(77) || ev.MayExist(76) || ev.MayExist(78)) {
			t.Fatal("single-key filter exactness failed")
		}
	}
	if _, err := BuildRosettaFilterInto(nil, []uint64{10, 5}, RosettaOptions{}); err == nil {
		t.Fatal("expected ErrRosettaUnsorted")
	}
	if _, err := BuildRosettaInt64FilterInto(nil, []int64{1, -1}, RosettaOptions{}); err == nil {
		t.Fatal("expected ErrRosettaUnsorted for int64")
	}
	if _, err := BuildRosettaFilterInto(nil, nil, RosettaOptions{BitsPerKey: 2}); err == nil {
		t.Fatal("expected ErrRosettaOptions")
	}
}

func TestRosettaFailClosedCorruption(t *testing.T) {
	keys := []uint64{10, 20, 30, 40, 50, 60, 70, 80}
	raw, err := BuildRosettaFilterInto(nil, keys, RosettaOptions{BitsPerKey: 16})
	if err != nil {
		t.Fatal(err)
	}
	var v RosettaFilterView
	for _, bad := range [][]byte{
		nil,
		raw[:8],
		raw[:len(raw)-1],
		append(append([]byte(nil), raw...), 0x00),
	} {
		if err := OpenRosettaFilterInto(bad, &v); err == nil {
			t.Fatalf("expected failure for len=%d", len(bad))
		}
	}
	crcBad := append([]byte(nil), raw...)
	crcBad[len(crcBad)-1] ^= 0xFF
	if err := OpenRosettaFilterInto(crcBad, &v); err == nil {
		t.Fatal("expected CRC failure")
	}
	magicBad := append([]byte(nil), raw...)
	magicBad[0] = 'X'
	if err := OpenRosettaFilterInto(magicBad, &v); err == nil {
		t.Fatal("expected magic failure")
	}
	resign := func(buf []byte) {
		crc := PageChecksum(buf[:len(buf)-rosettaCRCLen])
		buf[len(buf)-4] = byte(crc)
		buf[len(buf)-3] = byte(crc >> 8)
		buf[len(buf)-2] = byte(crc >> 16)
		buf[len(buf)-1] = byte(crc >> 24)
	}
	// Reserved header byte non-zero.
	resBad := append([]byte(nil), raw...)
	resBad[5] = 1
	resign(resBad)
	if err := OpenRosettaFilterInto(resBad, &v); err == nil {
		t.Fatal("expected reserved byte failure")
	}
	// levelMask mismatch with directory.
	maskBad := append([]byte(nil), raw...)
	maskBad[32] ^= 0xFF
	resign(maskBad)
	if err := OpenRosettaFilterInto(maskBad, &v); err == nil {
		t.Fatal("expected levelMask failure")
	}
	// Non-byte-aligned bitCount in first directory entry (if present).
	if raw[6] > 0 {
		bcBad := append([]byte(nil), raw...)
		bcBad[rosettaHeaderLen+8] |= 1
		resign(bcBad)
		if err := OpenRosettaFilterInto(bcBad, &v); err == nil {
			t.Fatal("expected bitCount alignment failure")
		}
		// Zero hashes.
		hBad := append([]byte(nil), raw...)
		hBad[rosettaHeaderLen+1] = 0
		resign(hBad)
		if err := OpenRosettaFilterInto(hBad, &v); err == nil {
			t.Fatal("expected zero hashes failure")
		}
	}
	// keyCount=1 with non-zero levelCount.
	oneBad := append([]byte(nil), raw...)
	oneBad[8], oneBad[9], oneBad[10], oneBad[11] = 1, 0, 0, 0
	resign(oneBad)
	if err := OpenRosettaFilterInto(oneBad, &v); err == nil {
		t.Fatal("expected single-key levelCount failure")
	}
	if err := OpenRosettaFilterInto(raw, nil); err == nil {
		t.Fatal("expected nil dst failure")
	}
}

func TestRosettaRandomizedOracleNoFalseNegatives(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	for trial := range 25 {
		n := 1 + rng.Intn(512)
		keys := make([]uint64, n)
		for i := range n {
			switch trial % 4 {
			case 0:
				keys[i] = uint64(rng.Intn(100_000))
			case 1:
				keys[i] = rng.Uint64()
			case 2:
				keys[i] = (uint64(rng.Intn(8)) << 28) + uint64(rng.Intn(4096))
			case 3:
				keys[i] = math.MaxUint64 - uint64(rng.Intn(10_000))
			}
		}
		if trial == 0 {
			keys[0] = 0
			keys[len(keys)-1] = math.MaxUint64
		}
		slices.Sort(keys)
		bpk := 12 + (trial%3)*4
		raw, err := BuildRosettaFilterInto(nil, keys, RosettaOptions{BitsPerKey: bpk})
		if err != nil {
			t.Fatalf("trial %d build: %v", trial, err)
		}
		var v RosettaFilterView
		if err := OpenRosettaFilterInto(raw, &v); err != nil {
			t.Fatalf("trial %d open: %v", trial, err)
		}
		for _, k := range keys {
			if !v.MayExist(k) || !v.RangeMayExist(k, k) {
				t.Fatalf("trial %d false negative on key %d", trial, k)
			}
		}
		for range 200 {
			a := rng.Uint64()
			b := rng.Uint64()
			if a > b {
				a, b = b, a
			}
			idx, _ := slices.BinarySearch(keys, a)
			contains := idx < len(keys) && keys[idx] <= b
			if contains && !v.RangeMayExist(a, b) {
				t.Fatalf("trial %d false negative on [%d, %d] (contains %d)", trial, a, b, keys[idx])
			}
		}
	}
}

func TestRosettaWarmZeroAllocs(t *testing.T) {
	const n = 2048
	keys := make([]uint64, n)
	for i := range n {
		keys[i] = 1735000000_000_000_000 + uint64(i)*1_000_000
	}
	raw, err := BuildRosettaFilterInto(nil, keys, RosettaOptions{BitsPerKey: 16})
	if err != nil {
		t.Fatal(err)
	}
	var v RosettaFilterView
	if err := OpenRosettaFilterInto(raw, &v); err != nil {
		t.Fatal(err)
	}
	check := func(name string, fn func()) {
		t.Helper()
		if a := testing.AllocsPerRun(200, fn); a != 0 {
			t.Fatalf("%s allocated %.2f allocs/run, want 0", name, a)
		}
	}
	check("OpenRosettaFilterInto", func() {
		if err := OpenRosettaFilterInto(raw, &v); err != nil {
			t.Fatal(err)
		}
	})
	check("MayExist_hit", func() {
		if !v.MayExist(keys[500]) {
			t.Fatal("false negative")
		}
	})
	check("MayExist_miss", func() { _ = v.MayExist(keys[500] + 500_000) })
	check("RangeMayExist_gap", func() { _ = v.RangeMayExist(keys[500]+1, keys[501]-1) })
	check("RangeMayExist_hit", func() {
		if !v.RangeMayExist(keys[500]-10, keys[500]+10) {
			t.Fatal("false negative")
		}
	})
}

func BenchmarkRosettaQueries(b *testing.B) {
	const n = 4096
	ts := make([]uint64, n)
	ids := make([]uint64, n)
	for i := range n {
		ts[i] = 1735000000_000_000_000 + uint64(i)*1_000_000
		ids[i] = uint64(i)*17 + 5
	}
	for _, ds := range []struct {
		name string
		keys []uint64
		step uint64
	}{
		{"timestamps_1ms", ts, 1_000_000},
		{"sorted_ids", ids, 17},
	} {
		raw, err := BuildRosettaFilterInto(nil, ds.keys, RosettaOptions{BitsPerKey: 16})
		if err != nil {
			b.Fatal(err)
		}
		var v RosettaFilterView
		if err := OpenRosettaFilterInto(raw, &v); err != nil {
			b.Fatal(err)
		}
		b.Run(ds.name+"/point_hit", func(b *testing.B) {
			b.ReportAllocs()
			b.ReportMetric(v.BitsPerKey(), "bits/key")
			for i := 0; b.Loop(); i++ {
				_ = v.MayExist(ds.keys[i%n])
			}
		})
		b.Run(ds.name+"/point_miss", func(b *testing.B) {
			b.ReportAllocs()
			b.ReportMetric(v.BitsPerKey(), "bits/key")
			half := ds.step / 2
			for i := 0; b.Loop(); i++ {
				_ = v.MayExist(ds.keys[i%(n-1)] + half)
			}
		})
		b.Run(ds.name+"/range_window", func(b *testing.B) {
			b.ReportAllocs()
			b.ReportMetric(v.BitsPerKey(), "bits/key")
			half := ds.step / 2
			w := min(uint64(500), half/2)
			for i := 0; b.Loop(); i++ {
				mid := ds.keys[i%(n-1)] + half
				_ = v.RangeMayExist(mid-w, mid+w)
			}
		})
		b.Run(ds.name+"/range_gap", func(b *testing.B) {
			b.ReportAllocs()
			b.ReportMetric(v.BitsPerKey(), "bits/key")
			for i := 0; b.Loop(); i++ {
				idx := i % (n - 1)
				_ = v.RangeMayExist(ds.keys[idx]+1, ds.keys[idx+1]-1)
			}
		})
	}
}
