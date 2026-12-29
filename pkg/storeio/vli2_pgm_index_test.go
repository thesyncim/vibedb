package storeio

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"testing"
)

func verifyVLI2ExactUint64(t *testing.T, label string, keys []uint64, v *VLI2View, probes []uint64) {
	t.Helper()
	maxSpan := int(2*v.Epsilon() + 3)
	for _, k := range probes {
		want := sort.Search(len(keys), func(i int) bool { return keys[i] >= k })
		lo, hi := v.PredictUint64(k)
		if lo < 0 || hi > len(keys) || lo > hi {
			t.Fatalf("%s key=%d: out-of-range bounds [%d, %d) for n=%d", label, k, lo, hi, len(keys))
		}
		if k > v.minKey && k <= v.maxKey && hi-lo > maxSpan {
			t.Fatalf("%s key=%d: span %d exceeds 2*eps+3=%d", label, k, hi-lo, maxSpan)
		}
		if want < lo || want > hi {
			t.Fatalf("%s key=%d: exact lower_bound=%d outside [%d, %d) (eps=%d levels=%d segs=%d)",
				label, k, want, lo, hi, v.Epsilon(), v.Levels(), v.Segments())
		}
		got := v.LowerBoundUint64(keys, k)
		if got != want {
			t.Fatalf("%s key=%d: LowerBoundUint64=%d want=%d", label, k, got, want)
		}
		idx, ok := v.SearchUint64(keys, k)
		wantOK := want < len(keys) && keys[want] == k
		if idx != want || ok != wantOK {
			t.Fatalf("%s key=%d: SearchUint64=(%d,%v) want=(%d,%v)", label, k, idx, ok, want, wantOK)
		}
	}
}

func TestVLI2EdgeCasesAndOverflowSafety(t *testing.T) {
	// Empty.
	raw, v, err := BuildVLI2Uint64Into(nil, nil, 0)
	if err != nil || v.Len() != 0 || v.Levels() != 0 || v.Segments() != 0 || v.Epsilon() != VLI2DefaultEpsilon {
		t.Fatalf("empty build: err=%v len=%d levels=%d segs=%d eps=%d", err, v.Len(), v.Levels(), v.Segments(), v.Epsilon())
	}
	if lo, hi := v.PredictUint64(42); lo != 0 || hi != 0 {
		t.Fatalf("empty predict: [%d,%d)", lo, hi)
	}
	if _, ok := v.SearchUint64(nil, 42); ok {
		t.Fatal("empty search found key")
	}
	if _, err := OpenVLI2View(raw); err != nil {
		t.Fatalf("empty reopen: %v", err)
	}

	// Unsorted / invalid epsilon errors.
	if _, _, err := BuildVLI2Uint64Into(nil, []uint64{10, 5}, 16); err != ErrVLI2Unsorted {
		t.Fatalf("unsorted err = %v, want ErrVLI2Unsorted", err)
	}
	if _, _, err := BuildVLI2Int64Into(nil, []int64{1, -1}, 16); err != ErrVLI2Unsorted {
		t.Fatalf("unsorted int64 err = %v, want ErrVLI2Unsorted", err)
	}
	if _, _, err := BuildVLI2Uint64Into(nil, []uint64{1}, VLI2MaxEpsilon+1); err != ErrVLI2InvalidEpsilon {
		t.Fatalf("bad eps err = %v, want ErrVLI2InvalidEpsilon", err)
	}

	// Single key, two keys, extreme uint64 boundaries.
	cases := []struct {
		name string
		keys []uint64
		eps  uint32
	}{
		{"single_zero", []uint64{0}, 1},
		{"single_max", []uint64{math.MaxUint64}, 16},
		{"two_extremes", []uint64{0, math.MaxUint64}, 1},
		{"three_extremes", []uint64{0, math.MaxUint64 / 2, math.MaxUint64}, 1},
		{"all_dups_max", slices.Repeat([]uint64{math.MaxUint64}, 500), 16},
		{"all_dups_mid", slices.Repeat([]uint64{42}, 500), 4},
		{"dup_run_plus_gap", append(slices.Repeat([]uint64{10}, 1000), 100000, 100001), 16},
		{"dup_run_tight_next", append(slices.Repeat([]uint64{10}, 1000), 11, 12, 13), 16},
		{"huge_gaps", []uint64{0, 1, 1 << 40, (1 << 40) + 1, 1 << 62, math.MaxUint64 - 1, math.MaxUint64}, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, v, err := BuildVLI2Uint64Into(nil, tc.keys, tc.eps)
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			v2, err := OpenVLI2View(raw)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			probes := []uint64{0, 1, 9, 10, 11, 12, 41, 42, 43, 50000, 99999, 100000, 100001, 1 << 40, math.MaxUint64 / 2, math.MaxUint64 - 1, math.MaxUint64}
			for _, k := range tc.keys {
				probes = append(probes, k)
			}
			verifyVLI2ExactUint64(t, tc.name, tc.keys, &v, probes)
			verifyVLI2ExactUint64(t, tc.name+"/reopen", tc.keys, &v2, probes)
		})
	}

	// Signed int64 extremes including MinInt64 and MaxInt64.
	iKeys := []int64{math.MinInt64, math.MinInt64, math.MinInt64 + 1, -1_000_000_000_000, -1, 0, 0, 1, 1_000_000_000_000, math.MaxInt64 - 1, math.MaxInt64}
	iRaw, iv, err := BuildVLI2Int64Into(nil, iKeys, 4)
	if err != nil {
		t.Fatalf("int64 build: %v", err)
	}
	iv2, err := OpenVLI2View(iRaw)
	if err != nil {
		t.Fatalf("int64 reopen: %v", err)
	}
	for _, k := range []int64{math.MinInt64, math.MinInt64 + 1, math.MinInt64 + 2, -500, -1, 0, 1, 500, math.MaxInt64 - 1, math.MaxInt64} {
		want := sort.Search(len(iKeys), func(i int) bool { return iKeys[i] >= k })
		if got := iv.LowerBoundInt64(iKeys, k); got != want {
			t.Fatalf("int64 key=%d got=%d want=%d", k, got, want)
		}
		if got := iv2.LowerBoundInt64(iKeys, k); got != want {
			t.Fatalf("int64 reopen key=%d got=%d want=%d", k, got, want)
		}
		idx, ok := iv2.SearchInt64(iKeys, k)
		wantOK := want < len(iKeys) && iKeys[want] == k
		if idx != want || ok != wantOK {
			t.Fatalf("int64 search key=%d got=(%d,%v) want=(%d,%v)", k, idx, ok, want, wantOK)
		}
	}
}

func TestVLI2Property100KPlusDistributions(t *testing.T) {
	rng := rand.New(rand.NewPCG(2026, 42))
	const n = 100_000

	buildDist := func(name string) []uint64 {
		keys := make([]uint64, n)
		switch name {
		case "sequential":
			for i := range n {
				keys[i] = uint64(i)
			}
		case "noisy_linear":
			var cur uint64
			for i := range n {
				cur += uint64(1 + rng.IntN(5))
				keys[i] = cur
			}
		case "gapped":
			var cur uint64
			for i := range n {
				if i%1000 == 0 {
					cur += uint64(1) << 20
				} else {
					cur += uint64(1 + rng.IntN(3))
				}
				keys[i] = cur
			}
		case "clustered":
			for i := range n {
				cluster := uint64(i/500) * (uint64(1) << 32)
				keys[i] = cluster + uint64(rng.IntN(10000))
			}
			slices.Sort(keys)
		case "duplicates":
			for i := range n {
				keys[i] = uint64(rng.IntN(200)) * 1000
			}
			slices.Sort(keys)
		case "uniform_random":
			for i := range n {
				keys[i] = rng.Uint64()
			}
			slices.Sort(keys)
		case "step_exponential":
			for i := range n {
				shift := uint(i / 4000)
				if shift > 60 {
					shift = 60
				}
				keys[i] = (uint64(1) << shift) + uint64(i%4000)
			}
			slices.Sort(keys)
		}
		return keys
	}

	dists := []string{"sequential", "noisy_linear", "gapped", "clustered", "duplicates", "uniform_random", "step_exponential"}
	for _, dist := range dists {
		keys := buildDist(dist)
		for _, eps := range []uint32{1, 4, 16, 64} {
			raw, v, err := BuildVLI2Uint64Into(nil, keys, eps)
			if err != nil {
				t.Fatalf("%s eps=%d build: %v", dist, eps, err)
			}
			vReopen, err := OpenVLI2View(raw)
			if err != nil {
				t.Fatalf("%s eps=%d reopen: %v", dist, eps, err)
			}
			// Sample 2,000 present + absent gap probes per (dist, eps) => >56k checks +
			// full sequential sweep at eps=16 on uniform_random => >150k total checks.
			probes := make([]uint64, 0, 2100)
			for range 1000 {
				p := keys[rng.IntN(n)]
				probes = append(probes, p)
				if p > 0 {
					probes = append(probes, p-1)
				}
				if p < math.MaxUint64 {
					probes = append(probes, p+1)
				}
			}
			verifyVLI2ExactUint64(t, dist, keys, &vReopen, probes)
			if eps == 16 {
				t.Logf("VLI2 dist=%-16s n=%d eps=%d levels=%d segs=%5d bytes=%6d (%.4f B/key)",
					dist, n, eps, v.Levels(), v.Segments(), v.ByteSize(), v.BytesPerKey())
			}
		}
	}

	// Exhaustive 100,000-key verification on random keys at eps=16.
	randKeys := make([]uint64, n)
	for i := range n {
		randKeys[i] = rng.Uint64()
	}
	slices.Sort(randKeys)
	_, v, err := BuildVLI2Uint64Into(nil, randKeys, 16)
	if err != nil {
		t.Fatal(err)
	}
	verifyVLI2ExactUint64(t, "exhaustive_random_100k", randKeys, &v, randKeys)
}

func TestVLI2CorruptionFailClosed(t *testing.T) {
	keys := make([]uint64, 10_000)
	for i := range keys {
		keys[i] = uint64(i * 17)
	}
	raw, _, err := BuildVLI2Uint64Into(nil, keys, 4)
	if err != nil {
		t.Fatal(err)
	}

	// Truncation at every byte offset.
	for cut := range len(raw) {
		if _, err := OpenVLI2View(raw[:cut]); err == nil {
			t.Fatalf("expected error on truncation at %d/%d", cut, len(raw))
		}
	}
	// Extra trailing byte.
	if _, err := OpenVLI2View(append(slices.Clone(raw), 0)); err == nil {
		t.Fatal("expected error on extra byte")
	}
	// Single-bit flip across header, levelOffs, segments, and CRC trailer.
	for pos := 0; pos < len(raw); pos++ {
		bad := slices.Clone(raw)
		bad[pos] ^= 0x01
		if _, err := OpenVLI2View(bad); err == nil {
			t.Fatalf("expected error on bit flip at %d", pos)
		}
	}

	reCRC := func(buf []byte) []byte {
		c := crc32.Checksum(buf[:len(buf)-4], vli2CRCTable)
		binary.LittleEndian.PutUint32(buf[len(buf)-4:], c)
		return buf
	}

	// Valid CRC but bad magic/version/kind/flags/epsilon/numLevels.
	for _, mutate := range []struct {
		name string
		fn   func([]byte)
	}{
		{"magic", func(b []byte) { b[0] = 'X' }},
		{"version", func(b []byte) { b[4] = 99 }},
		{"keyKind", func(b []byte) { b[5] = 7 }},
		{"flags", func(b []byte) { b[6] = 1 }},
		{"eps_zero", func(b []byte) { binary.LittleEndian.PutUint32(b[8:12], 0) }},
		{"eps_huge", func(b []byte) { binary.LittleEndian.PutUint32(b[8:12], VLI2MaxEpsilon+1) }},
		{"min_gt_max", func(b []byte) { binary.LittleEndian.PutUint64(b[24:32], math.MaxUint64) }},
	} {
		bad := reCRC(slices.Clone(raw))
		mutate.fn(bad)
		bad = reCRC(bad)
		if _, err := OpenVLI2View(bad); err == nil {
			t.Fatalf("expected error for mutated %s with valid CRC", mutate.name)
		}
	}

	// Valid CRC but NaN slope / negative slope / huge intercept on segment 0.
	if len(raw) >= vli2HeaderLen+8+vli2SegmentLen+4 {
		badNaN := slices.Clone(raw)
		numLevels := int(badNaN[7])
		segOff := vli2HeaderLen + (numLevels+1)*4
		binary.LittleEndian.PutUint64(badNaN[segOff+8:segOff+16], math.Float64bits(math.NaN()))
		if _, err := OpenVLI2View(reCRC(badNaN)); err == nil {
			t.Fatal("expected error for NaN slope")
		}
		badNeg := slices.Clone(raw)
		binary.LittleEndian.PutUint64(badNeg[segOff+8:segOff+16], math.Float64bits(-1.0))
		if _, err := OpenVLI2View(reCRC(badNeg)); err == nil {
			t.Fatal("expected error for negative slope")
		}
		badIC := slices.Clone(raw)
		binary.LittleEndian.PutUint64(badIC[segOff+16:segOff+24], uint64(math.MaxInt64))
		if _, err := OpenVLI2View(reCRC(badIC)); err == nil {
			t.Fatal("expected error for out-of-range intercept")
		}
	}
}

func TestVLI2ClampHelpersNoOverflow(t *testing.T) {
	const eps = int64(VLI2MaxEpsilon)
	for _, pred := range []int64{math.MinInt64, math.MinInt64 + 1, -eps, 0, 50, math.MaxInt64 - 1, math.MaxInt64} {
		lo := vli2SubClamp(pred, eps+1, 0, 100)
		hi := vli2AddClamp(pred, eps+2, lo, 100)
		if lo < 0 || lo > hi || hi > 100 {
			t.Fatalf("pred=%d got invalid clamped range [%d, %d)", pred, lo, hi)
		}
	}
	// Verify extreme segment prediction saturates cleanly without wrapping.
	seg := vli2Segment{key: 0, slope: 1e18, intercept: math.MaxInt64 - 10}
	if got := seg.predict(math.MaxUint64); got < 0 {
		t.Fatalf("predict wrapped negative: %d", got)
	}
}

func TestVLI2ZeroAllocs(t *testing.T) {
	rng := rand.New(rand.NewPCG(99, 1))
	const n = 100_000
	keys := make([]uint64, n)
	for i := range n {
		keys[i] = rng.Uint64()
	}
	slices.Sort(keys)
	raw, v, err := BuildVLI2Uint64Into(nil, keys, 16)
	if err != nil {
		t.Fatal(err)
	}
	probe := keys[n/3]
	var view VLI2View

	if a := testing.AllocsPerRun(100, func() {
		if err := OpenVLI2ViewInto(raw, &view); err != nil {
			t.Fatal(err)
		}
	}); a != 0 {
		t.Fatalf("OpenVLI2ViewInto allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(1000, func() {
		lo, hi := v.PredictUint64(probe)
		if lo > hi {
			t.Fatal("bad bounds")
		}
	}); a != 0 {
		t.Fatalf("PredictUint64 allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(1000, func() {
		if idx, ok := v.SearchUint64(keys, probe); !ok || keys[idx] != probe {
			t.Fatal("search miss")
		}
	}); a != 0 {
		t.Fatalf("SearchUint64 allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(1000, func() {
		if idx := v.LowerBoundUint64(keys, probe); keys[idx] != probe {
			t.Fatal("lower bound miss")
		}
	}); a != 0 {
		t.Fatalf("LowerBoundUint64 allocs = %.2f, want 0", a)
	}
}

func FuzzVLI2DecodeAndBuild(f *testing.F) {
	keys := []uint64{1, 2, 3, 100, 100, 100, 50000}
	raw, _, _ := BuildVLI2Uint64Into(nil, keys, 4)
	f.Add(raw)
	f.Add([]byte("VLI2\x01\x00\x00\x00"))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		var v VLI2View
		if err := OpenVLI2ViewInto(data, &v); err == nil {
			_, _ = v.PredictUint64(0)
			_, _ = v.PredictUint64(math.MaxUint64)
			_, _ = v.PredictUint64(uint64(len(data)))
		}
	})
}

func BenchmarkVLI2(b *testing.B) {
	const n = 1_000_000
	rng := rand.New(rand.NewPCG(7, 13))

	makeKeys := func(dist string) []uint64 {
		keys := make([]uint64, n)
		switch dist {
		case "seq":
			for i := range n {
				keys[i] = uint64(i)
			}
		case "noisy_ts":
			var cur uint64 = 1_700_000_000_000
			for i := range n {
				cur += uint64(1 + rng.IntN(10))
				keys[i] = cur
			}
		case "random":
			for i := range n {
				keys[i] = rng.Uint64()
			}
			slices.Sort(keys)
		}
		return keys
	}

	for _, dist := range []string{"seq", "noisy_ts", "random"} {
		keys := makeKeys(dist)
		probes := make([]uint64, 4096)
		for i := range probes {
			probes[i] = keys[rng.IntN(n)]
		}

		for _, eps := range []uint32{16, 64} {
			name := dist + "/eps" + string(rune('0'+eps/10)) + string(rune('0'+eps%10))
			raw, view, err := BuildVLI2Uint64Into(nil, keys, eps)
			if err != nil {
				b.Fatal(err)
			}

			b.Run("lookup_vli2/"+name, func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					idx := view.LowerBoundUint64(keys, probes[i&4095])
					if idx >= n {
						b.Fatal("oob")
					}
				}
				b.ReportMetric(view.BytesPerKey(), "B/row")
				b.ReportMetric(float64(len(raw)), "bytes")
			})

			if eps == 16 {
				b.Run("build_vli2/"+name, func(b *testing.B) {
					buf := make([]byte, 0, len(raw)+1024)
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						var err error
						buf, _, err = BuildVLI2Uint64Into(buf[:0], keys, eps)
						if err != nil {
							b.Fatal(err)
						}
					}
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(n), "ns/row")
				})
			}
		}

		b.Run("lookup_bsearch/"+dist, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				k := probes[i&4095]
				idx := sort.Search(len(keys), func(j int) bool { return keys[j] >= k })
				if idx >= n {
					b.Fatal("oob")
				}
			}
		})

		b.Run("lookup_bsearch_inline/"+dist, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				k := probes[i&4095]
				lo, hi := 0, len(keys)
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					if keys[mid] < k {
						lo = mid + 1
					} else {
						hi = mid
					}
				}
				if lo >= n {
					b.Fatal("oob")
				}
			}
		})
	}

	// Compare against VLI1 on a 256-key window (VLI1's max node size).
	winKeys := make([]uint64, 256)
	var cur uint64 = 1_000_000
	for i := range winKeys {
		cur += uint64(1 + rng.IntN(10))
		winKeys[i] = cur
	}
	var m vli1Model
	m.build(winKeys, 0)
	_, vWin, err := BuildVLI2Uint64Into(nil, winKeys, 16)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("window256_vli1", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			k := winKeys[i&255]
			idx, ok := vli1SearchFloor(winKeys, &m, k)
			if !ok || idx >= 256 {
				b.Fatalf("bad vli1 lookup: idx=%d ok=%v active=%d", idx, ok, m.active)
			}
		}
	})
	b.Run("window256_vli2", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			k := winKeys[i&255]
			idx := vWin.LowerBoundUint64(winKeys, k)
			if idx >= 256 {
				b.Fatal("oob")
			}
		}
		b.ReportMetric(vWin.BytesPerKey(), "B/row")
	})
}
