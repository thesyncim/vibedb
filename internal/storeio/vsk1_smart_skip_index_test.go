package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"testing"
)

func TestVSK1ZeroFalseNegativesAndFPR(t *testing.T) {
	for _, tc := range []struct {
		name      string
		bits      uint8
		ndv       int
		maxFPR    float64
		idealFPR  float64
		leafCount int
	}{
		{"fuse8_small_ndv64", 8, 64, 0.012, 1.0 / 256.0, 4},
		{"fuse8_med_ndv500", 8, 500, 0.008, 1.0 / 256.0, 4},
		{"fuse8_big_ndv4096", 8, 4096, 0.007, 1.0 / 256.0, 2},
		{"fuse8_xlarge_ndv65536", 8, 65536, 0.007, 1.0 / 256.0, 1},
		{"fuse16_small_ndv64", 16, 64, 0.0005, 1.0 / 65536.0, 4},
		{"fuse16_big_ndv4096", 16, 4096, 0.0002, 1.0 / 65536.0, 2},
		{"fuse16_xlarge_ndv65536", 16, 65536, 0.0002, 1.0 / 65536.0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, err := NewVSK1Builder(VSK1Config{NumCols: 2, BBoxDims: 2, Hilbert: true})
			if err != nil {
				t.Fatal(err)
			}
			intSets := make([][]int64, tc.leafCount)
			strSets := make([][][]byte, tc.leafCount)
			for l := range tc.leafCount {
				ints := make([]int64, tc.ndv)
				strs := make([][]byte, tc.ndv)
				base := int64(l * 1_000_000)
				for i := range tc.ndv {
					// Scattered values across [base, base + ndv*10] so min-max does NOT hide FPR.
					ints[i] = base + int64(i*10)
					strs[i] = []byte(fmt.Sprintf("k-%d-%06d", l, i))
				}
				intSets[l] = ints
				strSets[l] = strs
				if err := b.AddLeaf(VSK1LeafInput{
					RowCount: 65536,
					MinCoord: [3]uint32{uint32(l * 100), uint32(l * 50)},
					MaxCoord: [3]uint32{uint32(l*100 + 99), uint32(l*50 + 49)},
					Cols: []VSK1ColInput{
						{FilterBits: tc.bits, Ints: ints},
						{FilterBits: tc.bits, IsString: true, Strings: strs},
					},
				}); err != nil {
					t.Fatal(err)
				}
			}

			raw, err := b.MarshalAppend(nil)
			if err != nil {
				t.Fatal(err)
			}
			v, err := OpenVSK1ZeroCopy(raw)
			if err != nil {
				t.Fatal(err)
			}

			// Strict ZERO false negatives on every inserted int and string key.
			for l := range tc.leafCount {
				for _, x := range intSets[l] {
					if !v.MayContainInt64(l, 0, x) {
						t.Fatalf("FALSE NEGATIVE int leaf=%d val=%d", l, x)
					}
				}
				for _, s := range strSets[l] {
					if !v.MayContainBytes(l, 1, s) {
						t.Fatalf("FALSE NEGATIVE str leaf=%d val=%q", l, s)
					}
				}
			}

			// Measure FPR on absent values strictly inside [min, max] (so min-max cannot help).
			const probes = 50000
			fpInt, fpStr := 0, 0
			for p := range probes {
				x := int64((p%tc.ndv)*10 + 1 + (p/tc.ndv)%9) // never divisible by 10!
				if v.MayContainInt64(0, 0, x) {
					fpInt++
				}
				if v.MayContainBytes(0, 1, []byte(fmt.Sprintf("absent-%08d", p))) {
					fpStr++
				}
			}
			fprInt := float64(fpInt) / float64(probes)
			fprStr := float64(fpStr) / float64(probes)
			bpd := float64(v.FilterBytes()) / float64(tc.leafCount*2*tc.ndv)
			// Compare against classic Bloom filter (1.44 * bits / 8 B/distinct).
			bloomBpd := 1.44 * float64(tc.bits) / 8.0
			sbBloomBpd := 2.0 * float64(tc.bits) / 8.0
			t.Logf("bytes/row=%.4f filter_B/distinct=%.3f (Bloom=%.3f %.1f%% smaller; SplitBlockBloom=%.3f %.1f%% smaller) FPR_int=%.5f FPR_str=%.5f (theory=%.5f)",
				v.BytesPerRow(), bpd, bloomBpd, (1.0-bpd/bloomBpd)*100.0, sbBloomBpd, (1.0-bpd/sbBloomBpd)*100.0, fprInt, fprStr, tc.idealFPR)
			if fprInt > tc.maxFPR || fprStr > tc.maxFPR {
				t.Fatalf("FPR too high: int=%.5f str=%.5f (max=%.5f)", fprInt, fprStr, tc.maxFPR)
			}
		})
	}
}

func TestVSK1SkipRateAndMultiColumnBBox(t *testing.T) {
	// Realistic 1,000-leaf ClickBench/TPC-H style table (65,536 rows/leaf, 65.5M rows):
	// Col 0: tenant_id (NDV=64 per leaf, clustered per leaf)
	// Col 1: status (single-value or 2-value per leaf, low NDV)
	// Col 2: url hash (NDV=200 per leaf, 16-bit fuse)
	// Plus 2D Hilbert bounding box over (tenant_bucket, day_bucket).
	const (
		numLeaves = 1000
		rowsLeaf  = 65536
	)
	b, err := NewVSK1Builder(VSK1Config{NumCols: 3, BBoxDims: 2, Hilbert: true})
	if err != nil {
		t.Fatal(err)
	}
	for l := range numLeaves {
		tenants := make([]int64, 64)
		for i := range 64 {
			tenants[i] = int64(l*64 + i)
		}
		urls := make([][]byte, 200)
		for i := range 200 {
			urls[i] = []byte(fmt.Sprintf("https://example.com/leaf/%d/page/%d", l, i))
		}
		var statusCol VSK1ColInput
		if l%50 == 0 {
			statusCol = VSK1ColInput{AllNull: true}
		} else {
			statusCol = VSK1ColInput{FilterBits: 8, Ints: []int64{int64(l % 5)}}
		}
		if err := b.AddLeaf(VSK1LeafInput{
			RowCount: rowsLeaf,
			MinCoord: [3]uint32{uint32(l * 10), uint32((l % 365) * 2)},
			MaxCoord: [3]uint32{uint32(l*10 + 9), uint32((l%365)*2 + 1)},
			Cols: []VSK1ColInput{
				{FilterBits: 8, Ints: tenants},
				statusCol,
				{FilterBits: 16, IsString: true, Strings: urls},
			},
		}); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := b.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	v, err := OpenVSK1ZeroCopy(raw)
	if err != nil {
		t.Fatal(err)
	}

	// Verify ultra-succinct overhead (< 0.15 B/row!).
	t.Logf("VSK1 65.5M-row 3-col + 2D Hilbert: total=%d B, %.4f B/row, filter=%d B", v.Bytes(), v.BytesPerRow(), v.FilterBytes())
	if v.BytesPerRow() >= 0.15 {
		t.Fatalf("expected < 0.15 B/row, got %.4f", v.BytesPerRow())
	}

	// 1. High-cardinality point query on tenant_id (exists in leaf 42 only).
	target := int64(42*64 + 17)
	kept := 0
	for l := range numLeaves {
		if v.MayContainInt64(l, 0, target) {
			kept++
		}
	}
	skipPoint := float64(numLeaves-kept) / float64(numLeaves) * 100
	t.Logf("point skip rate: %.2f%% (%d/%d leaves kept)", skipPoint, kept, numLeaves)
	if skipPoint < 99.5 || !v.MayContainInt64(42, 0, target) {
		t.Fatalf("unexpected point skip rate %.2f%% kept=%d", skipPoint, kept)
	}

	// 2. IN (...) predicate with 2 matching values (leaves 10 and 777).
	inVals := []int64{10*64 + 1, 777*64 + 5, 99999999}
	keptIn := 0
	for l := range numLeaves {
		if v.MayContainAnyInt64(l, 0, inVals) {
			keptIn++
		}
	}
	skipIn := float64(numLeaves-keptIn) / float64(numLeaves) * 100
	t.Logf("IN(3) skip rate: %.2f%% (%d/%d leaves kept)", skipIn, keptIn, numLeaves)
	if skipIn < 99.5 || !v.MayContainAnyInt64(10, 0, inVals) || !v.MayContainAnyInt64(777, 0, inVals) {
		t.Fatalf("unexpected IN skip rate %.2f%% kept=%d", skipIn, keptIn)
	}

	// 3. String point query with 16-bit Binary-Fuse (exists in leaf 303 only).
	urlTarget := []byte("https://example.com/leaf/303/page/99")
	keptURL := 0
	for l := range numLeaves {
		if v.MayContainBytes(l, 2, urlTarget) {
			keptURL++
		}
	}
	skipURL := float64(numLeaves-keptURL) / float64(numLeaves) * 100
	t.Logf("string 16-bit fuse skip rate: %.2f%% (%d/%d leaves kept)", skipURL, keptURL, numLeaves)
	if skipURL < 99.8 || !v.MayContainBytes(303, 2, urlTarget) {
		t.Fatalf("unexpected URL skip rate %.2f%% kept=%d", skipURL, keptURL)
	}

	// 4. 2D Hilbert bounding box query (matches leaf 500 only).
	keptBox := 0
	for l := range numLeaves {
		if v.MayOverlapBox2D(l, 5000, 5005, uint32((500%365)*2), uint32((500%365)*2)) {
			keptBox++
		}
	}
	skipBox := float64(numLeaves-keptBox) / float64(numLeaves) * 100
	t.Logf("2D bbox skip rate: %.2f%% (%d/%d leaves kept)", skipBox, keptBox, numLeaves)
	if skipBox < 99.8 || !v.MayOverlapBox2D(500, 5000, 5005, uint32((500%365)*2), uint32((500%365)*2)) {
		t.Fatalf("unexpected bbox skip rate %.2f%% kept=%d", skipBox, keptBox)
	}

	// 5. All-null and null-free exact metadata.
	if !v.AllNull(0, 1) || v.NullFree(0, 1) || !v.MayHaveNull(0, 1) {
		t.Fatalf("expected leaf 0 col 1 all-null")
	}
	if v.AllNull(1, 1) || !v.NullFree(1, 1) || v.MayHaveNull(1, 1) {
		t.Fatalf("expected leaf 1 col 1 null-free")
	}
}

func TestVSK1FailClosedCorruption(t *testing.T) {
	b, err := NewVSK1Builder(VSK1Config{NumCols: 1, BBoxDims: 3, Hilbert: false})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.AddLeaf(VSK1LeafInput{
		RowCount: 1000,
		MinCoord: [3]uint32{1, 2, 3},
		MaxCoord: [3]uint32{10, 20, 30},
		Cols:     []VSK1ColInput{{FilterBits: 8, Ints: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}}},
	}); err != nil {
		t.Fatal(err)
	}
	valid, err := b.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenVSK1ZeroCopy(valid); err != nil {
		t.Fatalf("valid VSK1 failed open: %v", err)
	}
	// Truncations.
	for _, cut := range []int{0, 1, 15, 31, 32, len(valid) - 1} {
		if _, err := OpenVSK1ZeroCopy(valid[:cut]); err == nil {
			t.Fatalf("expected error on truncated len=%d", cut)
		}
	}
	// Trailing byte.
	if _, err := OpenVSK1ZeroCopy(append(slices.Clone(valid), 0)); err == nil {
		t.Fatalf("expected error on trailing byte")
	}
	// Bit-flips across header and payload.
	for _, pos := range []int{0, 4, 5, 6, 7, 8, 12, 16, 20, 24, 28, 32, len(valid) - 1} {
		bad := slices.Clone(valid)
		bad[pos] ^= 0x01
		if _, err := OpenVSK1ZeroCopy(bad); err == nil {
			t.Fatalf("expected error on bit-flip at offset %d", pos)
		}
	}
	// Forged CRC with out-of-bounds filterOff.
	forged := slices.Clone(valid)
	descOff := vsk1HdrLen + 4 + (16 + 8*3)
	binary.LittleEndian.PutUint32(forged[descOff+24:descOff+28], 0xfffffff0)
	sum := vsk1CRC32(forged[:vsk1CRCOffset], forged[vsk1HdrLen:])
	binary.LittleEndian.PutUint32(forged[vsk1CRCOffset:vsk1HdrLen], sum)
	if _, err := OpenVSK1ZeroCopy(forged); err == nil {
		t.Fatalf("expected error on forged CRC OOB filterOff")
	}
	// Forged CRC with overflow numLeaves.
	forgedOv := slices.Clone(valid)
	binary.LittleEndian.PutUint32(forgedOv[8:12], math.MaxUint32)
	sumOv := vsk1CRC32(forgedOv[:vsk1CRCOffset], forgedOv[vsk1HdrLen:])
	binary.LittleEndian.PutUint32(forgedOv[vsk1CRCOffset:vsk1HdrLen], sumOv)
	if _, err := OpenVSK1ZeroCopy(forgedOv); err == nil {
		t.Fatalf("expected error on forged CRC overflow numLeaves")
	}
	// Verify round-trip byte equality.
	v, _ := OpenVSK1ZeroCopy(valid)
	if !v.MayOverlapBox3D(0, 5, 6, 15, 16, 25, 26) {
		t.Fatalf("expected 3D box overlap")
	}
	if v.MayOverlapBox3D(0, 11, 12, 15, 16, 25, 26) {
		t.Fatalf("expected 3D box disjoint skip")
	}
	if !bytes.Equal(valid[:4], []byte("VSK1")) {
		t.Fatalf("unexpected magic")
	}
}

func TestVSK1ZeroAllocsWarm(t *testing.T) {
	b, err := NewVSK1Builder(VSK1Config{NumCols: 2, BBoxDims: 2, Hilbert: true})
	if err != nil {
		t.Fatal(err)
	}
	ints := make([]int64, 512)
	strs := make([][]byte, 256)
	for i := range ints {
		ints[i] = int64(i * 3)
	}
	for i := range strs {
		strs[i] = []byte(fmt.Sprintf("tenant-%04d", i))
	}
	if err := b.AddLeaf(VSK1LeafInput{
		RowCount: 65536,
		MinCoord: [3]uint32{0, 0},
		MaxCoord: [3]uint32{100, 100},
		Cols: []VSK1ColInput{
			{FilterBits: 8, Ints: ints},
			{FilterBits: 16, IsString: true, Strings: strs},
		},
	}); err != nil {
		t.Fatal(err)
	}
	raw, err := b.MarshalAppend(nil)
	if err != nil {
		t.Fatal(err)
	}
	v, err := OpenVSK1ZeroCopy(raw)
	if err != nil {
		t.Fatal(err)
	}
	key := []byte("tenant-0042")
	inVals := []int64{1, 2, 4, 60}
	for _, tc := range []struct {
		name string
		fn   func()
	}{
		{"MayContainInt64", func() { _ = v.MayContainInt64(0, 0, 61) }},
		{"MayContainBytes", func() { _ = v.MayContainBytes(0, 1, key) }},
		{"MayContainAnyInt64", func() { _ = v.MayContainAnyInt64(0, 0, inVals) }},
		{"MayOverlapRangeInt64", func() { _ = v.MayOverlapRangeInt64(0, 0, 10, 50) }},
		{"MayOverlapBox2D", func() { _ = v.MayOverlapBox2D(0, 10, 20, 30, 40) }},
	} {
		for range 5 {
			tc.fn()
		}
		if allocs := testing.AllocsPerRun(100, tc.fn); allocs != 0 {
			t.Fatalf("%s warm allocs = %.2f, want 0", tc.name, allocs)
		}
	}
}

func BenchmarkVSK1BuildAndQuery(b *testing.B) {
	const (
		numLeaves = 1000
		ndv       = 128
		rowsLeaf  = 65536
	)
	intCols := make([][]int64, numLeaves)
	for l := range numLeaves {
		vals := make([]int64, ndv)
		for i := range ndv {
			vals[i] = int64(l*ndv + i)
		}
		intCols[l] = vals
	}

	builder, err := NewVSK1Builder(VSK1Config{NumCols: 1, BBoxDims: 2, Hilbert: true})
	if err != nil {
		b.Fatal(err)
	}
	for l := range numLeaves {
		if err := builder.AddLeaf(VSK1LeafInput{
			RowCount: rowsLeaf,
			MinCoord: [3]uint32{uint32(l * 10), uint32(l)},
			MaxCoord: [3]uint32{uint32(l*10 + 9), uint32(l + 1)},
			Cols:     []VSK1ColInput{{FilterBits: 8, Ints: intCols[l]}},
		}); err != nil {
			b.Fatal(err)
		}
	}
	raw, err := builder.MarshalAppend(nil)
	if err != nil {
		b.Fatal(err)
	}
	v, err := OpenVSK1ZeroCopy(raw)
	if err != nil {
		b.Fatal(err)
	}
	b.Logf("VSK1: %d B total, %.4f B/row, filter=%d B (%.3f B/distinct vs Bloom8=1.440 B/distinct)",
		v.Bytes(), v.BytesPerRow(), v.FilterBytes(), float64(v.FilterBytes())/float64(numLeaves*ndv))

	b.Run("build_leaf_128ndv", func(b *testing.B) {
		b.ResetTimer()
		for i := range b.N {
			bld, _ := NewVSK1Builder(VSK1Config{NumCols: 1, BBoxDims: 0})
			_ = bld.AddLeaf(VSK1LeafInput{
				RowCount: rowsLeaf,
				Cols:     []VSK1ColInput{{FilterBits: 8, Ints: intCols[i%numLeaves]}},
			})
		}
	})

	b.Run("query_point_int64_per_leaf", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			_ = v.MayContainInt64(i%numLeaves, 0, int64(500*ndv+17))
		}
	})

	b.Run("query_point_inside_minmax_fuse8", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			// Value strictly inside leaf 0 [0, 254] that exercises the 3-slot Fuse8 probe.
			_ = v.MayContainInt64(0, 0, int64((i%127)+1))
		}
	})

	b.Run("query_bbox2d_per_leaf", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			_ = v.MayOverlapBox2D(i%numLeaves, 5000, 5005, 500, 501)
		}
	})
}
