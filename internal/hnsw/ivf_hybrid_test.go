package hnsw

import (
	"encoding/binary"
	"errors"
	"flag"
	"hash/crc32"
	"math"
	"math/rand"
	"testing"
	"time"
)

var ivfVecsFlag = flag.Int("ivf-vecs", 262144, "vector count for IVF-hybrid scale test and benchmark")

func makeClusteredUnitVecs(n, dim, nClusters int, sigma float32, seed uint64) (ids []uint32, vecs []float32, queries []float32) {
	rng := rand.New(rand.NewSource(int64(seed)))
	centers := make([]float32, nClusters*dim)
	for c := range nClusters {
		base := centers[c*dim : (c+1)*dim]
		for d := range dim {
			base[d] = float32(rng.NormFloat64())
		}
		normalizeUnit(base)
	}
	ids = make([]uint32, n)
	vecs = make([]float32, n*dim)
	for i := range n {
		// Non-identity external IDs ensure direct-scan fallback maps origIdx -> ID properly.
		ids[i] = uint32(100000 + i)
		c := i % nClusters
		src := centers[c*dim : (c+1)*dim]
		dst := vecs[i*dim : (i+1)*dim]
		for d := range dim {
			dst[d] = src[d] + sigma*float32(rng.NormFloat64())
		}
		normalizeUnit(dst)
	}
	const numQueries = 32
	queries = make([]float32, numQueries*dim)
	for q := range numQueries {
		c := rng.Intn(nClusters)
		src := centers[c*dim : (c+1)*dim]
		dst := queries[q*dim : (q+1)*dim]
		for d := range dim {
			dst[d] = src[d] + sigma*float32(rng.NormFloat64())
		}
		normalizeUnit(dst)
	}
	return ids, vecs, queries
}

func normalizeUnit(v []float32) {
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	if sum == 0 {
		return
	}
	inv := float32(1.0 / math.Sqrt(sum))
	for i := range v {
		v[i] *= inv
	}
}

func makeSelectivityFilter(n int, pct float64, seed uint64) []uint64 {
	words := (n + 63) / 64
	mask := make([]uint64, words)
	if pct >= 100 {
		for w := range words {
			mask[w] = ^uint64(0)
		}
		if rem := n & 63; rem != 0 {
			mask[words-1] = (uint64(1) << uint(rem)) - 1
		}
		return mask
	}
	rng := rand.New(rand.NewSource(int64(seed)))
	want := max(1, int(math.Round(float64(n)*pct/100.0)))
	perm := rng.Perm(n)
	for i := range want {
		idx := perm[i]
		mask[idx>>6] |= uint64(1) << uint(idx&63)
	}
	return mask
}

func exactBruteForceTopK(query []float32, ids []uint32, vecs []float32, dim, k int, filter []uint64) []uint32 {
	top := make([]HybridResult, 0, k)
	n := len(ids)
	if filter == nil {
		for i := range n {
			score := 1 - CosineF32(query, vecs[i*dim:(i+1)*dim])
			top = insertHybridTopK(top, k, HybridResult{ID: ids[i], Score: score})
		}
	} else {
		for w, word := range filter {
			if word == 0 {
				continue
			}
			base := w << 6
			if base >= n {
				break
			}
			for word != 0 {
				bit := 0
				for (word & (uint64(1) << uint(bit))) == 0 {
					bit++
				}
				i := base + bit
				if i < n {
					score := 1 - CosineF32(query, vecs[i*dim:(i+1)*dim])
					top = insertHybridTopK(top, k, HybridResult{ID: ids[i], Score: score})
				}
				word &= word - 1
			}
		}
	}
	out := make([]uint32, len(top))
	for i, r := range top {
		out[i] = r.ID
	}
	return out
}

func ivfRecallAtK(got []HybridResult, truth []uint32) float64 {
	if len(truth) == 0 {
		return 1.0
	}
	hits := 0
	for _, g := range got {
		for _, t := range truth {
			if g.ID == t {
				hits++
				break
			}
		}
	}
	return float64(hits) / float64(len(truth))
}

func TestIVFHybridRecallAndSelectivities(t *testing.T) {
	const (
		dim        = 384
		nClusters  = 256
		k          = 10
		oversample = 32
	)
	n := *ivfVecsFlag
	if testing.Short() && n > 4096 {
		n = 4096
	}
	nlist := 256
	if n < nlist*4 {
		nlist = max(16, n/16)
	}
	ids, vecs, queries := makeClusteredUnitVecs(n, dim, nlist, 0.05, 0x51a7c3)
	buildStart := time.Now()
	idx, err := BuildIVFHybrid(ids, vecs, dim, IVFHybridConfig{
		NList: nlist,
		Iters: 6,
		Seed:  0x1f71e5,
	})
	if err != nil {
		t.Fatalf("BuildIVFHybrid: %v", err)
	}
	buildDur := time.Since(buildStart)

	rawBytes := float64(n * dim * 4)
	stage1Bytes := float64(idx.Stage1Bytes())
	persistedBytes := float64(idx.PersistedBytes())
	t.Logf("IVH1 %dx%d nlist=%d build=%v stage1=%.2f MiB (%.2fx smaller) persisted=%.2f MiB (%.2fx smaller) total=%.2f MiB (%.2fx smaller)",
		n, dim, idx.NList(), buildDur,
		stage1Bytes/(1024*1024), rawBytes/stage1Bytes,
		persistedBytes/(1024*1024), rawBytes/persistedBytes,
		float64(idx.TotalBytes())/(1024*1024), rawBytes/float64(idx.TotalBytes()))

	selectivities := []struct {
		name       string
		pct        float64
		wantDirect bool
	}{
		{"100%", 100, false},
		{"10%", 10, false},
		{"1%", 1, false},
		{"0.1%", 0.1, true},
	}
	nprobes := []int{8, 16, 32}
	numQ := len(queries) / dim
	if testing.Short() && numQ > 8 {
		numQ = 8
	}

	var sc IVFHybridScratch
	dst := make([]HybridResult, 0, k)

	for _, sel := range selectivities {
		var filter []uint64
		if sel.pct < 100 {
			filter = makeSelectivityFilter(n, sel.pct, 0x9e3779+uint64(sel.pct*1000))
		}
		truths := make([][]uint32, numQ)
		var bfElapsed time.Duration
		for q := range numQ {
			qv := queries[q*dim : (q+1)*dim]
			t0 := time.Now()
			truths[q] = exactBruteForceTopK(qv, ids, vecs, dim, k, filter)
			bfElapsed += time.Since(t0)
		}
		bfUs := float64(bfElapsed.Microseconds()) / float64(numQ)
		t.Logf("sel=%s brute_force=%.1f us/q", sel.name, bfUs)

		for _, np := range nprobes {
			if np > idx.NList() {
				continue
			}
			// Warmup one query so scratch buffers are sized.
			if _, _, err := idx.SearchInto(queries[:dim], IVFHybridSearchParams{K: k, NProbe: np, Oversample: oversample}, filter, vecs, dst, &sc); err != nil {
				t.Fatalf("warmup: %v", err)
			}
			var sumRecall float64
			var elapsed time.Duration
			for q := range numQ {
				qv := queries[q*dim : (q+1)*dim]
				t0 := time.Now()
				got, usedDirect, err := idx.SearchInto(qv, IVFHybridSearchParams{
					K:          k,
					NProbe:     np,
					Oversample: oversample,
				}, filter, vecs, dst, &sc)
				elapsed += time.Since(t0)
				if err != nil {
					t.Fatalf("SearchInto(sel=%s nprobe=%d q=%d): %v", sel.name, np, q, err)
				}
				if filter != nil && usedDirect != sel.wantDirect {
					t.Fatalf("sel=%s nprobe=%d usedDirect=%v, want %v", sel.name, np, usedDirect, sel.wantDirect)
				}
				sumRecall += ivfRecallAtK(got, truths[q])
			}
			avgRecall := sumRecall / float64(numQ)
			usPerQ := float64(elapsed.Microseconds()) / float64(numQ)
			qps := 1e6 / usPerQ
			t.Logf("  sel=%-4s nprobe=%2d Recall@10=%.4f lat=%.1f us/q qps=%.0f speedup=%.1fx direct=%v",
				sel.name, np, avgRecall, usPerQ, qps, bfUs/usPerQ, sel.wantDirect)
			if sel.wantDirect && avgRecall != 1.0 {
				t.Fatalf("direct fallback sel=%s expected Recall@10=1.0000, got %.4f", sel.name, avgRecall)
			}
		}
	}
}

func TestIVFHybridZeroAllocsWarm(t *testing.T) {
	const (
		n          = 4096
		dim        = 384
		k          = 10
		nprobe     = 16
		oversample = 32
	)
	ids, vecs, queries := makeClusteredUnitVecs(n, dim, 64, 0.05, 0xabcdef)
	idx, err := BuildIVFHybrid(ids, vecs, dim, IVFHybridConfig{NList: 64, Iters: 4, Seed: 77})
	if err != nil {
		t.Fatalf("BuildIVFHybrid: %v", err)
	}
	var sc IVFHybridScratch
	dst := make([]HybridResult, 0, k)
	qv := queries[:dim]

	// Unfiltered IVF path.
	params := IVFHybridSearchParams{K: k, NProbe: nprobe, Oversample: oversample}
	if _, _, err := idx.SearchInto(qv, params, nil, vecs, dst, &sc); err != nil {
		t.Fatalf("warmup nil filter: %v", err)
	}
	allocs := testing.AllocsPerRun(50, func() {
		out, _, err := idx.SearchInto(qv, params, nil, vecs, dst, &sc)
		if err != nil || len(out) != k {
			t.Fatalf("unexpected err=%v len=%d", err, len(out))
		}
	})
	if allocs != 0 {
		t.Fatalf("unfiltered SearchInto allocs/run = %.2f, want 0", allocs)
	}

	// Medium-selectivity IVF filtered path (10%).
	filter10 := makeSelectivityFilter(n, 10, 0x111)
	allocs = testing.AllocsPerRun(50, func() {
		out, direct, err := idx.SearchInto(qv, params, filter10, vecs, dst, &sc)
		if err != nil || direct || len(out) == 0 {
			t.Fatalf("unexpected err=%v direct=%v len=%d", err, direct, len(out))
		}
	})
	if allocs != 0 {
		t.Fatalf("10%% filtered SearchInto allocs/run = %.2f, want 0", allocs)
	}

	// Ultra-selective direct-scan fallback path (0.3%).
	filterLow := makeSelectivityFilter(n, 0.3, 0x222)
	allocs = testing.AllocsPerRun(50, func() {
		out, direct, err := idx.SearchInto(qv, params, filterLow, vecs, dst, &sc)
		if err != nil || !direct || len(out) == 0 {
			t.Fatalf("unexpected err=%v direct=%v len=%d", err, direct, len(out))
		}
	})
	if allocs != 0 {
		t.Fatalf("direct-scan fallback SearchInto allocs/run = %.2f, want 0", allocs)
	}
}

func resignIVHCRC(buf []byte) []byte {
	out := make([]byte, len(buf))
	copy(out, buf)
	off := len(out) - ivhTrailerLen
	crc := crc32.Checksum(out[:off], ivhCRCTable)
	binary.LittleEndian.PutUint32(out[off:], crc)
	return out
}

func TestIVFHybridCodecRoundTripAndFailClosed(t *testing.T) {
	const (
		n   = 256
		dim = 384
	)
	ids, vecs, queries := makeClusteredUnitVecs(n, dim, 16, 0.05, 0x4242)
	idx, err := BuildIVFHybrid(ids, vecs, dim, IVFHybridConfig{NList: 16, Iters: 4, Seed: 123})
	if err != nil {
		t.Fatalf("BuildIVFHybrid: %v", err)
	}
	raw, err := idx.MarshalInto(nil)
	if err != nil {
		t.Fatalf("MarshalInto: %v", err)
	}
	reopened, err := OpenIVFHybrid(raw)
	if err != nil {
		t.Fatalf("OpenIVFHybrid: %v", err)
	}
	var sc1, sc2 IVFHybridScratch
	params := IVFHybridSearchParams{K: 10, NProbe: 4, Oversample: 16}
	got1, _, err := idx.SearchInto(queries[:dim], params, nil, vecs, nil, &sc1)
	if err != nil {
		t.Fatalf("orig SearchInto: %v", err)
	}
	got2, _, err := reopened.SearchInto(queries[:dim], params, nil, vecs, nil, &sc2)
	if err != nil {
		t.Fatalf("reopened SearchInto: %v", err)
	}
	if len(got1) != len(got2) {
		t.Fatalf("result len mismatch: %d vs %d", len(got1), len(got2))
	}
	for i := range got1 {
		if got1[i] != got2[i] {
			t.Fatalf("result[%d] mismatch: %+v vs %+v", i, got1[i], got2[i])
		}
	}

	meanResNormStart := ivhHeaderLen + 16*dim*4
	offsetsStart := meanResNormStart + 16*4
	origIdxStart := offsetsStart + (16+1)*4 + n*4

	cases := []struct {
		name string
		mut  func([]byte) []byte
	}{
		{"truncated", func(b []byte) []byte { return b[:len(b)-1] }},
		{"bad_magic", func(b []byte) []byte { c := append([]byte(nil), b...); c[0] = 'X'; return c }},
		{"bad_version", func(b []byte) []byte { c := append([]byte(nil), b...); c[4] = 9; return c }},
		{"bad_crc", func(b []byte) []byte { c := append([]byte(nil), b...); c[len(c)-1] ^= 0xff; return c }},
		{"trailing_byte", func(b []byte) []byte { return append(append([]byte(nil), b...), 0) }},
		{"reserved_nonzero", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			c[5] = 1
			return resignIVHCRC(c)
		}},
		{"zero_seed_valid_crc", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			binary.LittleEndian.PutUint64(c[24:32], 0)
			return resignIVHCRC(c)
		}},
		{"bad_ratio_valid_crc", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			binary.LittleEndian.PutUint64(c[32:40], math.Float64bits(1.5))
			return resignIVHCRC(c)
		}},
		{"nan_centroid_valid_crc", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			binary.LittleEndian.PutUint32(c[ivhHeaderLen:ivhHeaderLen+4], math.Float32bits(float32(math.NaN())))
			return resignIVHCRC(c)
		}},
		{"negative_resnorm_valid_crc", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			binary.LittleEndian.PutUint32(c[meanResNormStart:meanResNormStart+4], math.Float32bits(-0.5))
			return resignIVHCRC(c)
		}},
		{"non_monotonic_offsets_valid_crc", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			binary.LittleEndian.PutUint32(c[offsetsStart+4:offsetsStart+8], 5)
			binary.LittleEndian.PutUint32(c[offsetsStart+8:offsetsStart+12], 4)
			return resignIVHCRC(c)
		}},
		{"duplicate_orig_idx_valid_crc", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			first := binary.LittleEndian.Uint32(c[origIdxStart : origIdxStart+4])
			binary.LittleEndian.PutUint32(c[origIdxStart+4:origIdxStart+8], first)
			return resignIVHCRC(c)
		}},
		{"oob_orig_idx_valid_crc", func(b []byte) []byte {
			c := append([]byte(nil), b...)
			binary.LittleEndian.PutUint32(c[origIdxStart:origIdxStart+4], uint32(n))
			return resignIVHCRC(c)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := OpenIVFHybrid(tc.mut(raw)); !errors.Is(err, ErrCorruptIVFHybrid) {
				t.Fatalf("%s: got err=%v, want ErrCorruptIVFHybrid", tc.name, err)
			}
		})
	}
}

func BenchmarkIVFHybrid(b *testing.B) {
	const (
		dim        = 384
		k          = 10
		oversample = 32
	)
	n := *ivfVecsFlag
	nlist := 256
	if n < nlist*4 {
		nlist = max(16, n/16)
	}
	ids, vecs, queries := makeClusteredUnitVecs(n, dim, nlist, 0.05, 0x51a7c3)
	idx, err := BuildIVFHybrid(ids, vecs, dim, IVFHybridConfig{NList: nlist, Iters: 6, Seed: 0x1f71e5})
	if err != nil {
		b.Fatalf("BuildIVFHybrid: %v", err)
	}
	numQ := len(queries) / dim
	cases := []struct {
		name   string
		pct    float64
		nprobe int
	}{
		{"sel100_np8", 100, 8},
		{"sel100_np16", 100, 16},
		{"sel100_np32", 100, 32},
		{"sel10_np16", 10, 16},
		{"sel1_np16", 1, 16},
		{"sel0.1_direct", 0.1, 16},
	}
	for _, tc := range cases {
		var filter []uint64
		if tc.pct < 100 {
			filter = makeSelectivityFilter(n, tc.pct, 0x9e3779+uint64(tc.pct*1000))
		}
		b.Run(tc.name, func(b *testing.B) {
			var sc IVFHybridScratch
			dst := make([]HybridResult, 0, k)
			params := IVFHybridSearchParams{K: k, NProbe: tc.nprobe, Oversample: oversample}
			if _, _, err := idx.SearchInto(queries[:dim], params, filter, vecs, dst, &sc); err != nil {
				b.Fatalf("warmup: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				q := (i % numQ) * dim
				if _, _, err := idx.SearchInto(queries[q:q+dim], params, filter, vecs, dst, &sc); err != nil {
					b.Fatalf("SearchInto: %v", err)
				}
			}
			ns := float64(b.Elapsed().Nanoseconds()) / float64(b.N)
			b.ReportMetric(1e9/ns, "qps/core")
		})
	}
}
