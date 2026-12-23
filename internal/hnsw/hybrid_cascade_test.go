package hnsw

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"math/rand"
	"testing"
	"time"
)

func genClusteredUnitVectors(seed int64, count, dim, clusters int) ([]uint32, []float32, [][]float32) {
	rng := rand.New(rand.NewSource(seed))
	centers := make([]float32, clusters*dim)
	for c := range clusters {
		normalize(centers[c*dim:(c+1)*dim], rng, 1.0)
	}
	ids := make([]uint32, count)
	vecs := make([]float32, count*dim)
	for i := range count {
		ids[i] = uint32(i + 1)
		c := centers[(i%clusters)*dim : (i%clusters+1)*dim]
		v := vecs[i*dim : (i+1)*dim]
		var sumSq float64
		for d := range dim {
			// Realistic clustered embeddings: sigma = 0.025 yields ||noise|| ~ 0.69.
			x := c[d] + float32(rng.NormFloat64()*0.025)
			v[d] = x
			sumSq += float64(x) * float64(x)
		}
		inv := float32(1.0 / math.Sqrt(sumSq))
		for d := range dim {
			v[d] *= inv
		}
	}
	queries := make([][]float32, 32)
	for q := range queries {
		qv := make([]float32, dim)
		c := centers[(q%clusters)*dim : (q%clusters+1)*dim]
		var sumSq float64
		for d := range dim {
			x := c[d] + float32(rng.NormFloat64()*0.02)
			qv[d] = x
			sumSq += float64(x) * float64(x)
		}
		inv := float32(1.0 / math.Sqrt(sumSq))
		for d := range dim {
			qv[d] *= inv
		}
		queries[q] = qv
	}
	return ids, vecs, queries
}

func normalize(v []float32, rng *rand.Rand, scale float64) {
	var sumSq float64
	for i := range v {
		x := rng.NormFloat64() * scale
		v[i] = float32(x)
		sumSq += x * x
	}
	inv := float32(1.0 / math.Sqrt(sumSq))
	for i := range v {
		v[i] *= inv
	}
}

func exactTopKCosine(ids []uint32, vecs []float32, dim int, query []float32, k int, filter []uint64) []uint32 {
	top := make([]HybridResult, 0, k)
	count := len(ids)
	for i := range count {
		if filter != nil && (filter[i>>6]&(uint64(1)<<uint(i&63))) == 0 {
			continue
		}
		v := vecs[i*dim : (i+1)*dim]
		var dot float32
		for d := range dim {
			dot += query[d] * v[d]
		}
		top = insertHybridTopK(top, k, HybridResult{ID: ids[i], Score: dot})
	}
	out := make([]uint32, len(top))
	for i, r := range top {
		out[i] = r.ID
	}
	return out
}

func buildFilterMask(count int, pctTenths int, seed int64) []uint64 {
	// pctTenths: 1000=100%, 100=10%, 10=1%, 1=0.1%.
	words := make([]uint64, (count+63)/64)
	if pctTenths >= 1000 {
		for w := range words {
			words[w] = ^uint64(0)
		}
		return words
	}
	rng := rand.New(rand.NewSource(seed))
	for i := range count {
		if rng.Intn(1000) < pctTenths {
			words[i>>6] |= uint64(1) << uint(i&63)
		}
	}
	return words
}

func TestHybridCascadeRecallAndSelectivities65k(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 65k x 768 recall matrix in -short")
	}
	const (
		count      = 65536
		dim        = 768
		k          = 10
		oversample = 128
	)
	ids, vecs, queries := genClusteredUnitVectors(20261223, count, dim, 64)
	hc, err := BuildHybridCascade(ids, vecs, dim)
	if err != nil {
		t.Fatal(err)
	}
	f32Bytes := float64(count * dim * 4)
	t.Logf("HVQ1 65536x768: stage1=%.1fx smaller (%.2f MiB), total=%.2fx smaller (%.2f MiB vs %.2f MiB float32)",
		f32Bytes/float64(hc.Stage1Bytes()), float64(hc.Stage1Bytes())/(1<<20),
		f32Bytes/float64(hc.TotalBytes()), float64(hc.TotalBytes())/(1<<20), f32Bytes/(1<<20))

	var sc HybridSearchScratch
	dst := make([]HybridResult, 0, k)
	for _, sel := range []struct {
		name      string
		pctTenths int
		minRecall float64
	}{
		{"100%", 1000, 0.99},
		{"10%", 100, 0.99},
		{"1%", 10, 0.99},
		{"0.1%", 1, 0.99},
	} {
		var filter []uint64
		if sel.pctTenths < 1000 {
			filter = buildFilterMask(count, sel.pctTenths, int64(sel.pctTenths)+7)
		}
		var hits4, hitsExact, total int
		var dur4, durExact time.Duration
		for _, q := range queries[:16] {
			want := exactTopKCosine(ids, vecs, dim, q, k, filter)
			t0 := time.Now()
			dst, err = hc.SearchInto(q, k, oversample, filter, dst, &sc)
			dur4 += time.Since(t0)
			if err != nil {
				t.Fatal(err)
			}
			wantSet := make(map[uint32]struct{}, len(want))
			for _, id := range want {
				wantSet[id] = struct{}{}
			}
			for _, r := range dst {
				if _, ok := wantSet[r.ID]; ok {
					hits4++
				}
			}
			t1 := time.Now()
			dst, err = hc.SearchExactRerankInto(q, k, oversample, filter, vecs, dst, &sc)
			durExact += time.Since(t1)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range dst {
				if _, ok := wantSet[r.ID]; ok {
					hitsExact++
				}
			}
			total += len(want)
		}
		dt4 := dur4 / 16
		dtExact := durExact / 16
		rec4 := float64(hits4) / float64(total)
		recExact := float64(hitsExact) / float64(total)
		mv4 := (float64(count) * float64(sel.pctTenths) / 1000.0) / dt4.Seconds() / 1e6
		mvExact := (float64(count) * float64(sel.pctTenths) / 1000.0) / dtExact.Seconds() / 1e6
		t.Logf("sel=%s 4bit: Recall@10=%.4f lat=%v (%.1f M/s) | exact_rerank: Recall@10=%.4f lat=%v (%.1f M/s)",
			sel.name, rec4, dt4, mv4, recExact, dtExact, mvExact)
		if recExact < sel.minRecall {
			t.Fatalf("sel=%s exact_rerank Recall@10=%.4f < %.2f", sel.name, recExact, sel.minRecall)
		}
	}
}

func TestHybridCascadeCodecAndFailClosed(t *testing.T) {
	ids, vecs, queries := genClusteredUnitVectors(7, 256, 128, 8)
	hc, err := BuildHybridCascade(ids, vecs, 128)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := hc.MarshalInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := OpenHybridCascade(raw)
	if err != nil {
		t.Fatalf("OpenHybridCascade: %v", err)
	}
	var sc HybridSearchScratch
	r1, err := hc.SearchInto(queries[0], 10, 16, nil, nil, &sc)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := decoded.SearchInto(queries[0], 10, 16, nil, nil, &sc)
	if err != nil {
		t.Fatal(err)
	}
	for i := range r1 {
		if r1[i] != r2[i] {
			t.Fatalf("round-trip result[%d] = %+v, want %+v", i, r2[i], r1[i])
		}
	}

	for _, tc := range []struct {
		name string
		edit func([]byte) []byte
	}{
		{"truncated", func(b []byte) []byte { return b[:len(b)-1] }},
		{"bad_magic", func(b []byte) []byte { b[0] = 'X'; return b }},
		{"bad_version", func(b []byte) []byte { b[4] = 99; return b }},
		{"bad_crc", func(b []byte) []byte { b[len(b)-1] ^= 0xff; return b }},
		{"trailing_byte", func(b []byte) []byte { return append(b, 0) }},
		{"nan_centroid_valid_crc", func(b []byte) []byte {
			binary.LittleEndian.PutUint32(b[hvqHeaderLen:hvqHeaderLen+4], math.Float32bits(float32(math.NaN())))
			crcOff := len(b) - hvqTrailerLen
			binary.LittleEndian.PutUint32(b[crcOff:], crc32.Checksum(b[:crcOff], hvqCRCTable))
			return b
		}},
		{"negative_scale_valid_crc", func(b []byte) []byte {
			off := len(b) - hvqTrailerLen - hvqScaleBytes + 4
			binary.LittleEndian.PutUint32(b[off:off+4], math.Float32bits(-1.0))
			crcOff := len(b) - hvqTrailerLen
			binary.LittleEndian.PutUint32(b[crcOff:], crc32.Checksum(b[:crcOff], hvqCRCTable))
			return b
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			buf := append([]byte(nil), raw...)
			buf = tc.edit(buf)
			if _, err := OpenHybridCascade(buf); !errors.Is(err, ErrCorruptHybridCascade) {
				t.Fatalf("case %s: err = %v, want ErrCorruptHybridCascade", tc.name, err)
			}
		})
	}
}

func TestHybridCascadeZeroAllocsWarm(t *testing.T) {
	ids, vecs, queries := genClusteredUnitVectors(19, 1024, 768, 16)
	hc, err := BuildHybridCascade(ids, vecs, 768)
	if err != nil {
		t.Fatal(err)
	}
	filter := buildFilterMask(1024, 100, 3)
	var sc HybridSearchScratch
	dst := make([]HybridResult, 0, 10)
	dst, err = hc.SearchInto(queries[0], 10, 32, filter, dst, &sc)
	if err != nil {
		t.Fatal(err)
	}

	if a := testing.AllocsPerRun(200, func() {
		var sErr error
		dst, sErr = hc.SearchInto(queries[0], 10, 32, filter, dst, &sc)
		if sErr != nil {
			t.Fatal(sErr)
		}
	}); a != 0 {
		t.Fatalf("SearchInto allocs = %.2f, want 0", a)
	}
	if a := testing.AllocsPerRun(200, func() {
		var sErr error
		dst, sErr = hc.SearchExactRerankInto(queries[0], 10, 32, filter, vecs, dst, &sc)
		if sErr != nil {
			t.Fatal(sErr)
		}
	}); a != 0 {
		t.Fatalf("SearchExactRerankInto allocs = %.2f, want 0", a)
	}
}

func BenchmarkHybridCascade65k(b *testing.B) {
	const (
		count      = 65536
		dim        = 768
		k          = 10
		oversample = 128
	)
	ids, vecs, queries := genClusteredUnitVectors(20261223, count, dim, 64)
	hc, err := BuildHybridCascade(ids, vecs, dim)
	if err != nil {
		b.Fatal(err)
	}
	for _, sel := range []struct {
		name      string
		pctTenths int
	}{
		{"sel_100pct", 1000},
		{"sel_10pct", 100},
		{"sel_1pct", 10},
		{"sel_0.1pct", 1},
	} {
		var filter []uint64
		if sel.pctTenths < 1000 {
			filter = buildFilterMask(count, sel.pctTenths, int64(sel.pctTenths)+7)
		}
		b.Run(sel.name, func(b *testing.B) {
			var sc HybridSearchScratch
			dst := make([]HybridResult, 0, k)
			dst, _ = hc.SearchInto(queries[0], k, oversample, filter, dst, &sc)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				dst, err = hc.SearchInto(queries[i&31], k, oversample, filter, dst, &sc)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
