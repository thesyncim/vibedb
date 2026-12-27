package hnsw

import (
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/idxutil"
)

func makeClusteredTestDataset(n, dim, clusters int, seed int64) (vecs []float32, docIDs []uint64, queries [][]float32) {
	rng := rand.New(rand.NewSource(seed))
	centers := make([]float32, clusters*dim)
	for c := range clusters {
		var normSq float64
		for d := range dim {
			x := float32(rng.NormFloat64())
			centers[c*dim+d] = x
			normSq += float64(x) * float64(x)
		}
		inv := float32(1.0 / math.Sqrt(normSq))
		for d := range dim {
			centers[c*dim+d] *= inv
		}
	}
	vecs = make([]float32, n*dim)
	docIDs = make([]uint64, n)
	for i := range n {
		c := i % clusters
		var normSq float64
		for d := range dim {
			x := centers[c*dim+d] + float32(0.18*rng.NormFloat64())
			vecs[i*dim+d] = x
			normSq += float64(x) * float64(x)
		}
		inv := float32(1.0 / math.Sqrt(normSq))
		for d := range dim {
			vecs[i*dim+d] *= inv
		}
		docIDs[i] = uint64(i + 1001)
	}
	queries = make([][]float32, 50)
	for qi := range queries {
		c := qi % clusters
		q := make([]float32, dim)
		var normSq float64
		for d := range dim {
			x := centers[c*dim+d] + float32(0.18*rng.NormFloat64())
			q[d] = x
			normSq += float64(x) * float64(x)
		}
		inv := float32(1.0 / math.Sqrt(normSq))
		for d := range dim {
			q[d] *= inv
		}
		queries[qi] = q
	}
	return vecs, docIDs, queries
}

func bruteForceDocIDs(vecs []float32, docIDs []uint64, dim int, q []float32, metric Metric, k int) []uint64 {
	type hit struct {
		id   uint64
		dist float64
	}
	hits := make([]hit, len(docIDs))
	for i, id := range docIDs {
		v := vecs[i*dim : (i+1)*dim]
		var d float64
		switch metric {
		case MetricL2:
			for j := range dim {
				diff := float64(v[j]) - float64(q[j])
				d += diff * diff
			}
		case MetricCosine:
			var dot, vn, qn float64
			for j := range dim {
				dot += float64(v[j]) * float64(q[j])
				vn += float64(v[j]) * float64(v[j])
				qn += float64(q[j]) * float64(q[j])
			}
			d = 1.0 - dot/math.Sqrt(vn*qn)
		default:
			var dot float64
			for j := range dim {
				dot += float64(v[j]) * float64(q[j])
			}
			d = -dot
		}
		hits[i] = hit{id: id, dist: d}
	}
	// Partial selection sort for top-k
	for i := range k {
		best := i
		for j := i + 1; j < len(hits); j++ {
			if hits[j].dist < hits[best].dist {
				best = j
			}
		}
		hits[i], hits[best] = hits[best], hits[i]
	}
	out := make([]uint64, k)
	for i := range k {
		out[i] = hits[i].id
	}
	return out
}

func ivfRaBitQExRecallAtK(got []SearchResult, truth []uint64) float64 {
	set := make(map[uint64]struct{}, len(truth))
	for _, id := range truth {
		set[id] = struct{}{}
	}
	hits := 0
	for _, g := range got {
		if _, ok := set[g.ID]; ok {
			hits++
		}
	}
	return float64(hits) / float64(len(truth))
}

func TestIVFRaBitQExRecallAndMetrics(t *testing.T) {
	const (
		n        = 2048
		dim      = 128
		clusters = 32
		kLists   = 32
		nprobe   = 16
		k        = 10
	)
	vecs, docIDs, queries := makeClusteredTestDataset(n, dim, clusters, 77)
	for _, tc := range []struct {
		name      string
		metric    Metric
		bits      int
		minRecall float64
	}{
		{"L2_4bit", MetricL2, 4, 0.88},
		{"L2_2bit", MetricL2, 2, 0.70},
		{"Cosine_4bit", MetricCosine, 4, 0.88},
		{"Cosine_2bit", MetricCosine, 2, 0.70},
		{"IP_4bit", MetricInnerProduct, 4, 0.88},
		{"IP_2bit", MetricInnerProduct, 2, 0.70},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idx, err := BuildIVFRaBitQEx(vecs, docIDs, dim, tc.bits, kLists, 8, tc.metric, DefaultSeed)
			if err != nil {
				t.Fatalf("BuildIVFRaBitQEx: %v", err)
			}
			var scratch IVFRaBitQExScratch
			var dst []SearchResult
			var rawSum, rrSum, fullRRSum float64
			for _, q := range queries {
				truth := bruteForceDocIDs(vecs, docIDs, dim, q, tc.metric, k)
				tSet := make(map[uint64]struct{}, k)
				for _, id := range truth {
					tSet[id] = struct{}{}
				}

				dst, err = idx.SearchInto(q, nprobe, k, nil, &scratch, dst)
				if err != nil {
					t.Fatalf("SearchInto: %v", err)
				}
				rawSum += ivfRaBitQExRecallAtK(dst, truth)

				dst, err = idx.SearchInto(q, nprobe, 40, nil, &scratch, dst)
				if err != nil {
					t.Fatalf("SearchInto rerank: %v", err)
				}
				inTop40 := 0
				for _, r := range dst {
					if _, ok := tSet[r.ID]; ok {
						inTop40++
					}
				}
				rrSum += float64(inTop40) / float64(k)

				dst, err = idx.SearchInto(q, kLists, 40, nil, &scratch, dst)
				if err != nil {
					t.Fatalf("SearchInto full rerank: %v", err)
				}
				inFull := 0
				for _, r := range dst {
					if _, ok := tSet[r.ID]; ok {
						inFull++
					}
				}
				fullRRSum += float64(inFull) / float64(k)
			}
			rawRecall := rawSum / float64(len(queries))
			rrRecall := rrSum / float64(len(queries))
			fullRRRecall := fullRRSum / float64(len(queries))
			bVec := float64(idx.ApproxBytes()) / float64(n)
			t.Logf("%s: rawR@10=%.4f rr40R@10=%.4f fullRR40R@10=%.4f payload=%.1f B/vec (%.2fx vs f32)",
				tc.name, rawRecall, rrRecall, fullRRRecall, bVec, float64(dim*4)/bVec)
			if rawRecall < tc.minRecall {
				t.Fatalf("%s rawR@10=%.4f < %.2f", tc.name, rawRecall, tc.minRecall)
			}
			if rrRecall < 0.97 {
				t.Fatalf("%s rr40R@10=%.4f < 0.97", tc.name, rrRecall)
			}
			if fullRRRecall < 0.99 {
				t.Fatalf("%s fullRR40R@10=%.4f < 0.99", tc.name, fullRRRecall)
			}
		})
	}
}

func TestIVFRaBitQExPersistenceAndFailClosed(t *testing.T) {
	const (
		n      = 512
		dim    = 64
		kLists = 16
	)
	vecs, docIDs, queries := makeClusteredTestDataset(n, dim, 8, 123)
	for _, metric := range []Metric{MetricL2, MetricCosine, MetricInnerProduct} {
		idx, err := BuildIVFRaBitQEx(vecs, docIDs, dim, 4, kLists, 6, metric, DefaultSeed)
		if err != nil {
			t.Fatalf("build %v: %v", metric, err)
		}
		if !idx.MarkDeleted(docIDs[0]) {
			t.Fatalf("MarkDeleted(%d) returned false", docIDs[0])
		}
		if idx.MarkDeleted(docIDs[0]) {
			t.Fatalf("duplicate MarkDeleted(%d) returned true", docIDs[0])
		}

		path := filepath.Join(t.TempDir(), "test.rbq2")
		if err := idx.SaveToFile(path); err != nil {
			t.Fatalf("SaveToFile: %v", err)
		}
		loaded, err := LoadIVFRaBitQExFromFile(path)
		if err != nil {
			t.Fatalf("LoadIVFRaBitQExFromFile: %v", err)
		}
		var s1, s2 IVFRaBitQExScratch
		r1, err := idx.SearchInto(queries[0], 6, 10, nil, &s1, nil)
		if err != nil {
			t.Fatalf("SearchInto orig: %v", err)
		}
		r2, err := loaded.SearchInto(queries[0], 6, 10, nil, &s2, nil)
		if err != nil {
			t.Fatalf("SearchInto loaded: %v", err)
		}
		if len(r1) != len(r2) {
			t.Fatalf("len mismatch: %d vs %d", len(r1), len(r2))
		}
		for i := range r1 {
			if r1[i].ID != r2[i].ID || r1[i].Distance != r2[i].Distance {
				t.Fatalf("result[%d] mismatch: %+v vs %+v", i, r1[i], r2[i])
			}
		}

		// Verify tombstone survived round-trip.
		q0 := vecs[:dim]
		delRes, err := loaded.SearchInto(q0, kLists, 10, nil, &s2, nil)
		if err != nil {
			t.Fatalf("SearchInto deleted query: %v", err)
		}
		for _, r := range delRes {
			if r.ID == docIDs[0] {
				t.Fatalf("tombstoned docID %d still returned after reload", docIDs[0])
			}
		}

		// Fail-closed corruption checks.
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		for _, mutate := range []struct {
			name string
			fn   func([]byte) []byte
		}{
			{"bad_magic", func(b []byte) []byte { b[0] = 'X'; return b }},
			{"bad_ver", func(b []byte) []byte { b[4] = 99; return b }},
			{"bad_metric", func(b []byte) []byte { b[5] = 250; return b }},
			{"bad_bits", func(b []byte) []byte { b[6] = 3; return b }},
			{"bad_flags", func(b []byte) []byte { b[7] |= 0x80; return b }},
			{"bad_rsv", func(b []byte) []byte { b[28] = 1; return b }},
			{"crc_flip", func(b []byte) []byte { b[len(b)-1] ^= 0x01; return b }},
			{"truncated", func(b []byte) []byte { return b[:len(b)-1] }},
			{"trailing", func(b []byte) []byte { return append(b, 0) }},
		} {
			buf := append([]byte(nil), raw...)
			buf = mutate.fn(buf)
			if _, err := UnmarshalIVFRaBitQEx(buf); err == nil {
				t.Fatalf("%s: expected error on corrupt IRX1 payload", mutate.name)
			}
		}
	}
}

func TestIVFRaBitQExZeroAllocsWarm(t *testing.T) {
	const (
		n      = 1024
		dim    = 128
		kLists = 16
	)
	vecs, docIDs, queries := makeClusteredTestDataset(n, dim, 16, 404)
	for _, tc := range []struct {
		name   string
		metric Metric
		bits   int
	}{
		{"L2_4bit", MetricL2, 4},
		{"Cosine_4bit", MetricCosine, 4},
		{"IP_2bit", MetricInnerProduct, 2},
	} {
		idx, err := BuildIVFRaBitQEx(vecs, docIDs, dim, tc.bits, kLists, 6, tc.metric, DefaultSeed)
		if err != nil {
			t.Fatalf("%s build: %v", tc.name, err)
		}
		var scratch IVFRaBitQExScratch
		dst := make([]SearchResult, 0, 64)
		// Warm up.
		dst, err = idx.SearchInto(queries[0], 6, 40, nil, &scratch, dst)
		if err != nil {
			t.Fatalf("%s warm: %v", tc.name, err)
		}
		allocs := testing.AllocsPerRun(200, func() {
			var err error
			dst, err = idx.SearchInto(queries[0], 6, 40, nil, &scratch, dst)
			if err != nil {
				t.Fatalf("SearchInto: %v", err)
			}
		})
		if allocs != 0 {
			t.Fatalf("%s SearchInto allocs/run = %.2f, want 0", tc.name, allocs)
		}
	}
}

func BenchmarkIVFRaBitQEx(b *testing.B) {
	const (
		n      = 4096
		dim    = 128
		kLists = 64
		nprobe = 16
	)
	vecs, docIDs, queries := makeClusteredTestDataset(n, dim, 32, 99)
	for _, bits := range []int{4, 2} {
		name := "B4_Cosine_4096x128"
		if bits == 2 {
			name = "B2_Cosine_4096x128"
		}
		b.Run(name, func(b *testing.B) {
			idx, err := BuildIVFRaBitQEx(vecs, docIDs, dim, bits, kLists, 8, MetricCosine, DefaultSeed)
			if err != nil {
				b.Fatalf("build: %v", err)
			}
			var scratch IVFRaBitQExScratch
			dst := make([]SearchResult, 0, 64)
			dst, _ = idx.SearchInto(queries[0], nprobe, 40, nil, &scratch, dst)
			b.ReportMetric(float64(idx.ApproxBytes())/float64(n), "B/vec")
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				dst, err = idx.SearchInto(queries[i%len(queries)], nprobe, 40, nil, &scratch, dst)
				if err != nil {
					b.Fatalf("search: %v", err)
				}
			}
		})
	}
}

func BenchmarkIVFRaBitQExMarkDeleted(b *testing.B) {
	const (
		n      = 4096
		dim    = 32
		kLists = 16
	)
	vecs, docIDs, _ := makeClusteredTestDataset(n, dim, 16, 42)
	base, err := BuildIVFRaBitQEx(vecs, docIDs, dim, 4, kLists, 4, MetricCosine, DefaultSeed)
	if err != nil {
		b.Fatalf("build: %v", err)
	}
	b.Run("BuildAndFirstMark", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			clone := *base
			clone.deleted = append([]uint64(nil), base.deleted...)
			clone.slotByDoc = idxutil.IDMap{}
			clone.MarkDeleted(docIDs[i%len(docIDs)])
		}
	})
	b.Run("WarmLookup", func(b *testing.B) {
		idx := *base
		idx.deleted = append([]uint64(nil), base.deleted...)
		idx.MarkDeleted(docIDs[0])
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			idx.MarkDeleted(docIDs[i%len(docIDs)])
		}
	})
}

func TestIVFRaBitQExMarkDeletedNoscan(t *testing.T) {
	const (
		n      = 64
		dim    = 16
		kLists = 4
	)
	vecs, _, _ := makeClusteredTestDataset(n, dim, 4, 7)
	docIDs := make([]uint64, n)
	for i := range n {
		docIDs[i] = uint64(i) * 17
	}
	docIDs[n-1] = ^uint64(0)
	idx, err := BuildIVFRaBitQEx(vecs, docIDs, dim, 4, kLists, 4, MetricCosine, DefaultSeed)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if !idx.MarkDeleted(0) {
		t.Fatal("expected docID 0 to be newly marked deleted")
	}
	if idx.MarkDeleted(0) {
		t.Fatal("expected second MarkDeleted(0) to return false")
	}
	if !idx.MarkDeleted(^uint64(0)) {
		t.Fatal("expected MaxUint64 docID to be newly marked deleted")
	}
	if idx.MarkDeleted(1) {
		t.Fatal("expected missing docID 1 to return false")
	}
}
