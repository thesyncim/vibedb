package deltavec

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/corpus/delta"
)

func BenchmarkSearch50kSQ8Dim1024(b *testing.B) {
	const (
		numVecs = DefaultMaxLiveVectors // 50,000 live vectors
		dim     = 1024
	)
	rng := rand.New(rand.NewPCG(4242, 1024))
	builder, err := delta.NewBuilder(1, 1, delta.BuilderConfig{
		SourceTag:  "bench-50k",
		MinOrdinal: 100_000,
		VectorDim:  dim,
		QuantKind:  delta.QuantSQ8,
	})
	if err != nil {
		b.Fatal(err)
	}
	vec := make([]float32, dim)
	for i := 0; i < numVecs; i++ {
		for j := range vec {
			vec[j] = float32(rng.NormFloat64())
		}
		if err := builder.AddDoc(delta.DeltaDocInput{
			ExternalID: uint64(i + 1),
			Vector:     vec,
		}); err != nil {
			b.Fatal(err)
		}
	}
	raw, _, err := builder.BuildBytes()
	if err != nil {
		b.Fatal(err)
	}
	stack, err := delta.OpenStackBytes([][]byte{raw})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = stack.Close() }()

	qVec := makeRandVec(rng, dim)
	for _, metric := range []Metric{MetricCosine, MetricDot, MetricL2} {
		b.Run(metric.String(), func(b *testing.B) {
			sc := NewSearchScratch(dim, 10)
			q := &Query{
				Vector: qVec,
				TopK:   10,
				Metric: metric,
			}
			// Warmup.
			hits, err := SearchInto(stack, q, sc)
			if err != nil || len(hits) != 10 {
				b.Fatalf("warmup failed: len=%d err=%v", len(hits), err)
			}

			samples := make([]time.Duration, 0, b.N)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				t0 := time.Now()
				out, err := SearchInto(stack, q, sc)
				if err != nil || len(out) != 10 {
					b.Fatalf("SearchInto failed: len=%d err=%v", len(out), err)
				}
				samples = append(samples, time.Since(t0))
			}
			b.StopTimer()
			if len(samples) > 0 {
				slices.Sort(samples)
				p50 := samples[len(samples)/2]
				p99 := samples[(len(samples)*99)/100]
				b.ReportMetric(float64(p50.Nanoseconds())/1e6, "p50_ms")
				b.ReportMetric(float64(p99.Nanoseconds())/1e6, "p99_ms")
				b.Logf("%s 50k x 1024d SQ8: n=%d p50=%v p99=%v", metric, len(samples), p50, p99)
			}
		})
	}
}

func BenchmarkMergeBaseAndDeltaTopK(b *testing.B) {
	raw := buildDeltaBytes(&testing.T{}, 1, 1, delta.BuilderConfig{MinOrdinal: 1000}, func(bld *delta.Builder) {
		for i := uint32(0); i < 32; i++ {
			_ = bld.ShadowBaseOrdinal(i * 3)
		}
		for i := uint64(0); i < 64; i++ {
			_ = bld.AddDoc(delta.DeltaDocInput{ExternalID: 10_000 + i})
		}
	})
	stack, err := delta.OpenStackBytes([][]byte{raw})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = stack.Close() }()

	baseHits := make([]BaseHit, 64)
	for i := range baseHits {
		baseHits[i] = BaseHit{BaseOrdinal: uint32(i), ExternalID: uint64(1 + i), Score: float32(i) * 0.01}
	}
	deltaHits := make([]DeltaHit, 64)
	for i := range deltaHits {
		deltaHits[i] = DeltaHit{
			GlobalOrdinal: uint32(1000 + i),
			ExternalID:    uint64(10_000 + i),
			Score:         float32(i)*0.01 + 0.005,
			DeltaIndex:    0,
			LocalOrdinal:  uint32(i),
			DeltaSeq:      1,
			HasLocation:   true,
		}
	}
	sc := NewSearchScratch(0, 20)
	if _, err := MergeBaseAndDeltaTopKInto(stack, baseHits, deltaHits, MetricCosine, 20, sc); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := MergeBaseAndDeltaTopKInto(stack, baseHits, deltaHits, MetricCosine, 20, sc)
		if err != nil || len(out) != 20 {
			b.Fatalf("merge failed: %d %v", len(out), err)
		}
	}
}
