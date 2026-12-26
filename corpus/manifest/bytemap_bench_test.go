package manifest

import (
	"fmt"
	"strings"
	"testing"
)

func buildBenchManifest() (*GenerationManifest, []byte) {
	digest := strings.Repeat("a", 64)
	deltas := make([]DeltaRef, 16)
	for i := range deltas {
		deltas[i] = DeltaRef{
			ID:        fmt.Sprintf("delta-%03d", i),
			Path:      fmt.Sprintf("deltas/d-%03d.vdelta", i),
			SHA256:    digest,
			SizeBytes: 1024 + int64(i),
			SourceTag: fmt.Sprintf("src-%d", i%4),
			SeqFrom:   uint64(i * 10),
			SeqTo:     uint64(i*10 + 9),
		}
	}
	sidecars := make([]SidecarRef, 4)
	for i := range sidecars {
		sidecars[i] = SidecarRef{
			Name:      fmt.Sprintf("sidecar-%d", i),
			Path:      fmt.Sprintf("sidecars/s-%d.vlxs", i),
			SHA256:    digest,
			SizeBytes: 2048 + int64(i),
			SchemaTag: "v1",
		}
	}
	m := &GenerationManifest{
		SchemaVersion:   SchemaVersion,
		Gen:             12,
		PublishedAtUnix: 1_700_000_000,
		Base: ArtifactRef{
			ID:        "base-1",
			Path:      "base/corpus.bin",
			SHA256:    digest,
			SizeBytes: 65536,
		},
		Deltas:   deltas,
		Sidecars: sidecars,
		LexStats: LexStats{
			DocCount:    10000,
			TotalTokens: 250000,
			AvgDocLen:   25.0,
			VocabSize:   5000,
		},
		Freshness: map[string]int64{
			"src-0": 1_700_000_001,
			"src-1": 1_700_000_002,
			"src-2": 1_700_000_003,
			"src-3": 1_700_000_004,
		},
	}
	sha, err := m.ComputeManifestSHA256()
	if err != nil {
		panic(err)
	}
	m.ManifestSHA256 = sha
	raw, err := m.MarshalCanonical()
	if err != nil {
		panic(err)
	}
	return m, raw
}

func BenchmarkManifestValidate(b *testing.B) {
	m, _ := buildBenchManifest()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := m.Validate(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParseManifestJSON(b *testing.B) {
	_, raw := buildBenchManifest()
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := ParseManifestJSON(raw); err != nil {
			b.Fatal(err)
		}
	}
}
