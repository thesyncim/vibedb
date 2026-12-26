package lexstats

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/corpus/delta"
)

func BenchmarkReconcileWithDelta(b *testing.B) {
	dir := b.TempDir()
	deltaPath := filepath.Join(dir, "d1.vdelta")

	const nBase = 256
	terms := make([]BaseTermStats, nBase)
	for i := range nBase {
		terms[i] = BaseTermStats{
			TermID: uint32(i),
			Term:   fmt.Sprintf("term_%04d", i),
			DF:     uint64(1 + (i % 50)),
		}
	}
	docLens := make([]uint32, 1000)
	for i := range docLens {
		docLens[i] = 25
	}
	base := BaseCorpusStats{
		BaseGen:     7,
		DocCount:    1000,
		TotalDocLen: 25000,
		Terms:       terms,
		DocLens:     docLens,
	}

	db, err := delta.NewBuilder(7, 1, delta.BuilderConfig{MinOrdinal: 1000})
	if err != nil {
		b.Fatal(err)
	}
	for i := range 32 {
		term := fmt.Sprintf("term_%04d", i)
		_ = db.RecordShadowedTermDF(term, 1)
	}
	for i := range 32 {
		_ = db.ShadowBaseOrdinal(uint32(i))
		_ = db.AddDoc(delta.DeltaDocInput{
			ExternalID: uint64(5000 + i),
			TokenCount: 30,
			Terms: []delta.TermFreq{
				{Term: fmt.Sprintf("term_%04d", i), TF: 2},
				{Term: fmt.Sprintf("fresh_%04d", i), TF: 3},
			},
		})
	}
	if _, err := db.WriteFile(deltaPath); err != nil {
		b.Fatal(err)
	}
	stack, err := delta.OpenStack([]string{deltaPath})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = stack.Close() })

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := Reconcile(base, stack); err != nil {
			b.Fatal(err)
		}
	}
}
