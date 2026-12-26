package delta

import (
	"fmt"
	"testing"
)

func BenchmarkBuilderAddDocAndBuild(b *testing.B) {
	const numDocs = 200
	terms := make([]TermFreq, 8)
	for i := range terms {
		terms[i] = TermFreq{
			Term: fmt.Sprintf("term_%02d", i),
			TF:   uint32(i%5 + 1),
		}
	}
	payload := []byte("benchmark-payload-bytes-0123456789")
	docs := make([]DeltaDocInput, numDocs)
	for i := range docs {
		docTerms := make([]TermFreq, 0, len(terms)+2)
		for j := range 4 {
			idx := (i + j) % len(terms)
			docTerms = append(docTerms, TermFreq{
				Term: terms[idx].Term,
				TF:   uint32(j + 1),
			})
		}
		// Include one duplicate term per doc to exercise merge path.
		docTerms = append(docTerms, TermFreq{Term: terms[i%len(terms)].Term, TF: 2})
		docs[i] = DeltaDocInput{
			ExternalID: uint64(i + 1),
			TokenCount: 16,
			Payload:    payload,
			Terms:      docTerms,
		}
	}
	cfg := BuilderConfig{SourceTag: "bench"}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		bld, err := NewBuilder(1, 1, cfg)
		if err != nil {
			b.Fatal(err)
		}
		for i := range uint32(16) {
			if err := bld.ShadowBaseOrdinal(i + 10000); err != nil {
				b.Fatal(err)
			}
		}
		for i := range 8 {
			if err := bld.RecordShadowedTermDF(terms[i].Term, 1); err != nil {
				b.Fatal(err)
			}
		}
		for i := range docs {
			if err := bld.AddDoc(docs[i]); err != nil {
				b.Fatal(err)
			}
		}
		if _, _, err := bld.BuildBytes(); err != nil {
			b.Fatal(err)
		}
	}
}
