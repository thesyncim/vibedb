package tin

import (
	"bytes"
	"fmt"
	"io"
	"math/bits"
	"strings"
	"sync/atomic"
	"testing"
)

type countingReaderAt struct {
	r     io.ReaderAt
	calls atomic.Int64
	bytes atomic.Int64
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	n, err := c.r.ReadAt(p, off)
	c.calls.Add(1)
	c.bytes.Add(int64(n))
	return n, err
}

// buildZipfCorpus builds a deterministic Zipfian corpus of nDocs documents
// where ~60% of the vocabulary are hapax legomena (df == 1, single occurrence),
// ~30% are medium-rare terms (df == 2..64), and ~10% are common terms.
func buildZipfCorpus(nDocs int) (map[DocID]string, []string) {
	common := []string{
		"the", "and", "for", "that", "with", "from", "this", "have", "search", "index",
		"database", "engine", "query", "block", "stream", "storage", "memory", "system",
		"document", "record", "table", "value", "score", "token",
	}
	rng := uint64(0x9e3779b97f4a7c15)
	next := func() uint64 {
		rng ^= rng << 13
		rng ^= rng >> 7
		rng ^= rng << 17
		return rng
	}
	docs := make(map[DocID]string, nDocs)
	hapaxTerms := make([]string, 0, nDocs*2)
	var sb strings.Builder
	for i := 0; i < nDocs; i++ {
		sb.Reset()
		// 6 common terms
		for k := 0; k < 6; k++ {
			if k > 0 {
				sb.WriteByte(' ')
			}
			sb.WriteString(common[next()%uint64(len(common))])
		}
		// 4 Zipf-skewed medium-rare terms across ~6000 buckets
		for k := 0; k < 4; k++ {
			r := next()
			// Skew bucket index using leading zeros so rare terms dominate.
			tier := bits.TrailingZeros64(r|1) % 12
			bucket := (r >> 8) % uint64(64<<tier)
			fmt.Fprintf(&sb, " m%d_%d", tier, bucket)
		}
		// 2 guaranteed unique hapax terms per document (df == 1, tf == 1)
		h0 := fmt.Sprintf("hapax%06da", i)
		h1 := fmt.Sprintf("hapax%06db", i)
		fmt.Fprintf(&sb, " %s %s", h0, h1)
		if i < 256 {
			hapaxTerms = append(hapaxTerms, h0)
		}
		docs[DocID(i)] = sb.String()
	}
	return docs, hapaxTerms
}

func BenchmarkZipfStreamMetricsAndHapax(b *testing.B) {
	docs, hapaxTerms := buildZipfCorpus(10000)
	ix := freshIndex(docs)
	var buf bytes.Buffer
	if _, err := WriteSealedStream(ix, &buf); err != nil {
		b.Fatal(err)
	}
	raw := buf.Bytes()

	b.Run("OpenSealedAt", func(b *testing.B) {
		var sr *SealedReader
		b.ReportAllocs()
		b.SetBytes(int64(len(raw)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var err error
			sr, err = OpenSealedAt(bytes.NewReader(raw), int64(len(raw)))
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(sr.FileSize()), "file-bytes")
		b.ReportMetric(float64(sr.RAMBytes()), "ram-bytes")
	})

	b.Run("OpenSealedAtSkipCRC", func(b *testing.B) {
		var sr *SealedReader
		b.ReportAllocs()
		b.SetBytes(int64(len(raw)))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var err error
			sr, err = OpenSealedAtWithOptions(bytes.NewReader(raw), int64(len(raw)), OpenSealedOptions{SkipFileCRC: true})
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(sr.FileSize()), "file-bytes")
		b.ReportMetric(float64(sr.RAMBytes()), "ram-bytes")
	})

	cr := &countingReaderAt{r: bytes.NewReader(raw)}
	sr, err := OpenSealedAt(cr, int64(len(raw)))
	if err != nil {
		b.Fatal(err)
	}
	hapaxHashes := make([]uint64, len(hapaxTerms))
	for i, w := range hapaxTerms {
		h, _ := FoldTerm(w)
		hapaxHashes[i] = h
	}

	b.Run("HapaxTopKTerm", func(b *testing.B) {
		var sc SealedReadScratch
		out := make([]Scored, 0, 16)
		// Warmup
		out, _, err = sr.TopKTerm(hapaxHashes[0], 1.0, 10, &sc, out[:0])
		if err != nil || len(out) != 1 {
			b.Fatalf("warmup: len=%d err=%v", len(out), err)
		}
		cr.calls.Store(0)
		cr.bytes.Store(0)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			h := hapaxHashes[i%len(hapaxHashes)]
			out, _, err = sr.TopKTerm(h, 1.0, 10, &sc, out[:0])
			if err != nil || len(out) != 1 {
				b.Fatalf("TopKTerm: len=%d err=%v", len(out), err)
			}
		}
		b.ReportMetric(float64(cr.calls.Load())/float64(b.N), "readat/op")
		b.ReportMetric(float64(cr.bytes.Load())/float64(b.N), "readat-B/op")
		b.ReportMetric(float64(sr.FileSize()), "file-bytes")
		b.ReportMetric(float64(sr.RAMBytes()), "ram-bytes")
	})

	b.Run("HapaxPhrase", func(b *testing.B) {
		q, err := sr.ParseTINQL(`"hapax000042a hapax000042b"`)
		if err != nil {
			b.Fatal(err)
		}
		var sc SealedReadScratch
		out := make([]Scored, 0, 16)
		out, _, err = sr.Score(q, 10, &sc, out[:0])
		if err != nil || len(out) != 1 {
			b.Fatalf("warmup phrase: len=%d err=%v", len(out), err)
		}
		cr.calls.Store(0)
		cr.bytes.Store(0)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, _, err = sr.Score(q, 10, &sc, out[:0])
			if err != nil || len(out) != 1 {
				b.Fatalf("phrase: len=%d err=%v", len(out), err)
			}
		}
		b.ReportMetric(float64(cr.calls.Load())/float64(b.N), "readat/op")
		b.ReportMetric(float64(cr.bytes.Load())/float64(b.N), "readat-B/op")
	})
}

func BenchmarkLayeredCompactionZipf(b *testing.B) {
	baseDocs, _ := buildZipfCorpus(10000)
	baseIx := freshIndex(baseDocs)
	var baseBuf bytes.Buffer
	if _, err := WriteSealedStream(baseIx, &baseBuf); err != nil {
		b.Fatal(err)
	}
	baseRaw := baseBuf.Bytes()
	baseSR, err := OpenSealedAt(bytes.NewReader(baseRaw), int64(len(baseRaw)))
	if err != nil {
		b.Fatal(err)
	}

	makeLayer := func(deadPct int, added int) (*Layered, func(DocID) DocID) {
		dead := (*Tombstones)(nil).Derive()
		l := NewLayered(baseSR).Derive(dead)
		removed := make(map[DocID]bool)
		if deadPct > 0 {
			step := 100 / deadPct
			for i := 0; i < len(baseDocs); i += step {
				id := DocID(i)
				TombstoneLayers(dead, []*Layered{l}, id)
				removed[id] = true
			}
		}
		for i := 0; i < added; i++ {
			id := DocID(len(baseDocs) + i)
			l.Add(id, fmt.Sprintf("the database engine query newdoc%06d", i))
		}
		l.Freeze()
		// Build a dense-rank remap (same pattern as store/durable compaction).
		rank := make([]DocID, len(baseDocs)+added)
		var next DocID
		for i := 0; i < len(baseDocs)+added; i++ {
			if removed[DocID(i)] {
				continue
			}
			rank[i] = next
			next++
		}
		return l, func(id DocID) DocID { return rank[id] }
	}

	cases := []struct {
		name     string
		deadPct  int
		added    int
		useRemap bool
	}{
		{"append_only_nil_remap", 0, 200, false},
		{"append_only_dense_remap", 0, 200, true},
		{"dead_1pct_nil_remap", 1, 200, false},
		{"dead_1pct_dense_remap", 1, 200, true},
		{"dead_5pct_nil_remap", 5, 200, false},
	}

	for _, tc := range cases {
		l, remap := makeLayer(tc.deadPct, tc.added)
		if !tc.useRemap {
			remap = nil
		}
		b.Run(tc.name, func(b *testing.B) {
			var size int64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				n, err := WriteLayeredStream(l, remap, io.Discard)
				if err != nil {
					b.Fatal(err)
				}
				size = n
			}
			b.SetBytes(size)
		})
	}
}
