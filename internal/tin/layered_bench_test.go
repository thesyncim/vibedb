package tin

import (
	"fmt"
	"io"
	"testing"
)

// layeredBenchView builds a 20k-document base and a layered view over it
// with the given fraction of base documents dead, half of them re-added
// to the delta (an update) and half gone (a delete), plus the fresh heap
// index over the same live documents: the hydrated comparison.
func layeredBenchView(b *testing.B, n int, deadPct int) (*Layered, *Index) {
	b.Helper()
	r := layeredRNG(0xbe4c)
	docs := map[DocID]string{}
	for i := 0; i < n; i++ {
		docs[DocID(i)] = layeredText(&r, layeredVocabs[0])
	}
	lf := newLayeredFields(b, []map[DocID]string{docs})
	target := copyDocs(docs)
	kill := n * deadPct / 100
	for k := 0; k < kill; k++ {
		id := DocID(r.intn(n))
		if k%2 == 0 {
			delete(target, id)
		} else {
			target[id] = layeredText(&r, layeredVocabs[0])
		}
	}
	child := lf.deriveTo([]map[DocID]string{target}, nil)
	return child.layers[0], freshIndex(target)
}

// BenchmarkLayeredQuery compares warm layered queries against the
// hydrated heap index over the same live documents at 0%, 1%, and 10%
// dead base documents, reporting block reads per query.
func BenchmarkLayeredQuery(b *testing.B) {
	for _, pct := range []int{0, 1, 10} {
		l, ix := layeredBenchView(b, 20000, pct)
		for _, input := range []string{`gem`, `apple OR gem OR banana`, `apple AND banana AND gem`, `"apple banana"`} {
			q, err := ix.ParseTINQL(input)
			if err != nil {
				b.Fatal(err)
			}
			b.Run(fmt.Sprintf("dead=%d%%/%s/layered", pct, input), func(b *testing.B) {
				var scratch SealedReadScratch
				out, st, _ := l.Score(q, 10, &scratch, nil)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, _, _ = l.Score(q, 10, &scratch, out[:0])
				}
				b.ReportMetric(float64(st.BlocksRead), "blocks-read/op")
			})
			b.Run(fmt.Sprintf("dead=%d%%/%s/hydrated", pct, input), func(b *testing.B) {
				out := ix.Score(q, 10, nil)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out = ix.Score(q, 10, out[:0])
				}
			})
		}
	}
}

// BenchmarkLayeredDFFirstTouch measures the exact live df of a frequent
// term with a cold memo (the first query after a derivation) at 1% and 10%
// dead.
func BenchmarkLayeredDFFirstTouch(b *testing.B) {
	for _, pct := range []int{1, 10} {
		l, _ := layeredBenchView(b, 20000, pct)
		term := mustHash(b, "apple")
		b.Run(fmt.Sprintf("dead=%d%%", pct), func(b *testing.B) {
			var rs SealedReadScratch
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				cold := &Layered{base: l.base, delta: l.delta, dead: l.dead, deadDocs: l.deadDocs, deadTokens: l.deadTokens}
				if _, err := cold.liveDF(term, &rs); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkLayeredDerive measures one derivation's fixed cost: the copy
// of the parent's delta index (documents, posting directory, dictionary;
// sealed posting lists are shared) and df memo that every write's new
// generation pays before it indexes its own rows, by delta size.
func BenchmarkLayeredDerive(b *testing.B) {
	for _, pct := range []int{1, 10, 40} {
		l, _ := layeredBenchView(b, 20000, pct)
		b.Run(fmt.Sprintf("docs=20000/dead=%d%%/delta=%d", pct, l.DeltaDocs()), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_ = l.Derive(l.dead.Derive())
			}
		})
	}
}

// BenchmarkLayeredCompaction streams a 10%-dead layered view of 100k
// documents into a new stream: bytes written per second and allocation
// volume per compaction.
func BenchmarkLayeredCompaction(b *testing.B) {
	l, _ := layeredBenchView(b, 100000, 10)
	var size int64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		n, err := WriteLayeredStream(l, nil, io.Discard)
		if err != nil {
			b.Fatal(err)
		}
		size = n
	}
	b.SetBytes(size)
}
