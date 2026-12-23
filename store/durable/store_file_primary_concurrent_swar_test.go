package durable

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/benchcorpus"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func BenchmarkConcurrentCanonicalizeCompare(b *testing.B) {
	docs := benchcorpus.Corpus(256, false)
	var dst [4096]byte
	var spans [256]storeio.UnifiedTokenSpan

	// Verify both agree byte-for-byte on every benchcorpus document.
	for i, d := range docs {
		fOut, _, fOK := storeio.AppendFastCanonicalASCIISpans(dst[:0], d.JSON, spans[:0], 0)
		sOut, _, sOK := tryCanonicalizeASCIIObject(dst[:0], d.JSON, asciiCanonMaxDepth)
		if !fOK || !sOK {
			b.Fatalf("doc %d: fastOK=%v swarOK=%v", i, fOK, sOK)
		}
		if string(fOut) != string(sOut) {
			b.Fatalf("doc %d mismatch:\nfast=%s\nswar=%s", i, fOut, sOut)
		}
	}

	b.Run("unsorted/storeio_AppendFastCanonicalASCIISpans", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			d := docs[i&(len(docs)-1)]
			out, _, ok := storeio.AppendFastCanonicalASCIISpans(dst[:0], d.JSON, spans[:0], 0)
			if !ok || len(out) == 0 {
				b.Fatal("unexpected failure")
			}
		}
	})
	b.Run("unsorted/durable_tryCanonicalizeASCIIObject", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			d := docs[i&(len(docs)-1)]
			out, _, ok := tryCanonicalizeASCIIObject(dst[:0], d.JSON, asciiCanonMaxDepth)
			if !ok || len(out) == 0 {
				b.Fatal("unexpected failure")
			}
		}
	})

	canon := make([][]byte, len(docs))
	for i, d := range docs {
		out, _, ok := tryCanonicalizeASCIIObject(nil, d.JSON, asciiCanonMaxDepth)
		if !ok {
			b.Fatalf("doc %d failed", i)
		}
		canon[i] = out
	}

	b.Run("canonical/storeio_AppendFastCanonicalASCIISpans", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			src := canon[i&(len(canon)-1)]
			out, _, ok := storeio.AppendFastCanonicalASCIISpans(dst[:0], src, spans[:0], 0)
			if !ok || len(out) == 0 {
				b.Fatal("unexpected failure")
			}
		}
	})
	b.Run("canonical/durable_tryCanonicalizeASCIIObject", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			src := canon[i&(len(canon)-1)]
			out, _, ok := tryCanonicalizeASCIIObject(dst[:0], src, asciiCanonMaxDepth)
			if !ok || len(out) == 0 {
				b.Fatal("unexpected failure")
			}
		}
	})
}
