package query

import (
	"bytes"
	"math/rand/v2"
	"testing"
)

func TestTextIndex(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for range 20000 {
		text := make([]byte, rng.IntN(300))
		for i := range text {
			text[i] = "ab\xff"[rng.IntN(3)]
		}
		needle := make([]byte, rng.IntN(9))
		for i := range needle {
			needle[i] = "ab\xff"[rng.IntN(3)]
		}
		if len(text) != 0 && rng.IntN(2) == 0 {
			at := rng.IntN(len(text))
			needle = text[at:min(len(text), at+rng.IntN(60))]
		}
		if got, want := textIndex(text, needle), bytes.Index(text, needle); got != want {
			t.Fatalf("textIndex(%q, %q) = %d, want %d", text, needle, got, want)
		}
	}
}

func BenchmarkTextIndex(b *testing.B) {
	text := bytes.Repeat([]byte("vector search over quantized embeddings, streaming cursor execution "), 1000)
	b.SetBytes(int64(len(text)))
	for b.Loop() {
		if textIndex(text, []byte("raft")) >= 0 {
			b.Fatal("found")
		}
	}
}
