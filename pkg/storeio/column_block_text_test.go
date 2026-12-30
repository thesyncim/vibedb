package storeio

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
)

func textColumn(tb testing.TB, rows int, escapes bool) (compactStreamView, []string) {
	tb.Helper()
	rng := rand.New(rand.NewPCG(7, 7))
	words := strings.Fields("columnar compression bitpacking vector search quantization raft transaction log quorum cursor")
	values := make([]string, rows)
	encoded := make([][]byte, rows)
	for i := range values {
		var text strings.Builder
		for range rng.IntN(12) {
			text.WriteString(words[rng.IntN(len(words))])
			text.WriteByte(' ')
			if escapes && rng.IntN(3) == 0 {
				fmt.Fprintf(&text, "%c", rune(0xa1+rng.IntN(5000)))
			}
		}
		values[i] = text.String()
		encoded[i] = []byte(values[i])
	}
	column, kind := EncodeStructuralStrings(nil, encoded)
	if kind != StructuralFSST {
		tb.Fatal(kind)
	}
	return compactStreamView{kind: compactStreamStructural, count: int32(rows), data: column}, values
}

func TestStructuralSpans(t *testing.T) {
	for _, escapes := range []bool{false, true} {
		view, values := textColumn(t, 300, escapes)
		var w ColumnBlockWorkspace
		var scratch columnBlockScratch
		for _, first := range []int{-1, len(values), maxIntValue} {
			if w.structuralSpans(&scratch, &view, first, make([]ColumnSpan, 1)) {
				t.Fatalf("accepted span starting at %d", first)
			}
		}
		for first := 0; first < len(values); first += 37 {
			spans := make([]ColumnSpan, min(50, len(values)-first))
			if !w.structuralSpans(&scratch, &view, first, spans) {
				t.Fatal("not expanded")
			}
			for i, span := range spans {
				if got := string(scratch.data[span.Start:span.End]); got != `"`+values[first+i]+`"` {
					t.Fatalf("row %d is %s, want %q", first+i, got, values[first+i])
				}
			}
		}
	}
}

func BenchmarkStructuralSpans(b *testing.B) {
	view, values := textColumn(b, 1000, false)
	var w ColumnBlockWorkspace
	var scratch columnBlockScratch
	spans := make([]ColumnSpan, len(values))
	b.ReportAllocs()
	for b.Loop() {
		scratch.data = scratch.data[:0]
		w.structuralSpans(&scratch, &view, 0, spans)
	}
	b.SetBytes(int64(len(scratch.data)))
}
