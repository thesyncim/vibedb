package pgwire

import (
	"bytes"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestRowEncoderAllInt8FastPathParityAndZeroAllocs(t *testing.T) {
	const n = 64
	c0 := make([]query.Cell, n)
	c1 := make([]query.Cell, n)
	for i := range n {
		switch {
		case i == 17:
			c0[i] = query.NullCell() // SQL NULL mid-run
			c1[i] = query.Int64Cell(42)
		case i == 31:
			c0[i] = query.Int64Cell(math.MinInt64)
			c1[i] = query.Int64Cell(math.MaxInt64)
		case i == 45:
			c0[i] = query.Int64Cell(0)
			c1[i] = query.Int64Cell(-7)
		case i == 52:
			c0[i] = query.Int64Cell(99)
			c1[i] = query.Int64Cell(100)
		default:
			c0[i] = query.Int64Cell(int64(i + 100))
			c1[i] = query.Int64Cell(int64((i*73 + 19) % 100000))
		}
	}
	schema := []column{
		{name: "id", typ: typeInt8},
		{name: "val", typ: typeInt8},
	}

	for _, fmts := range [][]int16{nil, {formatBinary, formatBinary}} {
		var enc rowEncoder
		enc.reset(schema, fmts)
		enc.cols[0].cells = c0
		enc.cols[1].cells = c1

		// Reference: row-by-row appendRow.
		var want []byte
		var err error
		for r := range n {
			want, err = enc.appendRow(want, r)
			if err != nil {
				t.Fatalf("ref appendRow(%d): %v", r, err)
			}
		}

		// Fast path via appendRows (looping on partial returns).
		enc.largest = 0
		var got []byte
		for at := 0; at < n; {
			var next int
			got, next, err = enc.appendRows(got, at, n, retainedBuffer)
			if err != nil {
				t.Fatalf("appendRows(%d): %v", at, err)
			}
			if next <= at {
				t.Fatalf("appendRows did not advance from %d", at)
			}
			at = next
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("parity mismatch (fmts=%v): got len=%d want len=%d", fmts, len(got), len(want))
		}

		// Tiny limit fallback parity.
		enc.largest = 0
		var tiny []byte
		for at := 0; at < n; {
			var chunk []byte
			var next int
			chunk, next, err = enc.appendRows(chunk[:0], at, n, 40)
			if err != nil {
				t.Fatalf("tiny appendRows(%d): %v", at, err)
			}
			tiny = append(tiny, chunk...)
			at = next
		}
		if !bytes.Equal(tiny, want) {
			t.Fatalf("tiny limit parity mismatch (fmts=%v)", fmts)
		}
	}

	// Non-null 64-row warm zero-alloc gate (text & binary).
	for i := range n {
		c0[i] = query.Int64Cell(int64(i + 100))
		c1[i] = query.Int64Cell(int64((i*73 + 19) % 100000))
	}
	for _, fmts := range [][]int16{nil, {formatBinary, formatBinary}} {
		var enc rowEncoder
		enc.reset(schema, fmts)
		enc.cols[0].cells = c0
		enc.cols[1].cells = c1
		dst := make([]byte, 0, retainedBuffer)
		if a := testing.AllocsPerRun(100, func() {
			var err error
			var next int
			dst, next, err = enc.appendRows(dst[:0], 0, n, retainedBuffer)
			if err != nil || next != n {
				t.Fatalf("appendRows: next=%d err=%v", next, err)
			}
		}); a != 0 {
			t.Fatalf("fmts=%v allocs/run = %.2f, want 0", fmts, a)
		}
	}
}

func BenchmarkRowEncoderInt8Range64(b *testing.B) {
	const n = 64
	c0 := make([]query.Cell, n)
	c1 := make([]query.Cell, n)
	for i := range n {
		c0[i] = query.Int64Cell(int64(i + 100))
		c1[i] = query.Int64Cell(int64((i*73 + 19) % 100000))
	}
	schema := []column{
		{name: "id", typ: typeInt8},
		{name: "val", typ: typeInt8},
	}
	dst := make([]byte, 0, retainedBuffer)

	b.Run("text_fast_appendRows_64r", func(b *testing.B) {
		var enc rowEncoder
		enc.reset(schema, nil)
		enc.cols[0].cells = c0
		enc.cols[1].cells = c1
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var err error
			dst, _, err = enc.appendRows(dst[:0], 0, n, retainedBuffer)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("text_ref_appendRow_64r", func(b *testing.B) {
		var enc rowEncoder
		enc.reset(schema, nil)
		enc.cols[0].cells = c0
		enc.cols[1].cells = c1
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out := dst[:0]
			var err error
			for r := range n {
				out, err = enc.appendRow(out, r)
				if err != nil {
					b.Fatal(err)
				}
			}
			dst = out
		}
	})
	b.Run("bin_fast_appendRows_64r", func(b *testing.B) {
		var enc rowEncoder
		enc.reset(schema, []int16{formatBinary, formatBinary})
		enc.cols[0].cells = c0
		enc.cols[1].cells = c1
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var err error
			dst, _, err = enc.appendRows(dst[:0], 0, n, retainedBuffer)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
