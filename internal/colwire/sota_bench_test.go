package colwire

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func TestColwireSOTAEncodeDecodeShredZeroAllocs(t *testing.T) {
	// 1. statVec single-element + multi-element edge cases.
	if s := statVec([]int64{42}); s.min != 42 || s.max != 42 || s.runs != 1 || s.forBits != 0 {
		t.Fatalf("statVec(1): %+v", s)
	}
	if s := statVec([]int64{5, 5, 5, 5}); s.runs != 1 || s.forBits != 0 {
		t.Fatalf("statVec(const): %+v", s)
	}

	// 2. Round-trip fixed-width template strings (<=8 digits & >8 digits),
	// dict strings, plain strings, and Locate + SelectTextEqual with 0 allocs warm.
	const n = 256
	enc := NewEncoder(4, Options{Shred: true})
	var dec Decoder
	var buf []byte
	var loc Located
	var sel []int32
	for i := range n {
		enc.AppendCell(0, mustCell(t, fmt.Sprintf(`"ord_%06d"`, i))) // 6-digit template (<=8)
		enc.AppendCell(1, mustCell(t, fmt.Sprintf(`"2026-06-15T12:%02d:%02d.%03dZ"`, (i/60)%60, i%60, i%1000)))
		enc.AppendCell(2, mustCell(t, fmt.Sprintf(`"st_%d"`, i%4))) // dict
		enc.AppendCell(3, mustCell(t, fmt.Sprintf(`{"k":"st_%d","n":%d}`, i%4, i)))
		enc.EndRow()
	}
	buf = enc.AppendBatch(buf[:0])
	if _, err := dec.Decode(buf); err != nil {
		t.Fatal(err)
	}
	for col := range 4 {
		if _, err := dec.Column(col); err != nil {
			t.Fatalf("Column(%d): %v", col, err)
		}
	}
	// Verify <=8-digit template decoded identically.
	v0 := dec.View(0)
	for i := range n {
		want := fmt.Sprintf("ord_%06d", i)
		if got := string(v0.Strings().At(i)); got != want {
			t.Fatalf("template row %d: got %q want %q", i, got, want)
		}
	}
	// Verify Locate + SelectTextEqual on dict column and fixed-width template mismatch.
	dec.Locate(2, &loc)
	sel, ok := loc.SelectTextEqual(sel[:0], []byte("st_2"))
	if !ok || len(sel) != n/4 {
		t.Fatalf("dict SelectTextEqual: ok=%v len=%d want %d", ok, len(sel), n/4)
	}
	dec.Locate(0, &loc)
	sel, ok = loc.SelectTextEqual(sel[:0], []byte("wrong_len"))
	if !ok || len(sel) != 0 {
		t.Fatalf("template mismatch SelectTextEqual: ok=%v len=%d", ok, len(sel))
	}
	sel, ok = loc.SelectTextEqual(sel[:0], []byte("ord_000042"))
	if !ok || len(sel) != 1 || sel[0] != 42 {
		t.Fatalf("template match SelectTextEqual: ok=%v sel=%v", ok, sel)
	}

	// Warm zero-alloc gates.
	if allocs := testing.AllocsPerRun(200, func() {
		if _, err := dec.Decode(buf); err != nil {
			t.Fatal(err)
		}
		for col := range 4 {
			if _, err := dec.Column(col); err != nil {
				t.Fatal(err)
			}
		}
		dec.Locate(2, &loc)
		var ok2 bool
		sel, ok2 = loc.SelectTextEqual(sel[:0], []byte("st_2"))
		if !ok2 || len(sel) != n/4 {
			t.Fatal("bad select")
		}
	}); allocs != 0 {
		t.Fatalf("Decode+Column+Locate+SelectTextEqual allocs=%v, want 0", allocs)
	}

	// Also verify query cell round-trip on column 0.
	c0, err := dec.Column(0)
	if err != nil || c0[42].Kind() != query.TypeString || string(c0[42].Payload()) != `"ord_000042"` {
		t.Fatalf("cell 42: err=%v cell=%v", err, c0[42])
	}
}
