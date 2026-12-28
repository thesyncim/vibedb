package storeio

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
)

func buildTestFSSTEncoded(t testing.TB, prefix string, n int) ([]byte, [][]byte) {
	t.Helper()
	rows := make([][]byte, n)
	for i := range n {
		rows[i] = []byte(fmt.Sprintf("%s/tenant-%02d/resource/consensus-raft-transaction-log-%04d", prefix, i%16, i))
	}
	var sc StructuralScratch
	enc, _ := EncodeStructuralStringsInto(nil, rows, &sc)
	var col StructuralColumn
	if err := DecodeStructuralColumnInto(&col, enc); err != nil {
		t.Fatalf("DecodeStructuralColumnInto: %v", err)
	}
	if col.Kind() != StructuralFSST {
		t.Fatalf("expected StructuralFSST, got %v", col.Kind())
	}
	return enc, rows
}

func TestFSSTSymbolTableBoundaries(t *testing.T) {
	// A structural stream can encode a row using escapes alone. A reusable
	// encoder hint or a standalone dictionary requires at least one symbol.
	src := appendStructuralHeader(nil, StructuralFSST, 1)
	src = append(src, 0)
	src = encodeRawOffsetsFromLens(src, []int{2})
	src = append(src, fsstEscapeCode, 'x')
	col, err := DecodeStructuralColumn(src)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := col.DecodeRow(nil, 0); err != nil || string(got) != "x" {
		t.Fatalf("escape-only row = %q, %v", got, err)
	}
	if _, ok := fsstSerializedHeader(src); ok {
		t.Fatal("empty encoder hint")
	}
	for _, raw := range [][]byte{nil, {0}, {2, 1}, {1, 0}, {1, 9}, {1, 2, 'x'}, {1, 1, 'x', 'y'}} {
		if _, err := parseFSSTTableBytes(raw, nil); err != ErrTableDictCorrupt {
			t.Fatalf("table %x returned %v", raw, err)
		}
	}
	if _, err := parseFSSTTableBytes([]byte{1, 1, 'x'}, nil); err != nil {
		t.Fatal(err)
	}
}

func TestStructuralFSSTDecoderCacheParityAndZeroAllocs(t *testing.T) {
	encA, rowsA := buildTestFSSTEncoded(t, "alpha", 128)
	encB, rowsB := buildTestFSSTEncoded(t, "beta-other", 128)

	// Verify exact parity against open across both distinct stripes.
	checkParity := func(enc []byte, rows [][]byte) {
		t.Helper()
		var buf []byte
		for i, want := range rows {
			out, handled, ok := appendStructuralFSSTQuotedAdmitted(buf[:0], enc, i)
			if !handled || !ok {
				t.Fatalf("row %d: handled=%v ok=%v", i, handled, ok)
			}
			wantQuoted := append(append([]byte{'"'}, want...), '"')
			if !bytes.Equal(out, wantQuoted) {
				t.Fatalf("row %d: got %q, want %q", i, out, wantQuoted)
			}
			buf = out
		}
		// Out-of-range row fails closed.
		if _, handled, ok := appendStructuralFSSTQuotedAdmitted(buf[:0], enc, len(rows)); !handled || ok {
			t.Fatalf("oob row: handled=%v ok=%v, want (true, false)", handled, ok)
		}
	}
	checkParity(encA, rowsA)
	checkParity(encB, rowsB)

	// Verify mutated symbol header never aliases a cached entry.
	corrupt := append([]byte(nil), encA...)
	if len(corrupt) > structuralHdrLen+20 {
		corrupt[structuralHdrLen+5] ^= 0x01
		var scratch fsstCachedDecoder
		// Two lookups admit the original table to the shared cache.
		body := encA[structuralHdrLen:]
		_, _, _, _, _ = lookupOrCacheFSSTDecoderInto(body, len(rowsA), &scratch)
		decA, _, _, okA, errA := lookupOrCacheFSSTDecoderInto(body, len(rowsA), &scratch)
		if !okA || errA != nil || decA == &scratch {
			t.Fatalf("cache admission failed: handled=%t err=%v", okA, errA)
		}
		decC, _, _, okC, errC := lookupOrCacheFSSTDecoderInto(corrupt[structuralHdrLen:], len(rowsA), &scratch)
		if okC && errC == nil && decC == decA {
			t.Fatal("mutated symbol header aliased cached FSST decoder")
		}
	}

	// Verify non-FSST column cleanly reports handled=false.
	var sc StructuralScratch
	rawEnc, _ := EncodeStructuralStringsInto(nil, [][]byte{[]byte("a"), []byte("b")}, &sc)
	if _, handled, _ := appendStructuralFSSTQuotedAdmitted(nil, rawEnc, 0); handled {
		t.Fatal("expected non-FSST column to return handled=false")
	}

	// Concurrent stress test under -race.
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var buf []byte
			for iter := range 100 {
				enc, rows := encA, rowsA
				if (id+iter)&1 == 1 {
					enc, rows = encB, rowsB
				}
				row := iter % len(rows)
				out, handled, ok := appendStructuralFSSTQuotedAdmitted(buf[:0], enc, row)
				if !handled || !ok {
					t.Errorf("goroutine %d iter %d failed", id, iter)
					return
				}
				want := rows[row]
				if len(out) != len(want)+2 || !bytes.Equal(out[1:len(out)-1], want) {
					t.Errorf("goroutine %d iter %d mismatch", id, iter)
					return
				}
				buf = out
			}
		}(g)
	}
	wg.Wait()

	// Warm zero-alloc gate.
	dst := make([]byte, 0, 256)
	_, _, _ = appendStructuralFSSTQuotedAdmitted(dst[:0], encA, 0)
	allocs := testing.AllocsPerRun(100, func() {
		out, handled, ok := appendStructuralFSSTQuotedAdmitted(dst[:0], encA, 17)
		if !handled || !ok || len(out) == 0 {
			panic("unexpected decode failure")
		}
	})
	if allocs != 0 {
		t.Fatalf("warm appendStructuralFSSTQuotedAdmitted allocated %.2f allocs/run, want 0", allocs)
	}
}

func TestHashFSSTSymHeaderShortLengths(t *testing.T) {
	var buf [64]byte
	for i := range buf {
		buf[i] = byte(i*17 + 3)
	}
	for n := 0; n <= len(buf); n++ {
		h1 := hashFSSTSymHeader(buf[:n], n)
		h2 := hashFSSTSymHeader(buf[:n], n)
		if h1 != h2 {
			t.Fatalf("len=%d non-deterministic hash: %x != %x", n, h1, h2)
		}
		if n > 0 {
			flipped := buf
			flipped[n-1] ^= 0xff
			if hashFSSTSymHeader(flipped[:n], n) == h1 {
				t.Fatalf("len=%d last-byte flip did not change hash", n)
			}
		}
	}
	allocs := testing.AllocsPerRun(100, func() {
		_ = hashFSSTSymHeader(buf[:18], 3)
	})
	if allocs != 0 {
		t.Fatalf("hashFSSTSymHeader allocs=%v want=0", allocs)
	}
}

func BenchmarkStructuralFSSTAppendAdmitted(b *testing.B) {
	enc, rows := buildTestFSSTEncoded(b, "https://example.com/api/v2", 128)
	v := compactStreamView{kind: compactStreamStructural, count: len(rows), data: enc}
	dst := make([]byte, 0, 256)

	b.Run("CachedFastPath", func(b *testing.B) {
		_, _, _ = appendStructuralFSSTQuotedAdmitted(dst[:0], enc, 0)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			dst, _ = v.appendValue(dst[:0], i&127)
		}
	})
	b.Run("UncachedOpenPerRow", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var col StructuralColumn
			if err := col.open(enc, false); err != nil {
				b.Fatal(err)
			}
			d := append(dst[:0], '"')
			d, err := col.DecodeRow(d, i&127)
			if err != nil {
				b.Fatal(err)
			}
			dst = append(d, '"')
		}
	})
}

// A row whose table was not read lately costs what any other row does.
func BenchmarkFSSTRowOfManyTables(b *testing.B) {
	for _, tables := range []int{1, 16, 1000} {
		b.Run(fmt.Sprint(tables), func(b *testing.B) {
			var encoded [][]byte
			for i := range tables {
				enc, _ := buildTestFSSTEncoded(b, fmt.Sprintf("table-%d", i*7919), 128)
				encoded = append(encoded, enc)
			}
			dst := make([]byte, 0, 256)
			b.ReportAllocs()
			at := 0
			for b.Loop() {
				at++
				out, _, ok := appendStructuralFSSTQuotedAdmitted(dst[:0], encoded[at%tables], at%128)
				if !ok || len(out) == 0 {
					b.Fatal("row not decoded")
				}
			}
		})
	}
}

// A damaged table gives a wrong row or none, and never reads past its bytes.
func TestFSSTRowOfCorruptTables(t *testing.T) {
	enc, rows := buildTestFSSTEncoded(t, "alpha", 128)
	corrupt := bytes.Clone(enc)
	for at := structuralHdrLen; at < len(enc); at++ {
		for _, value := range []byte{0, 1, 8, 9, 0x7f, 0x80, 0xff, enc[at]} {
			corrupt[at] = value
			for _, row := range []int{0, 64, len(rows) - 1} {
				got, handled, ok := appendStructuralFSSTQuotedAdmitted(nil, corrupt[:len(corrupt):len(corrupt)], row)
				if !handled || value == enc[at] && (!ok || string(got) != `"`+string(rows[row])+`"`) {
					t.Fatalf("byte %d = %d, row %d: %q %v %v", at, value, row, got, handled, ok)
				}
			}
		}
	}
}
