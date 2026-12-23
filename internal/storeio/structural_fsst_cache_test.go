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

func TestStructuralFSSTDecoderCacheParityAndZeroAllocs(t *testing.T) {
	encA, rowsA := buildTestFSSTEncoded(t, "alpha", 128)
	encB, rowsB := buildTestFSSTEncoded(t, "beta-other", 128)

	// Verify exact parity against openStructuralColumnInto across both distinct stripes.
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
		decA, _, _, _, errA := lookupOrCacheFSSTDecoder(encA[structuralHdrLen:], len(rowsA))
		if errA != nil {
			t.Fatalf("lookup A: %v", errA)
		}
		decC, _, _, okC, errC := lookupOrCacheFSSTDecoder(corrupt[structuralHdrLen:], len(rowsA))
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
			if err := openStructuralColumnInto(&col, enc, false); err != nil {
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
