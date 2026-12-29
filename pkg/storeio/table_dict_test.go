package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"testing"
)

func makeTableDictURLRows(n int) [][]byte {
	hosts := []string{
		"https://api.example.com/v2/accounts/",
		"https://cdn.example.net/assets/images/",
		"https://auth.example.org/oauth2/token?client=",
		"https://metrics.example.io/ingest/events/",
	}
	rows := make([][]byte, n)
	for i := range n {
		rows[i] = fmt.Appendf(nil, "%sitem-%06d/status?region=us-east-1&ver=3", hosts[i%len(hosts)], i)
	}
	return rows
}

func TestTableDictRoundTripAndExtend(t *testing.T) {
	var b TableDictBuilder
	var sc TableDictScratch
	b.Reset(7)

	t0, err := b.AddTemplate([]byte(`{"id":,"grp":,"qty":}`))
	if err != nil || t0 != 0 {
		t.Fatalf("t0=%d err=%v", t0, err)
	}
	t0Dup, err := b.AddTemplate([]byte(`{"id":,"grp":,"qty":}`))
	if err != nil || t0Dup != t0 {
		t.Fatalf("dedup t0=%d err=%v", t0Dup, err)
	}
	// Force multiple rehashes to verify dedup table never duplicates IDs.
	for i := range 64 {
		raw := fmt.Appendf(nil, `{"k%d":,"v":}`, i)
		id, err := b.AddTemplate(raw)
		if err != nil {
			t.Fatalf("AddTemplate(%d): %v", i, err)
		}
		again, err := b.AddTemplate(raw)
		if err != nil || again != id {
			t.Fatalf("dedup %d: got %d want %d err=%v", i, again, id, err)
		}
	}
	urlRows := makeTableDictURLRows(128)
	f0, err := b.TrainAndAddFSST(urlRows, &sc)
	if err != nil || f0 != 0 {
		t.Fatalf("f0=%d err=%v", f0, err)
	}
	gen7 := b.Build()
	dec0, ok := gen7.FSSTDecoder(f0)
	if !ok {
		t.Fatalf("missing FSST decoder %d", f0)
	}
	var tbl0 fsstTable
	tbl0.reset()
	for i := range dec0.symCnt {
		tbl0.add(fsstSymbol{val: dec0.syms[i], len: dec0.lens[i]})
	}
	f0Dup, err := b.AddFSSTTable(&tbl0, &sc)
	if err != nil || f0Dup != f0 {
		t.Fatalf("AddFSSTTable dup: got %d want %d err=%v", f0Dup, f0, err)
	}
	encoded := gen7.AppendEncoded(nil)
	decoded, err := DecodeTableDict(encoded, true)
	if err != nil {
		t.Fatalf("DecodeTableDict: %v", err)
	}
	if decoded.Generation() != 7 || decoded.TemplateCount() != 65 || decoded.FSSTCount() != 1 {
		t.Fatalf("unexpected decoded metadata: gen=%d tpl=%d fsst=%d",
			decoded.Generation(), decoded.TemplateCount(), decoded.FSSTCount())
	}
	if got, ok := decoded.Template(0); !ok || string(got) != `{"id":,"grp":,"qty":}` {
		t.Fatalf("Template(0)=%q ok=%v", got, ok)
	}
	if _, ok := decoded.Template(65); ok {
		t.Fatal("expected out-of-range Template(65) to return false")
	}

	// Verify append-only ExtendFrom preserves every existing ID.
	var b2 TableDictBuilder
	b2.ExtendFrom(decoded, 8)
	tExtra, err := b2.AddTemplate([]byte(`{"extra":}`))
	if err != nil || tExtra != 65 {
		t.Fatalf("tExtra=%d err=%v", tExtra, err)
	}
	if id, err := b2.AddTemplate([]byte(`{"id":,"grp":,"qty":}`)); err != nil || id != 0 {
		t.Fatalf("extended dedup id=%d err=%v", id, err)
	}
	gen8 := b2.Build()
	for id := range decoded.TemplateCount() {
		a, okA := decoded.Template(uint16(id))
		c, okC := gen8.Template(uint16(id))
		if !okA || !okC || !bytes.Equal(a, c) {
			t.Fatalf("id %d changed across generation extend", id)
		}
	}

	// Verify FSST column encode + random-access row decode exact round-trip.
	colBytes, err := decoded.EncodeFSSTColumnInto(nil, f0, urlRows, &sc)
	if err != nil {
		t.Fatalf("EncodeFSSTColumnInto: %v", err)
	}
	var col TableDictFSSTColumn
	if err := decoded.OpenFSSTColumn(colBytes, &col); err != nil {
		t.Fatalf("OpenFSSTColumn: %v", err)
	}
	var out []byte
	for i := len(urlRows) - 1; i >= 0; i-- {
		out, err = col.DecodeRowInto(out[:0], i)
		if err != nil {
			t.Fatalf("DecodeRowInto(%d): %v", i, err)
		}
		if !bytes.Equal(out, urlRows[i]) {
			t.Fatalf("row %d mismatch: got %q want %q", i, out, urlRows[i])
		}
	}

	// Verify concurrent read-only access under -race.
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			var local []byte
			var localCol TableDictFSSTColumn
			if err := decoded.OpenFSSTColumn(colBytes, &localCol); err != nil {
				t.Errorf("worker %d OpenFSSTColumn: %v", worker, err)
				return
			}
			for i := range 128 {
				tpl, ok := decoded.Template(uint16(i % 65))
				if !ok || len(tpl) == 0 {
					t.Errorf("worker %d bad template %d", worker, i)
					return
				}
				var rowErr error
				local, rowErr = localCol.DecodeRowInto(local[:0], (i+worker)%len(urlRows))
				if rowErr != nil || !bytes.Equal(local, urlRows[(i+worker)%len(urlRows)]) {
					t.Errorf("worker %d bad row %d: %v", worker, i, rowErr)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestTableDictFailClosed(t *testing.T) {
	var b TableDictBuilder
	var sc TableDictScratch
	b.Reset(1)
	if _, err := b.AddTemplate([]byte(`{"a":}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := b.TrainAndAddFSST(makeTableDictURLRows(32), &sc); err != nil {
		t.Fatal(err)
	}
	encoded := b.Build().AppendEncoded(nil)

	// Truncated inputs.
	for i := range len(encoded) {
		if _, err := DecodeTableDict(encoded[:i], false); !errors.Is(err, ErrTableDictCorrupt) {
			t.Fatalf("truncated len=%d: err=%v, want ErrTableDictCorrupt", i, err)
		}
	}
	// Bit flip anywhere in header, body, or trailer fails CRC.
	for _, pos := range []int{0, 4, 6, 16, 20, len(encoded) / 2, len(encoded) - 1} {
		bad := bytes.Clone(encoded)
		bad[pos] ^= 0x01
		if _, err := DecodeTableDict(bad, false); !errors.Is(err, ErrTableDictCorrupt) {
			t.Fatalf("flip pos=%d: err=%v, want ErrTableDictCorrupt", pos, err)
		}
	}
	// Bad flags with recomputed CRC still fails closed.
	badFlags := bytes.Clone(encoded)
	binary.LittleEndian.PutUint16(badFlags[6:8], 1)
	binary.LittleEndian.PutUint32(badFlags[len(badFlags)-4:], PageChecksum(badFlags[:len(badFlags)-4]))
	if _, err := DecodeTableDict(badFlags, false); !errors.Is(err, ErrTableDictCorrupt) {
		t.Fatalf("bad flags err=%v, want ErrTableDictCorrupt", err)
	}
	// Unknown dict ID in FSST column fails closed.
	d, err := DecodeTableDict(encoded, true)
	if err != nil {
		t.Fatal(err)
	}
	col, err := d.EncodeFSSTColumnInto(nil, 0, makeTableDictURLRows(8), &sc)
	if err != nil {
		t.Fatal(err)
	}
	badID := bytes.Clone(col)
	binary.LittleEndian.PutUint16(badID[4:6], 9)
	var view TableDictFSSTColumn
	if err := d.OpenFSSTColumn(badID, &view); !errors.Is(err, ErrTableDictID) {
		t.Fatalf("bad dict id err=%v, want ErrTableDictID", err)
	}
}

func TestTableDictZeroAllocs(t *testing.T) {
	var b TableDictBuilder
	var sc TableDictScratch
	b.Reset(1)
	tpl := []byte(`{"created_at":,"grp":,"id":,"qty":}`)
	id, err := b.AddTemplate(tpl)
	if err != nil {
		t.Fatal(err)
	}
	rows := makeTableDictURLRows(128)
	fid, err := b.TrainAndAddFSST(rows, &sc)
	if err != nil {
		t.Fatal(err)
	}
	dict := b.Build()
	encoded := dict.AppendEncoded(nil)
	var decoded TableDict
	if err := decoded.Decode(encoded, true); err != nil {
		t.Fatal(err)
	}
	encBuf := make([]byte, 0, 16<<10)
	colBytes, err := decoded.EncodeFSSTColumnInto(encBuf, fid, rows, &sc)
	if err != nil {
		t.Fatal(err)
	}
	encBuf = colBytes[:0]
	var view TableDictFSSTColumn
	if err := decoded.OpenFSSTColumn(colBytes, &view); err != nil {
		t.Fatal(err)
	}
	rowBuf := make([]byte, 0, 256)

	check := func(name string, fn func()) {
		t.Helper()
		fn()
		if a := testing.AllocsPerRun(100, fn); a != 0 {
			t.Errorf("%s: %v allocs/run, want 0", name, a)
		}
	}
	check("AddTemplateDedup", func() {
		got, err := b.AddTemplate(tpl)
		if err != nil || got != id {
			t.Fatalf("got=%d err=%v", got, err)
		}
	})
	check("AppendEncoded", func() {
		encBuf = decoded.AppendEncoded(encBuf[:0])
	})
	check("Decode", func() {
		if err := decoded.Decode(encoded, true); err != nil {
			t.Fatal(err)
		}
	})
	check("TemplateLookup", func() {
		if got, ok := decoded.Template(id); !ok || len(got) != len(tpl) {
			t.Fatalf("ok=%v len=%d", ok, len(got))
		}
	})
	check("EncodeFSSTColumnInto", func() {
		var err error
		encBuf, err = decoded.EncodeFSSTColumnInto(encBuf[:0], fid, rows, &sc)
		if err != nil {
			t.Fatal(err)
		}
	})
	check("OpenFSSTColumn", func() {
		if err := decoded.OpenFSSTColumn(colBytes, &view); err != nil {
			t.Fatal(err)
		}
	})
	check("DecodeRowInto", func() {
		var err error
		rowBuf, err = view.DecodeRowInto(rowBuf[:0], 77)
		if err != nil || len(rowBuf) != len(rows[77]) {
			t.Fatalf("err=%v len=%d", err, len(rowBuf))
		}
	})
}

func FuzzTableDictDecode(f *testing.F) {
	var b TableDictBuilder
	var sc TableDictScratch
	b.Reset(1)
	_, _ = b.AddTemplate([]byte(`{"id":,"v":}`))
	_, _ = b.TrainAndAddFSST(makeTableDictURLRows(16), &sc)
	f.Add(b.Build().AppendEncoded(nil))
	f.Add([]byte("VTD1"))
	f.Fuzz(func(t *testing.T, data []byte) {
		var d TableDict
		if err := d.Decode(data, false); err == nil {
			for i := range d.TemplateCount() {
				if _, ok := d.Template(uint16(i)); !ok {
					t.Fatalf("missing template %d", i)
				}
			}
			for i := range d.FSSTCount() {
				if _, ok := d.FSSTDecoder(uint16(i)); !ok {
					t.Fatalf("missing fsst %d", i)
				}
			}
		}
	})
}

func FuzzTableDictFSSTDecode(f *testing.F) {
	var b TableDictBuilder
	var sc TableDictScratch
	b.Reset(1)
	rows := makeTableDictURLRows(16)
	fid, err := b.TrainAndAddFSST(rows, &sc)
	if err != nil {
		f.Fatal(err)
	}
	d := b.Build()
	col, err := d.EncodeFSSTColumnInto(nil, fid, rows, &sc)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(col)
	f.Fuzz(func(t *testing.T, data []byte) {
		var view TableDictFSSTColumn
		if err := d.OpenFSSTColumn(data, &view); err == nil {
			var buf []byte
			for i := range min(view.Rows(), 8) {
				buf, _ = view.DecodeRowInto(buf[:0], i)
			}
		}
	})
}

func TestTableDictHeaderTaxReport(t *testing.T) {
	const (
		leaves      = 1000
		rowsPerLeaf = 128
	)
	corpora := []struct {
		name       string
		tplBytes   int
		templates  int
		oldBPerRow float64
	}{
		// Measured template static bytes & #1177 payload B/row (notes/disk-space-handoff.md).
		{"small_uniform", 20 + 16, 1, 2.5},
		{"api_uniform", 180 + 16, 1, 15.1},
		{"opt24", 260 + 16, 1, 39.8},
		{"mixed_api", 220 + 16, 4, 10.9},
	}
	for _, c := range corpora {
		var b TableDictBuilder
		for i := range c.templates {
			raw := bytes.Repeat([]byte{'a' + byte(i)}, c.tplBytes)
			if _, err := b.AddTemplate(raw); err != nil {
				t.Fatal(err)
			}
		}
		dictBytes := len(b.Build().AppendEncoded(nil))
		oldTax := leaves * c.tplBytes
		newTax := dictBytes + leaves*2
		savedPerLeaf := float64(oldTax-newTax) / float64(leaves)
		savedBPerRow := float64(oldTax-newTax) / float64(leaves*rowsPerLeaf)
		t.Logf("%-14s | tpl=%3d B x%d | old tax=%6d B (%3d B/leaf) | dict=%4d B + 2B/leaf=%4d B | saved=%.1f B/leaf (%.2f B/row) | projected=%.2f -> %.2f B/row",
			c.name, c.tplBytes, c.templates, oldTax, c.tplBytes, dictBytes, newTax, savedPerLeaf, savedBPerRow, c.oldBPerRow, c.oldBPerRow-savedBPerRow)
	}
}

func BenchmarkTableDictTemplateLookup(b *testing.B) {
	var tb TableDictBuilder
	for i := range 64 {
		if _, err := tb.AddTemplate(fmt.Appendf(nil, `{"k%d":,"v":}`, i)); err != nil {
			b.Fatal(err)
		}
	}
	d := tb.Build()
	var sink int
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		got, _ := d.Template(uint16(i & 63))
		sink += len(got)
	}
	if sink == 0 {
		b.Fatal("empty sink")
	}
}

func BenchmarkTableDictFSSTWrite(b *testing.B) {
	rows := makeTableDictURLRows(128)
	b.Run("PerLeafTrain", func(b *testing.B) {
		var sc fsstScratch
		dst := make([]byte, 0, 16<<10)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var ok bool
			dst, ok = tryEncodeFSST(dst[:0], rows, &sc)
			if !ok {
				b.Fatal("tryEncodeFSST failed")
			}
		}
		b.ReportMetric(float64(len(dst)), "encB/leaf")
	})
	b.Run("SharedTableDict", func(b *testing.B) {
		var tb TableDictBuilder
		var sc TableDictScratch
		fid, err := tb.TrainAndAddFSST(rows, &sc)
		if err != nil {
			b.Fatal(err)
		}
		d := tb.Build()
		dst := make([]byte, 0, 16<<10)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			dst, err = d.EncodeFSSTColumnInto(dst[:0], fid, rows, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(len(dst)), "encB/leaf")
	})
}

func BenchmarkTableDictFSSTDecodeRow(b *testing.B) {
	rows := makeTableDictURLRows(128)
	var tb TableDictBuilder
	var sc TableDictScratch
	fid, err := tb.TrainAndAddFSST(rows, &sc)
	if err != nil {
		b.Fatal(err)
	}
	d := tb.Build()
	encoded, err := d.EncodeFSSTColumnInto(nil, fid, rows, &sc)
	if err != nil {
		b.Fatal(err)
	}
	var view TableDictFSSTColumn
	if err := d.OpenFSSTColumn(encoded, &view); err != nil {
		b.Fatal(err)
	}
	dst := make([]byte, 0, 256)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		dst, err = view.DecodeRowInto(dst[:0], i&127)
		if err != nil {
			b.Fatal(err)
		}
	}
}
