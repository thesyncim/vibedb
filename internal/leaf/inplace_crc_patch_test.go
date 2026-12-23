package leaf

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/rand/v2"
	"testing"
)

func TestInPlaceLeaf10kUpdatesZeroBloatExactCRC(t *testing.T) {
	specs := []ColumnSpec{
		{BitWidth: 1},
		{BitWidth: 5},
		{BitWidth: 12}, // crosses uint64 boundaries frequently
		{BitWidth: 17},
		{BitWidth: 32},
		{BitWidth: 64},
	}
	const rows = 4096
	lf, err := NewInPlaceLeaf(specs, rows)
	if err != nil {
		t.Fatalf("NewInPlaceLeaf: %v", err)
	}
	if err := lf.Verify(); err != nil {
		t.Fatalf("initial Verify: %v", err)
	}
	initLen := len(lf.Bytes)
	ref := make([][]uint64, len(specs))
	for c := range specs {
		ref[c] = make([]uint64, rows)
	}

	rng := rand.New(rand.NewPCG(0x1337C0DE, 0xCAFEBABE))
	tbl := crc32.MakeTable(crc32.Castagnoli)
	for step := range 10_000 {
		col := rng.IntN(len(specs))
		row := rng.IntN(rows)
		mask := widthMask(specs[col].BitWidth)
		val := rng.Uint64() & mask
		// Exercise no-op updates occasionally too.
		if step%19 == 0 {
			val = ref[col][row]
		}
		widened, err := lf.UpdateInPlace(col, row, val)
		if err != nil {
			t.Fatalf("step %d UpdateInPlace(%d,%d): %v", step, col, row, err)
		}
		if widened {
			t.Fatalf("step %d unexpectedly widened col %d", step, col)
		}
		ref[col][row] = val
		if len(lf.Bytes) != initLen {
			t.Fatalf("step %d bloat detected: len=%d want %d", step, len(lf.Bytes), initLen)
		}
		wantCRC := crc32.Checksum(lf.Bytes, tbl)
		if lf.StoredCRC != wantCRC {
			t.Fatalf("step %d CRC mismatch: got %#08x want %#08x (col=%d row=%d)", step, lf.StoredCRC, wantCRC, col, row)
		}
	}

	// Verify every cell matches reference after 10,000 mutations.
	for c := range specs {
		for r := range rows {
			got, err := lf.Get(c, r)
			if err != nil {
				t.Fatalf("Get(%d,%d): %v", c, r, err)
			}
			if got != ref[c][r] {
				t.Fatalf("cell(%d,%d): got %d want %d", c, r, got, ref[c][r])
			}
		}
	}

	// Verify SerializeInto / OpenInPlaceLeaf bit-exact round-trip.
	raw := lf.SerializeInto(nil)
	reopened, err := OpenInPlaceLeaf(raw)
	if err != nil {
		t.Fatalf("OpenInPlaceLeaf: %v", err)
	}
	if !bytes.Equal(reopened.Bytes, lf.Bytes) || reopened.StoredCRC != lf.StoredCRC {
		t.Fatalf("round-trip mismatch")
	}
	if reopened.GetOrZero(2, 123) != ref[2][123] {
		t.Fatalf("reopened value mismatch")
	}
}

func (l *InPlaceLeaf) GetOrZero(col, row int) uint64 {
	v, _ := l.Get(col, row)
	return v
}

func TestInPlaceLeafColumnWidenAndFailClosed(t *testing.T) {
	specs := []ColumnSpec{{BitWidth: 7}, {BitWidth: 10}, {BitWidth: 19}}
	const rows = 256
	lf, err := NewInPlaceLeaf(specs, rows)
	if err != nil {
		t.Fatal(err)
	}
	for r := range rows {
		if _, err := lf.UpdateInPlace(0, r, uint64(r%128)); err != nil {
			t.Fatal(err)
		}
		if _, err := lf.UpdateInPlace(1, r, uint64(r*3)); err != nil {
			t.Fatal(err)
		}
		if _, err := lf.UpdateInPlace(2, r, uint64(r*997)); err != nil {
			t.Fatal(err)
		}
	}

	// Trigger overflow widening on middle column only.
	const bigVal = uint64(1<<25 | 0x12345)
	widened, err := lf.UpdateInPlace(1, 77, bigVal)
	if err != nil || !widened {
		t.Fatalf("expected widen: widened=%v err=%v", widened, err)
	}
	if lf.ColumnBitWidth(0) != 7 || lf.ColumnBitWidth(1) != 26 || lf.ColumnBitWidth(2) != 19 {
		t.Fatalf("unexpected widths: %d %d %d", lf.ColumnBitWidth(0), lf.ColumnBitWidth(1), lf.ColumnBitWidth(2))
	}
	if lf.WidenCount() != 1 {
		t.Fatalf("widenCount=%d want 1", lf.WidenCount())
	}
	if err := lf.Verify(); err != nil {
		t.Fatalf("Verify after widen: %v", err)
	}
	for r := range rows {
		if got, _ := lf.Get(0, r); got != uint64(r%128) {
			t.Fatalf("col0[%d]=%d want %d", r, got, r%128)
		}
		want1 := uint64(r * 3)
		if r == 77 {
			want1 = bigVal
		}
		if got, _ := lf.Get(1, r); got != want1 {
			t.Fatalf("col1[%d]=%d want %d", r, got, want1)
		}
		if got, _ := lf.Get(2, r); got != uint64(r*997) {
			t.Fatalf("col2[%d]=%d want %d", r, got, r*997)
		}
	}

	// Subsequent in-place updates on the widened column stay zero-bloat & CRC-exact.
	sizeAfterWiden := len(lf.Bytes)
	widened, err = lf.UpdateInPlace(1, 5, (uint64(1)<<26)-1)
	if err != nil || widened || len(lf.Bytes) != sizeAfterWiden {
		t.Fatalf("post-widen update failed: widened=%v err=%v len=%d/%d", widened, err, len(lf.Bytes), sizeAfterWiden)
	}
	if err := lf.Verify(); err != nil {
		t.Fatalf("Verify after post-widen update: %v", err)
	}

	// Fail-closed corruption checks.
	raw := lf.SerializeInto(nil)
	if _, err := OpenInPlaceLeaf(raw[:len(raw)-1]); !errors.Is(err, ErrInvalidFormat) {
		t.Fatalf("truncated open err=%v want ErrInvalidFormat", err)
	}
	corrupt := append([]byte(nil), raw...)
	corrupt[len(corrupt)/2] ^= 1
	if _, err := OpenInPlaceLeaf(corrupt); !errors.Is(err, ErrCRCMismatch) {
		t.Fatalf("bit-flip open err=%v want ErrCRCMismatch", err)
	}
	badMagic := append([]byte(nil), raw...)
	badMagic[0] = 'X'
	binary.LittleEndian.PutUint32(badMagic[len(badMagic)-4:], crc32.Checksum(badMagic[:len(badMagic)-4], castagnoliTable))
	if _, err := OpenInPlaceLeaf(badMagic); !errors.Is(err, ErrInvalidFormat) {
		t.Fatalf("bad magic open err=%v want ErrInvalidFormat", err)
	}
	if _, err := lf.UpdateInPlace(3, 0, 1); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("out-of-range col err=%v", err)
	}
	if _, err := lf.UpdateInPlace(0, rows, 1); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("out-of-range row err=%v", err)
	}
}

func TestInPlaceLeafAllBitWidthsZeroAllocs(t *testing.T) {
	specs := make([]ColumnSpec, 64)
	for i := range specs {
		specs[i] = ColumnSpec{BitWidth: uint8(i + 1)}
	}
	lf, err := NewInPlaceLeaf(specs, 128)
	if err != nil {
		t.Fatal(err)
	}
	tbl := crc32.MakeTable(crc32.Castagnoli)
	for c := range 64 {
		m := widthMask(uint8(c + 1))
		for _, r := range []int{0, 1, 7, 63, 64, 127} {
			v := (uint64(0xdeadbeefcafebabe) ^ uint64(c*131+r*17)) & m
			if _, err := lf.UpdateInPlace(c, r, v); err != nil {
				t.Fatalf("col=%d row=%d err=%v", c, r, err)
			}
			if got, _ := lf.Get(c, r); got != v {
				t.Fatalf("col=%d row=%d got=%#x want=%#x", c, r, got, v)
			}
		}
		if lf.StoredCRC != crc32.Checksum(lf.Bytes, tbl) {
			t.Fatalf("CRC mismatch after col=%d", c)
		}
	}

	// Warm zero-alloc gate.
	allocs := testing.AllocsPerRun(500, func() {
		widened, uErr := lf.UpdateInPlace(11, 37, 1234)
		if uErr != nil || widened {
			t.Fatalf("warm update failed: %v %v", widened, uErr)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm UpdateInPlace allocs = %.2f, want 0", allocs)
	}

	// Verify >64 KiB offset path (crc32cNibbleTabHi).
	bigLeaf, err := NewInPlaceLeaf([]ColumnSpec{{BitWidth: 32}}, 40_000)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []int{0, 1, 100, 16_384, 39_999} {
		if _, err := bigLeaf.UpdateInPlace(0, r, uint64(0x12345678^r*97)); err != nil {
			t.Fatal(err)
		}
		if got := bigLeaf.StoredCRC; got != crc32.Checksum(bigLeaf.Bytes, tbl) {
			t.Fatalf("bigLeaf row=%d CRC mismatch: got %#08x want %#08x", r, got, crc32.Checksum(bigLeaf.Bytes, tbl))
		}
	}
}

func make64KiBLeaf(tb testing.TB) *InPlaceLeaf {
	tb.Helper()
	// 16368 rows * 32 bits = 65472 B data + 48 B header/dir = 65520 B (~64 KiB).
	lf, err := NewInPlaceLeaf([]ColumnSpec{{BitWidth: 32}}, 16_368)
	if err != nil {
		tb.Fatal(err)
	}
	return lf
}

func BenchmarkInPlacePatch64KiB(b *testing.B) {
	lf := make64KiBLeaf(b)
	var v uint64 = 1
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		v += 0x9e37
		if _, err := lf.UpdateInPlace(0, i&16383%16_368, v&0xffffffff); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if err := lf.Verify(); err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds()/1e6, "Mupd/s")
}

func BenchmarkFullLeafRewriteCRC64KiB(b *testing.B) {
	lf := make64KiBLeaf(b)
	scratch := make([]byte, len(lf.Bytes))
	tbl := crc32.MakeTable(crc32.Castagnoli)
	var v uint64 = 1
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		v += 0x9e37
		copy(scratch, lf.Bytes)
		row := (i & 16383) % 16_368
		bitPos := uint64(row) * 32
		byteOff := int(lf.cols[0].byteOffset) + int((bitPos>>6)<<3)
		bitOff := uint(bitPos & 63)
		oldW := binary.LittleEndian.Uint64(scratch[byteOff : byteOff+8])
		newW := (oldW &^ (uint64(0xffffffff) << bitOff)) | ((v & 0xffffffff) << bitOff)
		binary.LittleEndian.PutUint64(scratch[byteOff:byteOff+8], newW)
		lf.StoredCRC = crc32.Checksum(scratch, tbl)
	}
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds()/1e6, "Mupd/s")
}
