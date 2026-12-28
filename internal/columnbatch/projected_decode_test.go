package columnbatch

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
)

func TestDecodeBatchProjectedAndRowOps(t *testing.T) {
	b := GetBatch()
	defer PutBatch(b)

	b.ResetSchema(
		ColSpec{Name: "id", Type: TypeInt64},
		ColSpec{Name: "price", Type: TypeFloat64},
		ColSpec{Name: "active", Type: TypeBool},
		ColSpec{Name: "name", Type: TypeBytes},
		ColSpec{Name: "amount", Type: TypeDecimal, Scale: 2},
		ColSpec{Name: "meta", Type: TypeDynamic},
	)

	const rows = 256
	for i := range rows {
		b.Cols[0].AppendInt64(int64(i * 10))
		if i%7 == 0 {
			b.Cols[1].AppendNull()
		} else {
			b.Cols[1].AppendFloat64(float64(i) * 1.5)
		}
		b.Cols[2].AppendBool(i%2 == 0)
		b.Cols[3].AppendString(fmt.Sprintf("item-%04d", i))
		b.Cols[4].AppendDecimal(int64(i * 100))
		switch i % 4 {
		case 0:
			b.Cols[5].AppendDynamicNull()
		case 1:
			b.Cols[5].AppendDynamicInt64(int64(i))
		case 2:
			b.Cols[5].AppendDynamicBytes([]byte(fmt.Sprintf("dyn-%d", i)))
		case 3:
			b.Cols[5].AppendDynamicJSON([]byte(fmt.Sprintf(`{"k":%d}`, i)))
		}
	}
	b.Rows = rows

	encoded, err := EncodeBatch(nil, b)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}

	// ValidateStripe
	nc, nr, err := ValidateStripe(encoded)
	if err != nil || nc != 6 || nr != rows {
		t.Fatalf("ValidateStripe got (%d,%d,%v), want (6,%d,nil)", nc, nr, err, rows)
	}

	// Projected decode: [0, 3, 4]
	dst := GetBatch()
	defer PutBatch(dst)
	if err := DecodeBatchProjectedInto(dst, encoded, []int{0, 3, 4}); err != nil {
		t.Fatalf("DecodeBatchProjectedInto: %v", err)
	}
	if dst.Rows != rows || len(dst.Cols) != 3 {
		t.Fatalf("projected shape: rows=%d cols=%d", dst.Rows, len(dst.Cols))
	}
	if dst.Cols[0].Name != "id" || dst.Cols[1].Name != "name" || dst.Cols[2].Name != "amount" {
		t.Fatalf("unexpected projected names: %q %q %q", dst.Cols[0].Name, dst.Cols[1].Name, dst.Cols[2].Name)
	}
	for i := range rows {
		if dst.Cols[0].Int64(i) != int64(i*10) {
			t.Fatalf("row %d id mismatch", i)
		}
		if string(dst.Cols[1].Bytes(i)) != fmt.Sprintf("item-%04d", i) {
			t.Fatalf("row %d name mismatch", i)
		}
		if dst.Cols[2].Int64(i) != int64(i*100) || dst.Cols[2].Scale != 2 {
			t.Fatalf("row %d amount mismatch", i)
		}
	}

	// Warm zero-alloc projection check
	allocs := testing.AllocsPerRun(50, func() {
		if err := DecodeBatchProjectedTrustedCRCInto(dst, encoded, []int{0, 4}); err != nil {
			t.Fatalf("warm DecodeBatchProjectedTrustedCRCInto: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op on warm projected decode, got %.2f", allocs)
	}

	// Empty projection []int{} (COUNT(*))
	if err := DecodeBatchProjectedInto(dst, encoded, []int{}); err != nil {
		t.Fatalf("empty projection: %v", err)
	}
	if dst.Rows != rows || len(dst.Cols) != 0 {
		t.Fatalf("empty projection got rows=%d cols=%d", dst.Rows, len(dst.Cols))
	}

	// Out-of-bounds projection fails closed
	if err := DecodeBatchProjectedInto(dst, encoded, []int{6}); !errors.Is(err, ErrBoundsExceeded) {
		t.Fatalf("expected ErrBoundsExceeded, got %v", err)
	}
	if err := DecodeBatchProjectedInto(dst, encoded, []int{-1}); !errors.Is(err, ErrBoundsExceeded) {
		t.Fatalf("expected ErrBoundsExceeded for -1, got %v", err)
	}

	// ExtractRowInto & SliceRowsInto
	rowDst := GetBatch()
	defer PutBatch(rowDst)
	if err := b.ExtractRowInto(rowDst, 15); err != nil {
		t.Fatalf("ExtractRowInto: %v", err)
	}
	if rowDst.Rows != 1 || rowDst.Cols[0].Int64(0) != 150 || !bytes.Equal(rowDst.Cols[3].Bytes(0), []byte("item-0015")) {
		t.Fatalf("ExtractRowInto mismatch")
	}

	sliceDst := GetBatch()
	defer PutBatch(sliceDst)
	if err := b.SliceRowsInto(sliceDst, 10, 25); err != nil {
		t.Fatalf("SliceRowsInto: %v", err)
	}
	if sliceDst.Rows != 15 || sliceDst.Cols[0].Int64(0) != 100 || sliceDst.Cols[0].Int64(14) != 240 {
		t.Fatalf("SliceRowsInto mismatch")
	}
}

func TestValidateStripeRejectsInvalidEncoding(t *testing.T) {
	b := GetBatch()
	defer PutBatch(b)
	b.ResetSchema(ColSpec{Name: "x", Type: TypeInt64})
	b.Cols[0].AppendInt64(42)
	b.Rows = 1

	encoded, err := EncodeBatch(nil, b)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}
	// Corrupt encoding byte of col 0 (stripeHeaderSize + 2(nameLen) + 1("x") + 1(type))
	// and recompute CRC32C so only the encoding check can reject it.
	encPos := stripeHeaderSize + 2 + 1 + 1
	for _, badEnc := range []byte{0, 255} {
		corrupt := append([]byte(nil), encoded...)
		corrupt[encPos] = badEnc
		crc := computeStripeCRC(corrupt)
		corrupt[12] = byte(crc)
		corrupt[13] = byte(crc >> 8)
		corrupt[14] = byte(crc >> 16)
		corrupt[15] = byte(crc >> 24)
		if _, _, err := ValidateStripe(corrupt); !errors.Is(err, ErrInvalidEncoding) {
			t.Fatalf("badEnc=%d: expected ErrInvalidEncoding, got %v", badEnc, err)
		}
		var dst Batch
		for _, cols := range [][]int{nil, {}} {
			if err := DecodeRowProjectedInto(&dst, corrupt, 0, cols); !errors.Is(err, ErrInvalidEncoding) {
				t.Fatalf("row decode with encoding %d and projection %#v returned %v", badEnc, cols, err)
			}
			if err := DecodeSelectedRowsInto(&dst, corrupt, []uint32{0}, cols, nil); !errors.Is(err, ErrInvalidEncoding) {
				t.Fatalf("selected decode with encoding %d and projection %#v returned %v", badEnc, cols, err)
			}
		}
	}
}

func TestAppendRowFromAtomicOnError(t *testing.T) {
	src := GetBatch()
	defer PutBatch(src)
	src.ResetSchema(
		ColSpec{Name: "a", Type: TypeInt64},
		ColSpec{Name: "b", Type: TypeBytes},
	)
	src.Cols[0].AppendInt64(7)
	src.Cols[1].AppendString("hello")
	src.Rows = 1

	dst := GetBatch()
	defer PutBatch(dst)
	dst.ResetSchema(
		ColSpec{Name: "a", Type: TypeInt64},
		ColSpec{Name: "b", Type: TypeFloat64}, // mismatched type on col 1
	)
	if err := dst.AppendRowFrom(src, 0); !errors.Is(err, ErrInvalidColumn) {
		t.Fatalf("expected ErrInvalidColumn, got %v", err)
	}
	if dst.Rows != 0 || dst.Cols[0].Rows != 0 || dst.Cols[1].Rows != 0 {
		t.Fatalf("AppendRowFrom partially mutated dst: rows=%d col0=%d col1=%d",
			dst.Rows, dst.Cols[0].Rows, dst.Cols[1].Rows)
	}
}
