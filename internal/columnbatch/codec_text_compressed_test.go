package columnbatch

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"testing"
)

func TestEncFSSTRoundTripAndFailClosed(t *testing.T) {
	src := GetBatch()
	defer PutBatch(src)
	src.ResetSchema(ColSpec{Name: "msg", Type: TypeBytes})
	const rows = 512
	for i := 0; i < rows; i++ {
		switch {
		case i%23 == 0:
			src.Cols[0].AppendNull()
		case i%17 == 0:
			src.Cols[0].AppendString("")
		case i%19 == 0:
			// Include escape byte 0xFF and arbitrary binary bytes.
			src.Cols[0].AppendBytes([]byte{0xFF, 0x00, 0xFF, 0xFE, 'o', 'k', byte(i)})
		default:
			src.Cols[0].AppendString(fmt.Sprintf("service=checkout env=prod host=web-%d.internal path=/api/v1/orders/%d status=%d", i%12, 100000+i, 200+(i%5)*100))
		}
	}
	src.Rows = rows

	var enc StripeEncoder
	encoded, ok := enc.tryEncodeFSST(&src.Cols[0], rows, math.MaxInt)
	if !ok {
		t.Fatal("tryEncodeFSST failed")
	}

	var dst Column
	dst.Init(ColSpec{Name: "msg", Type: TypeBytes})
	dst.resizeNulls(rows)
	copy(dst.Nulls, src.Cols[0].Nulls)
	dst.hasNulls = src.Cols[0].hasNulls
	dst.Rows = rows

	if err := decodeFSSTColumn(&dst, rows, encoded); err != nil {
		t.Fatalf("decodeFSSTColumn: %v", err)
	}
	for i := 0; i < rows; i++ {
		if src.Cols[0].IsNull(i) {
			continue
		}
		if !bytes.Equal(dst.Bytes(i), src.Cols[0].Bytes(i)) {
			t.Fatalf("row %d mismatch: got %q, want %q", i, dst.Bytes(i), src.Cols[0].Bytes(i))
		}
	}

	// Single-row decode parity.
	var rowCol Column
	rowCol.Init(ColSpec{Name: "msg", Type: TypeBytes})
	for _, idx := range []int{1, 17, 19, 250, rows - 1} {
		if src.Cols[0].IsNull(idx) {
			continue
		}
		if err := decodeFSSTRow(&rowCol, rows, idx, encoded); err != nil {
			t.Fatalf("decodeFSSTRow(%d): %v", idx, err)
		}
		if !bytes.Equal(rowCol.Bytes(0), src.Cols[0].Bytes(idx)) {
			t.Fatalf("decodeFSSTRow(%d): got %q, want %q", idx, rowCol.Bytes(0), src.Cols[0].Bytes(idx))
		}
	}

	// Zero-alloc warm decode via full stripe.
	stripe := craftSingleColStripe(t, TypeBytes, rows, EncFSST, encoded)
	// Reuse exact null flags via manual helper only if no nulls; test on non-null batch below.
	_ = stripe

	// Fail-closed checks.
	if err := decodeFSSTColumn(&dst, rows, encoded[:len(encoded)-1]); err == nil {
		t.Fatal("expected error for truncated FSST")
	}
	badEsc := make([]byte, 0, 128)
	badEsc = append(badEsc, 0)                                 // symCount=0
	badEsc = append(badEsc, make([]byte, 8+fsstBloomBytes)...) // foldBits(1 u64) + bloom(32B)
	badEsc = binary.LittleEndian.AppendUint32(badEsc, 0)       // offsets[0]
	badEsc = binary.LittleEndian.AppendUint32(badEsc, 1)       // offsets[1]
	badEsc = binary.LittleEndian.AppendUint32(badEsc, 1)       // streamLen
	badEsc = append(badEsc, fsstEscape)                        // dangling escape byte!
	if err := decodeFSSTColumn(&dst, 1, badEsc); err == nil {
		t.Fatal("expected error for dangling FSST escape")
	}
	badSym := make([]byte, 0, 128)
	badSym = append(badSym, 1, 2, 'a', 'b')                    // symCount=1
	badSym = append(badSym, make([]byte, 8+fsstBloomBytes)...) // foldBits(1 u64) + bloom(32B)
	badSym = binary.LittleEndian.AppendUint32(badSym, 0)       // offsets[0]
	badSym = binary.LittleEndian.AppendUint32(badSym, 1)       // offsets[1]
	badSym = binary.LittleEndian.AppendUint32(badSym, 1)       // streamLen
	badSym = append(badSym, 5)                                 // invalid symbol index 5 >= 1
	if err := decodeFSSTColumn(&dst, 1, badSym); err == nil {
		t.Fatal("expected error for OOB FSST symbol code")
	}
	// Non-zero trailing padding bit in foldBits must fail closed.
	badFold := make([]byte, 0, 128)
	badFold = append(badFold, 0)
	badFold = binary.LittleEndian.AppendUint64(badFold, 1<<1) // numBlocks=1, bit 1 is padding!
	badFold = append(badFold, make([]byte, fsstBloomBytes)...)
	badFold = binary.LittleEndian.AppendUint32(badFold, 0)
	badFold = binary.LittleEndian.AppendUint32(badFold, 0)
	badFold = binary.LittleEndian.AppendUint32(badFold, 0)
	if err := decodeFSSTColumn(&dst, 1, badFold); err == nil {
		t.Fatal("expected error for dirty FSST foldBits padding")
	}
}

func TestEncTemplateRoundTripAndFailClosed(t *testing.T) {
	src := GetBatch()
	defer PutBatch(src)
	src.ResetSchema(ColSpec{Name: "log", Type: TypeBytes})
	const rows = 512
	for i := 0; i < rows; i++ {
		switch {
		case i%29 == 0:
			src.Cols[0].AppendNull()
		case i%17 == 0:
			// Residual line that won't match dominant templates.
			src.Cols[0].AppendString(fmt.Sprintf("custom-alert-unstructured-entry-%04d", i))
		case i%2 == 0:
			// Log line with canonical int64 slots, IPv4, and path.
			src.Cols[0].AppendString(fmt.Sprintf("INFO req=%d src=10.0.%d.%d path=/api/v1/items/%d status=%d latency=%dms",
				10000+i, i%4, i%250, 500+i, 200+(i%3)*100, 1+i%45))
		default:
			// URL template with canonical IDs and leading-zero slot (tests byte-exactness!).
			src.Cols[0].AppendString(fmt.Sprintf("https://api.example.com/v1/users/%d/orders/%06d?page=%d&limit=50",
				100+i, i, 1+i%10))
		}
	}
	src.Rows = rows

	var enc StripeEncoder
	encoded, ok, err := enc.tryEncodeTemplate(&src.Cols[0], rows, math.MaxInt)
	if err != nil || !ok {
		t.Fatalf("tryEncodeTemplate: ok=%v err=%v", ok, err)
	}

	var dst Column
	dst.Init(ColSpec{Name: "log", Type: TypeBytes})
	dst.resizeNulls(rows)
	copy(dst.Nulls, src.Cols[0].Nulls)
	dst.hasNulls = src.Cols[0].hasNulls
	dst.Rows = rows

	var b Batch
	if err := decodeTemplateColumn(&b, &dst, rows, encoded); err != nil {
		t.Fatalf("decodeTemplateColumn: %v", err)
	}
	for i := 0; i < rows; i++ {
		if src.Cols[0].IsNull(i) {
			continue
		}
		if !bytes.Equal(dst.Bytes(i), src.Cols[0].Bytes(i)) {
			t.Fatalf("row %d mismatch:\n  got:  %q\n  want: %q", i, dst.Bytes(i), src.Cols[0].Bytes(i))
		}
	}

	// Single-row decode parity across template 0, template 1, and residual.
	var rowCol Column
	rowCol.Init(ColSpec{Name: "log", Type: TypeBytes})
	nw := NullWords(rows)
	nullBytes := make([]byte, nw*8)
	for w := 0; w < nw; w++ {
		binary.LittleEndian.PutUint64(nullBytes[w*8:w*8+8], src.Cols[0].Nulls[w])
	}
	for _, idx := range []int{1, 2, 17, 100, 255, rows - 1} {
		if src.Cols[0].IsNull(idx) {
			continue
		}
		if err := decodeTemplateRow(&rowCol, 0, nullBytes, rows, idx, encoded); err != nil {
			t.Fatalf("decodeTemplateRow(%d): %v", idx, err)
		}
		if !bytes.Equal(rowCol.Bytes(0), src.Cols[0].Bytes(idx)) {
			t.Fatalf("decodeTemplateRow(%d): got %q, want %q", idx, rowCol.Bytes(0), src.Cols[0].Bytes(idx))
		}
	}

	stripe := buildCraftedStripe(rows, craftedCol{
		name: "log", colType: TypeBytes, enc: EncTemplate, payload: append(nullBytes, encoded...),
	})
	sel := []uint32{0, 1, 2, 17, 29, 63, 64, 255, rows - 1}
	selected := GetBatch()
	defer PutBatch(selected)
	var sc CompressedOpScratch
	if allocs := testing.AllocsPerRun(25, func() {
		if err := DecodeSelectedRowsInto(selected, stripe, sel, []int{0}, &sc); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("selected template warm allocs = %.2f, want 0", allocs)
	}
	for i, row := range sel {
		want, got := &src.Cols[0], &selected.Cols[0]
		if got.IsNull(i) != want.IsNull(int(row)) ||
			(!got.IsNull(i) && !bytes.Equal(got.Bytes(i), want.Bytes(int(row)))) {
			t.Fatalf("selected template row %d differs from source", row)
		}
	}

	// Fail-closed: truncated payload and nested EncTemplate rejection.
	if err := decodeTemplateColumn(&b, &dst, rows, encoded[:len(encoded)-3]); err == nil {
		t.Fatal("expected error for truncated EncTemplate")
	}
	nested := make([]byte, 0, 32)
	nested = append(nested, 1)                                // numTemplates=1
	nested = binary.LittleEndian.AppendUint32(nested, 0)      // residualRows=0
	nested = append(nested, 0)                                // idBW=0
	nested = binary.LittleEndian.AppendUint32(nested, 1)      // tplRows=1
	nested = append(nested, 1)                                // numSlots=1
	nested = binary.LittleEndian.AppendUint16(nested, 0)      // part0 len=0
	nested = binary.LittleEndian.AppendUint16(nested, 0)      // part1 len=0
	nested = append(nested, tplSlotBytes, uint8(EncTemplate)) // forbidden nested EncTemplate
	nested = binary.LittleEndian.AppendUint32(nested, 0)
	var oneCol Column
	oneCol.Init(ColSpec{Name: "x", Type: TypeBytes})
	oneCol.resizeNulls(1)
	if err := decodeTemplateColumn(&b, &oneCol, 1, nested); err == nil {
		t.Fatal("expected error for nested EncTemplate")
	}
}

func TestEncFSSTZeroAllocWarmDecode(t *testing.T) {
	src := GetBatch()
	defer PutBatch(src)
	src.ResetSchema(ColSpec{Name: "msg", Type: TypeBytes})
	for i := 0; i < 256; i++ {
		src.Cols[0].AppendString(fmt.Sprintf("trace_id=%016x user=%d op=read", uint64(i)*0x9e3779b97f4a7c15, i))
	}
	src.Rows = 256
	var enc StripeEncoder
	encoded, ok := enc.tryEncodeFSST(&src.Cols[0], 256, math.MaxInt)
	if !ok {
		t.Fatal("tryEncodeFSST failed")
	}
	stripe := craftSingleColStripe(t, TypeBytes, 256, EncFSST, encoded)
	dst := GetBatch()
	defer PutBatch(dst)
	if err := DecodeBatchInto(dst, stripe); err != nil {
		t.Fatalf("DecodeBatchInto: %v", err)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		if err := DecodeBatchInto(dst, stripe); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("warm DecodeBatchInto(EncFSST) allocated %.2f allocs/op, want 0", allocs)
	}
}
