package columnbatch

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"testing"
)

func TestEncDictHashCanonicalHash64(t *testing.T) {
	inputs := [][]byte{
		{},
		[]byte("a"),
		[]byte("abc"),
		[]byte("abcd"),
		[]byte("abcdefg"),
		[]byte("abcdefgh"),
		[]byte("0123456789abcdef"),
		bytes.Repeat([]byte("vibedb-canonical-"), 4),
	}
	seen := make(map[uint64]string)
	for _, in := range inputs {
		h1 := CanonicalHash64(in)
		h2 := CanonicalHash64(append([]byte(nil), in...))
		if h1 != h2 {
			t.Fatalf("non-deterministic hash for %q: %x vs %x", in, h1, h2)
		}
		if prev, dup := seen[h1]; dup {
			t.Fatalf("unexpected hash collision between %q and %q: %x", prev, in, h1)
		}
		seen[h1] = string(in)
	}
}

func TestEncDictHashBytesAndInt64RoundTrip(t *testing.T) {
	// 1. TypeBytes: verify sorted dictionary, CanonicalHash64 anchors, HasDict(), NULLs, empty string.
	src := GetBatch()
	defer PutBatch(src)
	src.ResetSchema(ColSpec{Name: "region", Type: TypeBytes})
	vals := []string{"us-west-2", "", "ap-south-1", "eu-central-1", "us-east-1", "ca-central-1"}
	for i := 0; i < 512; i++ {
		if i%19 == 0 {
			src.Cols[0].AppendNull()
		} else {
			src.Cols[0].AppendString(vals[i%len(vals)])
		}
	}
	src.Rows = 512

	stripe, err := EncodeBatch(nil, src)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}
	encs := inspectStripeColEncodings(t, stripe)
	if encs[0] != EncDictHash {
		t.Fatalf("expected EncDictHash, got %v", encs[0])
	}

	dst := GetBatch()
	defer PutBatch(dst)
	if err := DecodeBatchInto(dst, stripe); err != nil {
		t.Fatalf("DecodeBatchInto: %v", err)
	}
	assertBatchesEqual(t, src, dst)
	if !dst.Cols[0].HasDict() {
		t.Fatal("expected HasDict() == true for decoded EncDictHash")
	}
	// Verify dictionary entries are strictly sorted lexicographically.
	for d := 1; d < len(dst.Cols[0].DictRefs); d++ {
		if bytes.Compare(dst.Cols[0].DictBytes(uint32(d-1)), dst.Cols[0].DictBytes(uint32(d))) >= 0 {
			t.Fatalf("dict not strictly sorted at %d: %q >= %q", d, dst.Cols[0].DictBytes(uint32(d-1)), dst.Cols[0].DictBytes(uint32(d)))
		}
	}

	if allocs := testing.AllocsPerRun(50, func() {
		if err := DecodeBatchInto(dst, stripe); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("warm DecodeBatchInto(EncDictHash) allocated %.2f allocs/op, want 0", allocs)
	}

	// 2. TypeBytes > 2048 distinct entries (up to 4096 on a 16384-row wide stripe).
	var wb WideBatch
	wb.ResetSchema(ColSpec{Name: "tenant", Type: TypeBytes})
	const wideRows = 16384
	const distinct = 3000
	for i := 0; i < wideRows; i++ {
		if i%97 == 0 {
			wb.Cols[0].AppendWideNull()
		} else {
			wb.Cols[0].AppendWideString(fmt.Sprintf("tenant-%05d-prod", (i*37)%distinct))
		}
	}
	wb.Rows = wideRows
	wideStripe, err := EncodeWideStripe(nil, &wb)
	if err != nil {
		t.Fatalf("EncodeWideStripe: %v", err)
	}
	ci, err := locateStripeCol(wideStripe, 0)
	if err != nil {
		t.Fatalf("locateStripeCol: %v", err)
	}
	if ci.enc != EncDictHash {
		t.Fatalf("expected EncDictHash for %d distinct values, got %v", distinct, ci.enc)
	}

	// 3. TypeInt64 EncDictHash round-trip.
	var enc StripeEncoder
	var iCol Column
	iCol.Init(ColSpec{Name: "id", Type: TypeInt64})
	sparseIDs := []int64{math.MinInt64, -1_000_000_000_000, 42, 999_999_999_999, math.MaxInt64}
	for i := 0; i < 256; i++ {
		if i%11 == 0 {
			iCol.AppendNull()
		} else {
			iCol.AppendInt64(sparseIDs[i%len(sparseIDs)])
		}
	}
	dhInt, ok := enc.tryEncodeDictHashInt64(&iCol, 256, math.MaxInt)
	if !ok {
		t.Fatal("tryEncodeDictHashInt64 failed")
	}
	var iDst Column
	iDst.Init(ColSpec{Name: "id", Type: TypeInt64})
	iDst.resizeNulls(256)
	copy(iDst.Nulls, iCol.Nulls)
	iDst.hasNulls = iCol.hasNulls
	iDst.Rows = 256
	var b Batch
	if err := decodeDictHashInt64Column(&b, &iDst, 256, dhInt); err != nil {
		t.Fatalf("decodeDictHashInt64Column: %v", err)
	}
	for i := 0; i < 256; i++ {
		if !iCol.IsNull(i) && iDst.I64[i] != iCol.I64[i] {
			t.Fatalf("int64 row %d: got %d, want %d", i, iDst.I64[i], iCol.I64[i])
		}
	}
}

func TestEncDictHashFailClosed(t *testing.T) {
	// Craft unsorted EncDictHash bytes payload ("z" before "a") -> must fail closed.
	var p []byte
	p = binary.LittleEndian.AppendUint32(p, 2)
	p = binary.LittleEndian.AppendUint32(p, 2)
	p = binary.LittleEndian.AppendUint64(p, CanonicalHash64([]byte("z")))
	p = binary.LittleEndian.AppendUint64(p, CanonicalHash64([]byte("a")))
	p = binary.LittleEndian.AppendUint32(p, 1)
	p = binary.LittleEndian.AppendUint32(p, 1)
	p = append(p, 'z', 'a')
	p = append(p, 1, 0x00) // bw=1, 4 rows
	stripe := craftSingleColStripe(t, TypeBytes, 4, EncDictHash, p)
	dst := GetBatch()
	defer PutBatch(dst)
	if err := DecodeBatchInto(dst, stripe); err == nil {
		t.Fatal("expected error for unsorted EncDictHash dictionary")
	}

	// Out-of-bounds code (>= dictCount=3 with bw=2).
	var p2 []byte
	p2 = binary.LittleEndian.AppendUint32(p2, 3)
	p2 = binary.LittleEndian.AppendUint32(p2, 3)
	p2 = binary.LittleEndian.AppendUint64(p2, CanonicalHash64([]byte("a")))
	p2 = binary.LittleEndian.AppendUint64(p2, CanonicalHash64([]byte("b")))
	p2 = binary.LittleEndian.AppendUint64(p2, CanonicalHash64([]byte("c")))
	p2 = binary.LittleEndian.AppendUint32(p2, 1)
	p2 = binary.LittleEndian.AppendUint32(p2, 1)
	p2 = binary.LittleEndian.AppendUint32(p2, 1)
	p2 = append(p2, 'a', 'b', 'c')
	p2 = append(p2, 2, 0xFF) // codes 3,3,3,3 >= 3
	stripe2 := craftSingleColStripe(t, TypeBytes, 4, EncDictHash, p2)
	if err := DecodeBatchInto(dst, stripe2); err == nil {
		t.Fatal("expected error for OOB EncDictHash code")
	}

	// Legacy EncDict v1 stripe must still decode intact.
	var leg []byte
	leg = binary.LittleEndian.AppendUint32(leg, 2)
	leg = binary.LittleEndian.AppendUint32(leg, 6)
	leg = binary.LittleEndian.AppendUint32(leg, 3)
	leg = binary.LittleEndian.AppendUint32(leg, 3)
	leg = append(leg, "foo"...)
	leg = append(leg, "bar"...)
	leg = append(leg, 1, 0b00001010) // rows: foo, bar, foo, bar
	legStripe := craftSingleColStripe(t, TypeBytes, 4, EncDict, leg)
	if err := DecodeBatchInto(dst, legStripe); err != nil {
		t.Fatalf("legacy EncDict decode failed: %v", err)
	}
	if string(dst.Cols[0].Bytes(0)) != "foo" || string(dst.Cols[0].Bytes(1)) != "bar" {
		t.Fatalf("legacy EncDict mismatch: %q %q", dst.Cols[0].Bytes(0), dst.Cols[0].Bytes(1))
	}
}
