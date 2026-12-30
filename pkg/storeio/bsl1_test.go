package storeio

import (
	"testing"
)

func TestBSL1AliasesRoundTrip(t *testing.T) {
	vals := []int64{10, 20, 15, 25, 10, 30, 12, 18}
	enc, err := EncodeBitSliceInt64(nil, vals)
	if err != nil {
		t.Fatalf("EncodeBitSliceInt64: %v", err)
	}
	col, err := OpenBitSliceView(enc)
	if err != nil {
		t.Fatalf("OpenBitSliceView: %v", err)
	}
	if col.Count() != len(vals) {
		t.Fatalf("Count=%d want=%d", col.Count(), len(vals))
	}
	var mask, scratch [1]uint64
	mask[0] = (1 << len(vals)) - 1
	mn, ok := col.MinMasked(mask[:], scratch[:])
	if !ok || mn != 10 {
		t.Fatalf("MinMasked=(%d,%v) want=(10,true)", mn, ok)
	}
	mx, ok := col.MaxMasked(mask[:], scratch[:])
	if !ok || mx != 30 {
		t.Fatalf("MaxMasked=(%d,%v) want=(30,true)", mx, ok)
	}
	if _, err := OpenBitSliceView([]byte("bad")); err == nil {
		t.Fatal("expected error for corrupt BSL1 data")
	}
}
